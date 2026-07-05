//! The streaming ingest engine: buffers events per `(stream, partition)`,
//! flushes columnar segments to the object store, and indexes them in the
//! manifest — all guarded by rate-limiting, retries, and timeouts.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use parking_lot::Mutex;
use streamforge_resilience::{retry_if, with_timeout, Clock, RateLimiter, SystemClock};
use streamforge_types::{PartitionKey, RawEvent, SegmentId, SegmentMeta, StreamId};

use crate::config::EngineConfig;
use crate::error::{CoreError, PortError};
use crate::event::StreamEvent;
use crate::ports::{EventSink, ManifestStore, ObjectStorePort, SegmentCodec};

type BufferKey = (StreamId, PartitionKey);

#[derive(Default)]
struct EngineState {
    buffers: HashMap<BufferKey, Vec<RawEvent>>,
    sequence: HashMap<BufferKey, u64>,
}

/// The result of an ingest call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestReceipt {
    /// Number of events accepted into buffers.
    pub accepted: u64,
    /// Number of segments flushed as a side effect (buffers that filled).
    pub segments_flushed: u64,
}

/// The streaming ingestion engine.
pub struct StreamEngine<C: Clock = SystemClock> {
    store: Arc<dyn ObjectStorePort>,
    codec: Arc<dyn SegmentCodec>,
    manifest: Arc<dyn ManifestStore>,
    events: Arc<dyn EventSink>,
    limiter: RateLimiter<C>,
    config: EngineConfig,
    state: Arc<Mutex<EngineState>>,
}

impl<C: Clock> StreamEngine<C> {
    /// Builds a new engine from its ports and configuration.
    pub fn new(
        store: Arc<dyn ObjectStorePort>,
        codec: Arc<dyn SegmentCodec>,
        manifest: Arc<dyn ManifestStore>,
        events: Arc<dyn EventSink>,
        limiter: RateLimiter<C>,
        config: EngineConfig,
    ) -> Self {
        Self {
            store,
            codec,
            manifest,
            events,
            limiter,
            config,
            state: Arc::new(Mutex::new(EngineState::default())),
        }
    }

    async fn reject(&self, reason: &str) {
        metrics::counter!("streamforge_batches_rejected_total", "reason" => reason.to_string())
            .increment(1);
        self.events
            .publish(StreamEvent::BatchRejected {
                reason: reason.to_string(),
                at: Utc::now(),
            })
            .await;
    }

    /// Buffers a batch of events, flushing any `(stream, partition)` buffers
    /// that reach the segment size threshold.
    ///
    /// # Errors
    /// Returns [`CoreError::BatchTooLarge`], [`CoreError::Throttled`], or a
    /// [`CoreError::Port`] if a flush fails.
    pub async fn ingest(&self, events: Vec<RawEvent>) -> Result<IngestReceipt, CoreError> {
        if events.is_empty() {
            return Ok(IngestReceipt {
                accepted: 0,
                segments_flushed: 0,
            });
        }
        if events.len() > self.config.max_batch {
            self.reject("batch_too_large").await;
            return Err(CoreError::BatchTooLarge {
                got: events.len(),
                max: self.config.max_batch,
            });
        }
        if !self.limiter.try_acquire_n(events.len() as f64) {
            self.reject("throttled").await;
            return Err(CoreError::Throttled);
        }

        let accepted = events.len() as u64;
        let ready = self.buffer_and_collect(events);

        let mut flushed = 0u64;
        for (key, seq, batch) in ready {
            self.flush_segment(key.0, key.1, seq, batch).await?;
            flushed += 1;
        }

        metrics::counter!("streamforge_events_accepted_total").increment(accepted);
        self.events
            .publish(StreamEvent::BatchAccepted {
                count: accepted,
                at: Utc::now(),
            })
            .await;

        Ok(IngestReceipt {
            accepted,
            segments_flushed: flushed,
        })
    }

    /// Buffers events and returns the buffers that reached the flush threshold,
    /// drained and stamped with their next sequence number. Holds the lock only
    /// for the (synchronous) bookkeeping, never across `await`.
    fn buffer_and_collect(&self, events: Vec<RawEvent>) -> Vec<(BufferKey, u64, Vec<RawEvent>)> {
        let span = self.config.partition_span;
        let threshold = self.config.segment_max_rows;
        let mut state = self.state.lock();
        let mut full_keys: Vec<BufferKey> = Vec::new();
        for ev in events {
            let key = (
                ev.stream.clone(),
                PartitionKey::for_timestamp(ev.timestamp, span),
            );
            let buf = state.buffers.entry(key.clone()).or_default();
            buf.push(ev);
            if buf.len() >= threshold {
                full_keys.push(key);
            }
        }
        let mut ready = Vec::new();
        for key in full_keys {
            if let Some(batch) = state.buffers.remove(&key) {
                let seq = state.sequence.entry(key.clone()).or_insert(0);
                *seq += 1;
                ready.push((key, *seq, batch));
            }
        }
        ready
    }

    /// Flushes every buffered `(stream, partition)` regardless of size.
    ///
    /// # Errors
    /// Returns a [`CoreError::Port`] if any segment fails to persist.
    pub async fn flush(&self) -> Result<u64, CoreError> {
        let ready: Vec<(BufferKey, u64, Vec<RawEvent>)> = {
            let mut state = self.state.lock();
            let keys: Vec<BufferKey> = state.buffers.keys().cloned().collect();
            let mut out = Vec::new();
            for key in keys {
                if let Some(batch) = state.buffers.remove(&key) {
                    if batch.is_empty() {
                        continue;
                    }
                    let seq = state.sequence.entry(key.clone()).or_insert(0);
                    *seq += 1;
                    out.push((key, *seq, batch));
                }
            }
            out
        };
        let mut flushed = 0u64;
        for (key, seq, batch) in ready {
            self.flush_segment(key.0, key.1, seq, batch).await?;
            flushed += 1;
        }
        Ok(flushed)
    }

    async fn flush_segment(
        &self,
        stream: StreamId,
        partition: PartitionKey,
        sequence: u64,
        events: Vec<RawEvent>,
    ) -> Result<SegmentMeta, CoreError> {
        let row_count = events.len() as u64;
        let min_timestamp = events.iter().map(|e| e.timestamp).min().unwrap_or(0);
        let max_timestamp = events.iter().map(|e| e.timestamp).max().unwrap_or(0);

        // Encode off the async executor (CPU-bound columnar work).
        let codec = self.codec.clone();
        let blob = tokio::task::spawn_blocking(move || codec.encode(&events))
            .await
            .map_err(|e| PortError::Internal(e.to_string()))??;
        let byte_size = blob.len() as u64;

        let id = SegmentId::new(&stream, partition, sequence);
        let path = id.as_str().to_string();

        // Persist with retry + timeout.
        let store = self.store.clone();
        let policy = self.config.retry;
        let timeout = self.config.port_timeout;
        retry_if(policy, PortError::is_retryable, || {
            let store = store.clone();
            let path = path.clone();
            let blob = blob.clone();
            async move {
                with_timeout(timeout, store.put(&path, blob))
                    .await
                    .map_err(|e| PortError::Timeout(e.to_string()))?
            }
        })
        .await?;

        let meta = SegmentMeta {
            id,
            stream: stream.clone(),
            partition,
            row_count,
            min_timestamp,
            max_timestamp,
            byte_size,
            created_at: Utc::now(),
        };

        let manifest = self.manifest.clone();
        let meta_for_append = meta.clone();
        retry_if(policy, PortError::is_retryable, || {
            let manifest = manifest.clone();
            let meta = meta_for_append.clone();
            async move {
                with_timeout(timeout, manifest.append(meta))
                    .await
                    .map_err(|e| PortError::Timeout(e.to_string()))?
            }
        })
        .await?;

        metrics::counter!("streamforge_segments_flushed_total").increment(1);
        metrics::counter!("streamforge_bytes_persisted_total").increment(byte_size);
        self.events
            .publish(StreamEvent::SegmentFlushed {
                segment: path,
                stream: stream.to_string(),
                partition: partition.value(),
                rows: row_count,
                bytes: byte_size,
                at: Utc::now(),
            })
            .await;
        Ok(meta)
    }

    /// Returns store-wide statistics from the manifest.
    ///
    /// # Errors
    /// Returns a [`CoreError::Port`] if the manifest is unavailable.
    pub async fn stats(&self) -> Result<streamforge_types::StoreStats, CoreError> {
        Ok(self.manifest.stats().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::{MockEventSink, MockManifestStore, MockObjectStorePort, MockSegmentCodec};
    use bytes::Bytes;
    use streamforge_types::StoreStats;

    fn event(stream: &str, ts: i64) -> RawEvent {
        RawEvent::new(StreamId::parse(stream).unwrap(), ts, "k", vec![1, 2, 3]).unwrap()
    }

    fn limiter(cap: f64) -> RateLimiter<SystemClock> {
        RateLimiter::new(cap, cap, Arc::new(SystemClock::new()))
    }

    fn config_flush_at(rows: usize) -> EngineConfig {
        EngineConfig {
            segment_max_rows: rows,
            ..EngineConfig::default()
        }
    }

    #[tokio::test]
    async fn empty_ingest_is_noop() {
        let engine = StreamEngine::new(
            Arc::new(MockObjectStorePort::new()),
            Arc::new(MockSegmentCodec::new()),
            Arc::new(MockManifestStore::new()),
            Arc::new(MockEventSink::new()),
            limiter(1000.0),
            EngineConfig::default(),
        );
        let r = engine.ingest(vec![]).await.unwrap();
        assert_eq!(r.accepted, 0);
    }

    #[tokio::test]
    async fn batch_too_large_rejected() {
        let mut events = MockEventSink::new();
        events.expect_publish().returning(|_| ());
        let engine = StreamEngine::new(
            Arc::new(MockObjectStorePort::new()),
            Arc::new(MockSegmentCodec::new()),
            Arc::new(MockManifestStore::new()),
            Arc::new(events),
            limiter(1e9),
            EngineConfig {
                max_batch: 1,
                ..EngineConfig::default()
            },
        );
        let err = engine
            .ingest(vec![event("s", 1), event("s", 2)])
            .await
            .unwrap_err();
        assert_eq!(err.code(), "batch_too_large");
    }

    #[tokio::test]
    async fn throttled_when_rate_exceeded() {
        let mut events = MockEventSink::new();
        events.expect_publish().returning(|_| ());
        let engine = StreamEngine::new(
            Arc::new(MockObjectStorePort::new()),
            Arc::new(MockSegmentCodec::new()),
            Arc::new(MockManifestStore::new()),
            Arc::new(events),
            limiter(1.0),
            EngineConfig::default(),
        );
        let err = engine
            .ingest(vec![event("s", 1), event("s", 2)])
            .await
            .unwrap_err();
        assert_eq!(err.code(), "throttled");
    }

    #[tokio::test]
    async fn fills_and_flushes_segment() {
        let mut store = MockObjectStorePort::new();
        store.expect_put().times(1).returning(|_, _| Ok(()));
        let mut codec = MockSegmentCodec::new();
        codec
            .expect_encode()
            .returning(|_| Ok(Bytes::from_static(b"parquet")));
        let mut manifest = MockManifestStore::new();
        manifest.expect_append().times(1).returning(|_| Ok(()));
        let mut events = MockEventSink::new();
        events.expect_publish().returning(|_| ());

        let engine = StreamEngine::new(
            Arc::new(store),
            Arc::new(codec),
            Arc::new(manifest),
            Arc::new(events),
            limiter(1e9),
            config_flush_at(2),
        );
        let r = engine
            .ingest(vec![event("s", 1), event("s", 2)])
            .await
            .unwrap();
        assert_eq!(r.accepted, 2);
        assert_eq!(r.segments_flushed, 1);
    }

    #[tokio::test]
    async fn explicit_flush_persists_partial_buffer() {
        let mut store = MockObjectStorePort::new();
        store.expect_put().times(1).returning(|_, _| Ok(()));
        let mut codec = MockSegmentCodec::new();
        codec
            .expect_encode()
            .returning(|_| Ok(Bytes::from_static(b"x")));
        let mut manifest = MockManifestStore::new();
        manifest.expect_append().times(1).returning(|_| Ok(()));
        let mut events = MockEventSink::new();
        events.expect_publish().returning(|_| ());

        let engine = StreamEngine::new(
            Arc::new(store),
            Arc::new(codec),
            Arc::new(manifest),
            Arc::new(events),
            limiter(1e9),
            config_flush_at(1000),
        );
        engine.ingest(vec![event("s", 1)]).await.unwrap();
        let flushed = engine.flush().await.unwrap();
        assert_eq!(flushed, 1);
    }

    #[tokio::test]
    async fn stats_delegates_to_manifest() {
        let mut manifest = MockManifestStore::new();
        manifest.expect_stats().returning(|| {
            Ok(StoreStats {
                segments: 2,
                events: 10,
                streams: 1,
                partitions: 1,
                bytes: 500,
            })
        });
        let engine = StreamEngine::new(
            Arc::new(MockObjectStorePort::new()),
            Arc::new(MockSegmentCodec::new()),
            Arc::new(manifest),
            Arc::new(MockEventSink::new()),
            limiter(1e9),
            EngineConfig::default(),
        );
        assert_eq!(engine.stats().await.unwrap().events, 10);
    }

    #[tokio::test]
    async fn flush_failure_propagates() {
        let mut store = MockObjectStorePort::new();
        store
            .expect_put()
            .returning(|_, _| Err(PortError::Codec("bad".into())));
        let mut codec = MockSegmentCodec::new();
        codec
            .expect_encode()
            .returning(|_| Ok(Bytes::from_static(b"x")));
        let mut events = MockEventSink::new();
        events.expect_publish().returning(|_| ());
        let engine = StreamEngine::new(
            Arc::new(store),
            Arc::new(codec),
            Arc::new(MockManifestStore::new()),
            Arc::new(events),
            limiter(1e9),
            config_flush_at(1),
        );
        let err = engine.ingest(vec![event("s", 1)]).await.unwrap_err();
        assert_eq!(err.code(), "codec");
    }
}
