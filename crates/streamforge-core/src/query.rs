//! The read path: partition-pruned range queries over persisted segments.

use std::sync::Arc;

use streamforge_resilience::{retry_if, with_timeout};
use streamforge_types::{QueryHit, RangeQuery};

use crate::config::EngineConfig;
use crate::error::{CoreError, PortError};
use crate::ports::{ManifestStore, ObjectStorePort, SegmentCodec};

/// Serves range queries by pruning segments via the manifest, fetching the
/// relevant objects, and filtering decoded events.
pub struct QueryService {
    store: Arc<dyn ObjectStorePort>,
    codec: Arc<dyn SegmentCodec>,
    manifest: Arc<dyn ManifestStore>,
    config: EngineConfig,
}

impl QueryService {
    /// Builds a new query service.
    pub fn new(
        store: Arc<dyn ObjectStorePort>,
        codec: Arc<dyn SegmentCodec>,
        manifest: Arc<dyn ManifestStore>,
        config: EngineConfig,
    ) -> Self {
        Self {
            store,
            codec,
            manifest,
            config,
        }
    }

    /// Executes a range query and returns up to `query.limit` hits.
    ///
    /// # Errors
    /// Returns a [`CoreError::Port`] if the manifest or object store fails.
    pub async fn range_query(&self, query: &RangeQuery) -> Result<Vec<QueryHit>, CoreError> {
        let segments = self
            .manifest
            .segments_in_range(&query.stream, query.range)
            .await?;
        metrics::counter!("streamforge_queries_total").increment(1);

        let mut hits: Vec<QueryHit> = Vec::new();
        for seg in segments {
            if hits.len() >= query.limit {
                break;
            }
            let blob = self.fetch(seg.id.as_str()).await?;
            let codec = self.codec.clone();
            let events = tokio::task::spawn_blocking(move || codec.decode(&blob))
                .await
                .map_err(|e| PortError::Internal(e.to_string()))??;

            let seg_path = seg.id.as_str().to_string();
            for ev in events {
                if !query.range.contains(ev.timestamp) {
                    continue;
                }
                if let Some(k) = &query.key {
                    if &ev.key != k {
                        continue;
                    }
                }
                hits.push(QueryHit {
                    stream: ev.stream.to_string(),
                    timestamp: ev.timestamp,
                    key: ev.key,
                    payload_len: ev.payload.len() as u64,
                    segment: seg_path.clone(),
                });
                if hits.len() >= query.limit {
                    break;
                }
            }
        }
        Ok(hits)
    }

    async fn fetch(&self, path: &str) -> Result<bytes::Bytes, CoreError> {
        let store = self.store.clone();
        let policy = self.config.retry;
        let timeout = self.config.port_timeout;
        let path = path.to_string();
        let blob = retry_if(policy, PortError::is_retryable, || {
            let store = store.clone();
            let path = path.clone();
            async move {
                with_timeout(timeout, store.get(&path))
                    .await
                    .map_err(|e| PortError::Timeout(e.to_string()))?
            }
        })
        .await?;
        Ok(blob)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::{MockManifestStore, MockObjectStorePort, MockSegmentCodec};
    use bytes::Bytes;
    use streamforge_types::{PartitionKey, RawEvent, SegmentId, SegmentMeta, StreamId, TimeRange};

    fn meta() -> SegmentMeta {
        SegmentMeta {
            id: SegmentId::from_path("s/0/seg.parquet"),
            stream: StreamId::parse("s").unwrap(),
            partition: PartitionKey(0),
            row_count: 3,
            min_timestamp: 0,
            max_timestamp: 100,
            byte_size: 10,
            created_at: chrono::Utc::now(),
        }
    }

    fn ev(ts: i64, key: &str) -> RawEvent {
        RawEvent::new(StreamId::parse("s").unwrap(), ts, key, vec![9]).unwrap()
    }

    #[tokio::test]
    async fn filters_by_range_and_key() {
        let mut manifest = MockManifestStore::new();
        manifest
            .expect_segments_in_range()
            .returning(|_, _| Ok(vec![meta()]));
        let mut store = MockObjectStorePort::new();
        store
            .expect_get()
            .returning(|_| Ok(Bytes::from_static(b"blob")));
        let mut codec = MockSegmentCodec::new();
        codec
            .expect_decode()
            .returning(|_| Ok(vec![ev(5, "a"), ev(50, "b"), ev(150, "a")]));

        let svc = QueryService::new(
            Arc::new(store),
            Arc::new(codec),
            Arc::new(manifest),
            EngineConfig::default(),
        );
        let q = RangeQuery::new(
            StreamId::parse("s").unwrap(),
            TimeRange::new(0, 100),
            Some("a".into()),
            100,
        );
        let hits = svc.range_query(&q).await.unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].timestamp, 5);
    }

    #[tokio::test]
    async fn respects_limit() {
        let mut manifest = MockManifestStore::new();
        manifest
            .expect_segments_in_range()
            .returning(|_, _| Ok(vec![meta()]));
        let mut store = MockObjectStorePort::new();
        store
            .expect_get()
            .returning(|_| Ok(Bytes::from_static(b"b")));
        let mut codec = MockSegmentCodec::new();
        codec
            .expect_decode()
            .returning(|_| Ok(vec![ev(1, "a"), ev(2, "a"), ev(3, "a")]));

        let svc = QueryService::new(
            Arc::new(store),
            Arc::new(codec),
            Arc::new(manifest),
            EngineConfig::default(),
        );
        let q = RangeQuery::new(
            StreamId::parse("s").unwrap(),
            TimeRange::new(0, 100),
            None,
            2,
        );
        assert_eq!(svc.range_query(&q).await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn manifest_error_propagates() {
        let mut manifest = MockManifestStore::new();
        manifest
            .expect_segments_in_range()
            .returning(|_, _| Err(PortError::Unavailable("down".into())));
        let svc = QueryService::new(
            Arc::new(MockObjectStorePort::new()),
            Arc::new(MockSegmentCodec::new()),
            Arc::new(manifest),
            EngineConfig::default(),
        );
        let q = RangeQuery::new(
            StreamId::parse("s").unwrap(),
            TimeRange::new(0, 100),
            None,
            10,
        );
        assert!(svc.range_query(&q).await.is_err());
    }
}
