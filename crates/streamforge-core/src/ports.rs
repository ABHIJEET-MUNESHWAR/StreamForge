//! Outbound ports (hexagonal boundaries). Adapters live in `streamforge-infra`.

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use streamforge_types::{RawEvent, SegmentMeta, StoreStats, StreamId, TimeRange};

use crate::error::PortError;
use crate::event::StreamEvent;

/// A blob object store (S3/GCS/Azure/local/in-memory).
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait ObjectStorePort: Send + Sync {
    /// Writes `bytes` at `path`, overwriting any existing object.
    async fn put(&self, path: &str, bytes: Bytes) -> Result<(), PortError>;
    /// Reads the object at `path`.
    async fn get(&self, path: &str) -> Result<Bytes, PortError>;
    /// Lists object paths under `prefix`.
    async fn list(&self, prefix: &str) -> Result<Vec<String>, PortError>;
    /// Deletes the object at `path` (idempotent).
    async fn delete(&self, path: &str) -> Result<(), PortError>;
}

/// Encodes/decodes a batch of events to/from a columnar segment blob.
#[cfg_attr(test, mockall::automock)]
pub trait SegmentCodec: Send + Sync {
    /// Encodes events into a self-describing columnar blob (Parquet).
    fn encode(&self, events: &[RawEvent]) -> Result<Bytes, PortError>;
    /// Decodes a segment blob back into events.
    fn decode(&self, blob: &Bytes) -> Result<Vec<RawEvent>, PortError>;
}

/// The manifest: an index of persisted segments, partitioned by time.
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait ManifestStore: Send + Sync {
    /// Records a newly-flushed segment.
    async fn append(&self, meta: SegmentMeta) -> Result<(), PortError>;
    /// Returns segments for `stream` whose span overlaps `range`
    /// (partition-pruned).
    async fn segments_in_range(
        &self,
        stream: &StreamId,
        range: TimeRange,
    ) -> Result<Vec<SegmentMeta>, PortError>;
    /// Store-wide aggregate statistics.
    async fn stats(&self) -> Result<StoreStats, PortError>;
}

/// Publishes domain events (write side of CQRS).
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait EventSink: Send + Sync {
    /// Publishes an event; delivery is best-effort.
    async fn publish(&self, event: StreamEvent);
}

/// Subscribes to the live event feed (read side of CQRS).
pub trait StreamEventStream: Send + Sync {
    /// Returns a stream of all subsequently-published events.
    fn subscribe(&self) -> BoxStream<'static, StreamEvent>;
}
