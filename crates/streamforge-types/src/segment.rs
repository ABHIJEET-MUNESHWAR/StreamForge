//! Segment metadata (the manifest entry) and aggregate statistics.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::ids::{PartitionKey, SegmentId, StreamId};

/// Metadata describing one persisted Parquet segment.
///
/// A segment is the atomic unit of persistence: a batch of events for a single
/// `(stream, partition)` encoded columnar and stored as one object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    /// The segment id / object-store path.
    pub id: SegmentId,
    /// The owning stream.
    pub stream: StreamId,
    /// The time partition.
    pub partition: PartitionKey,
    /// Number of events in the segment.
    pub row_count: u64,
    /// Minimum event timestamp in the segment.
    pub min_timestamp: i64,
    /// Maximum event timestamp in the segment.
    pub max_timestamp: i64,
    /// Encoded object size in bytes.
    pub byte_size: u64,
    /// When the segment was flushed.
    pub created_at: DateTime<Utc>,
}

impl SegmentMeta {
    /// Whether this segment's `[min, max]` span overlaps a query range.
    #[must_use]
    pub fn overlaps(&self, range: crate::event::TimeRange) -> bool {
        range.overlaps(self.min_timestamp, self.max_timestamp)
    }
}

/// Aggregate statistics over the whole store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreStats {
    /// Total number of segments.
    pub segments: u64,
    /// Total number of persisted events.
    pub events: u64,
    /// Number of distinct streams.
    pub streams: u64,
    /// Number of distinct partitions.
    pub partitions: u64,
    /// Total bytes persisted.
    pub bytes: u64,
}

/// A single decoded event returned by a query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryHit {
    /// Owning stream name.
    pub stream: String,
    /// Event timestamp.
    pub timestamp: i64,
    /// Event key.
    pub key: String,
    /// Payload size in bytes.
    pub payload_len: u64,
    /// The segment the hit came from.
    pub segment: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::TimeRange;

    fn meta(min: i64, max: i64) -> SegmentMeta {
        SegmentMeta {
            id: SegmentId::from_path("s/0/x.parquet"),
            stream: StreamId::parse("s").unwrap(),
            partition: PartitionKey(0),
            row_count: 3,
            min_timestamp: min,
            max_timestamp: max,
            byte_size: 100,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn segment_overlap() {
        let m = meta(10, 20);
        assert!(m.overlaps(TimeRange::new(15, 25)));
        assert!(!m.overlaps(TimeRange::new(21, 30)));
    }

    #[test]
    fn store_stats_default_zero() {
        assert_eq!(StoreStats::default().events, 0);
    }
}
