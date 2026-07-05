//! Strongly-typed identifiers and partition keys.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{InvalidEvent, MAX_STREAM_LEN};

/// A validated stream name (e.g. `robot.telemetry`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct StreamId(String);

impl StreamId {
    /// Parses and validates a stream name: non-empty, at most
    /// [`MAX_STREAM_LEN`](crate::error::MAX_STREAM_LEN) bytes.
    ///
    /// # Errors
    /// Returns [`InvalidEvent`] if the name is empty or too long.
    pub fn parse(raw: impl Into<String>) -> Result<Self, InvalidEvent> {
        let s = raw.into();
        if s.is_empty() {
            return Err(InvalidEvent::EmptyStream);
        }
        if s.len() > MAX_STREAM_LEN {
            return Err(InvalidEvent::StreamTooLong(s.len()));
        }
        Ok(Self(s))
    }

    /// The underlying string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A partition key derived by bucketing a timestamp into fixed spans.
///
/// Partitioning by time enables partition pruning at query time and a natural
/// object-store layout (`<stream>/<partition>/<segment>.parquet`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PartitionKey(pub i64);

impl PartitionKey {
    /// Computes the partition for a timestamp given a partition span.
    ///
    /// Uses [`i64::div_euclid`] so negative offsets map consistently.
    #[must_use]
    pub fn for_timestamp(timestamp: i64, span: i64) -> Self {
        debug_assert!(span > 0, "partition span must be positive");
        Self(timestamp.div_euclid(span.max(1)))
    }

    /// The raw partition value.
    #[must_use]
    pub const fn value(self) -> i64 {
        self.0
    }
}

impl fmt::Display for PartitionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A unique identifier for a persisted segment (also its object-store path).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SegmentId(String);

impl SegmentId {
    /// Builds a deterministic segment id / object path from its coordinates.
    #[must_use]
    pub fn new(stream: &StreamId, partition: PartitionKey, sequence: u64) -> Self {
        Self(format!(
            "{}/{}/segment-{:012}.parquet",
            stream.as_str(),
            partition.value(),
            sequence
        ))
    }

    /// Wraps a pre-existing path (e.g. read back from a manifest).
    #[must_use]
    pub fn from_path(path: impl Into<String>) -> Self {
        Self(path.into())
    }

    /// The object-store path for this segment.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SegmentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_id_validates() {
        assert!(StreamId::parse("").is_err());
        assert!(StreamId::parse("a".repeat(200)).is_err());
        assert_eq!(StreamId::parse("ok").unwrap().as_str(), "ok");
    }

    #[test]
    fn partition_key_buckets_by_span() {
        assert_eq!(PartitionKey::for_timestamp(0, 100).value(), 0);
        assert_eq!(PartitionKey::for_timestamp(150, 100).value(), 1);
        assert_eq!(PartitionKey::for_timestamp(-1, 100).value(), -1);
    }

    #[test]
    fn segment_id_is_deterministic() {
        let s = StreamId::parse("robot").unwrap();
        let id = SegmentId::new(&s, PartitionKey(3), 7);
        assert_eq!(id.as_str(), "robot/3/segment-000000000007.parquet");
        assert_eq!(id, SegmentId::new(&s, PartitionKey(3), 7));
    }
}
