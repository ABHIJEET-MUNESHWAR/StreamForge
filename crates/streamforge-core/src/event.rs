//! Domain events emitted by the engine (the CQRS read-side feed).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// An event describing a change in the ingest pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum StreamEvent {
    /// A batch of events was accepted into buffers.
    BatchAccepted {
        /// Number of events accepted.
        count: u64,
        /// When it happened.
        at: DateTime<Utc>,
    },
    /// A segment was flushed to the object store.
    SegmentFlushed {
        /// The segment path.
        segment: String,
        /// The owning stream.
        stream: String,
        /// The partition value.
        partition: i64,
        /// Rows in the segment.
        rows: u64,
        /// Encoded byte size.
        bytes: u64,
        /// When it happened.
        at: DateTime<Utc>,
    },
    /// An ingest batch was rejected.
    BatchRejected {
        /// A stable reason code.
        reason: String,
        /// When it happened.
        at: DateTime<Utc>,
    },
}

impl StreamEvent {
    /// A short discriminator string.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::BatchAccepted { .. } => "batch_accepted",
            Self::SegmentFlushed { .. } => "segment_flushed",
            Self::BatchRejected { .. } => "batch_rejected",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds() {
        let e = StreamEvent::BatchRejected {
            reason: "throttled".into(),
            at: Utc::now(),
        };
        assert_eq!(e.kind(), "batch_rejected");
    }

    #[test]
    fn serializes_tagged() {
        let e = StreamEvent::BatchAccepted {
            count: 3,
            at: Utc::now(),
        };
        let j = serde_json::to_string(&e).unwrap();
        assert!(j.contains("batch_accepted"));
    }
}
