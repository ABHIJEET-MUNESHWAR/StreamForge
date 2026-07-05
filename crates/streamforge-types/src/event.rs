//! The core event record and time-range helpers.

use serde::{Deserialize, Serialize};

use crate::error::{InvalidEvent, MAX_KEY_LEN, MAX_PAYLOAD_LEN};
use crate::ids::StreamId;

/// A single immutable event to be ingested and persisted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawEvent {
    /// The stream this event belongs to.
    pub stream: StreamId,
    /// Event time in milliseconds since the Unix epoch (or any monotonic axis).
    pub timestamp: i64,
    /// An optional partition/routing key (e.g. device id).
    pub key: String,
    /// The opaque binary payload.
    pub payload: Vec<u8>,
}

impl RawEvent {
    /// Constructs and validates an event.
    ///
    /// # Errors
    /// Returns [`InvalidEvent`] if the timestamp is negative, the key exceeds
    /// [`MAX_KEY_LEN`], or the payload exceeds [`MAX_PAYLOAD_LEN`].
    pub fn new(
        stream: StreamId,
        timestamp: i64,
        key: impl Into<String>,
        payload: Vec<u8>,
    ) -> Result<Self, InvalidEvent> {
        if timestamp < 0 {
            return Err(InvalidEvent::NegativeTimestamp(timestamp));
        }
        let key = key.into();
        if key.len() > MAX_KEY_LEN {
            return Err(InvalidEvent::KeyTooLong(key.len()));
        }
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err(InvalidEvent::PayloadTooLarge(payload.len()));
        }
        Ok(Self {
            stream,
            timestamp,
            key,
            payload,
        })
    }

    /// The size of the payload in bytes.
    #[must_use]
    pub fn payload_len(&self) -> usize {
        self.payload.len()
    }
}

/// A half-open time range `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeRange {
    /// Inclusive lower bound.
    pub start: i64,
    /// Exclusive upper bound.
    pub end: i64,
}

impl TimeRange {
    /// Builds a normalized range (swaps bounds if `start > end`).
    #[must_use]
    pub fn new(start: i64, end: i64) -> Self {
        if start <= end {
            Self { start, end }
        } else {
            Self {
                start: end,
                end: start,
            }
        }
    }

    /// Whether `ts` falls within `[start, end)`.
    #[must_use]
    pub fn contains(&self, ts: i64) -> bool {
        ts >= self.start && ts < self.end
    }

    /// Whether this range overlaps an inclusive `[min, max]` segment span.
    #[must_use]
    pub fn overlaps(&self, min: i64, max: i64) -> bool {
        min < self.end && max >= self.start
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stream() -> StreamId {
        StreamId::parse("s").unwrap()
    }

    #[test]
    fn event_validation() {
        assert!(RawEvent::new(stream(), -1, "k", vec![]).is_err());
        assert!(RawEvent::new(stream(), 1, "k".repeat(300), vec![]).is_err());
        let e = RawEvent::new(stream(), 1, "k", vec![1, 2, 3]).unwrap();
        assert_eq!(e.payload_len(), 3);
    }

    #[test]
    fn range_contains_half_open() {
        let r = TimeRange::new(10, 20);
        assert!(r.contains(10));
        assert!(!r.contains(20));
        assert!(!r.contains(9));
    }

    #[test]
    fn range_normalizes_and_overlaps() {
        let r = TimeRange::new(20, 10);
        assert_eq!((r.start, r.end), (10, 20));
        assert!(r.overlaps(5, 12));
        assert!(!r.overlaps(20, 30));
    }
}
