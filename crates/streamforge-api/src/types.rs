//! GraphQL input/output types (anti-corruption layer over the domain).

use async_graphql::{InputObject, SimpleObject};
use streamforge_core::{IngestReceipt, StreamEvent};
use streamforge_types::{
    InvalidEvent, QueryHit, RangeQuery, RawEvent, StoreStats, StreamId, TimeRange,
};

/// Input for a single event to ingest. `payload` is treated as UTF-8 bytes.
#[derive(Debug, Clone, InputObject)]
pub struct RawEventInput {
    /// Stream name.
    pub stream: String,
    /// Event timestamp (ms since epoch or any monotonic axis).
    pub timestamp: i64,
    /// Routing/partition key.
    pub key: String,
    /// Payload text (stored as its UTF-8 bytes).
    pub payload: String,
}

impl RawEventInput {
    /// Converts to a validated domain event.
    ///
    /// # Errors
    /// Returns [`InvalidEvent`] on validation failure.
    pub fn into_domain(self) -> Result<RawEvent, InvalidEvent> {
        let stream = StreamId::parse(self.stream)?;
        RawEvent::new(stream, self.timestamp, self.key, self.payload.into_bytes())
    }
}

/// Input for a range query.
#[derive(Debug, Clone, InputObject)]
pub struct RangeQueryInput {
    /// Stream to scan.
    pub stream: String,
    /// Inclusive lower time bound.
    pub start: i64,
    /// Exclusive upper time bound.
    pub end: i64,
    /// Optional exact key filter.
    pub key: Option<String>,
    /// Maximum hits to return.
    #[graphql(default = 1000)]
    pub limit: i32,
}

impl RangeQueryInput {
    /// Converts to a domain [`RangeQuery`].
    ///
    /// # Errors
    /// Returns [`InvalidEvent`] if the stream name is invalid.
    pub fn into_domain(self) -> Result<RangeQuery, InvalidEvent> {
        let stream = StreamId::parse(self.stream)?;
        Ok(RangeQuery::new(
            stream,
            TimeRange::new(self.start, self.end),
            self.key,
            self.limit.max(0) as usize,
        ))
    }
}

/// A single decoded event returned by a query.
#[derive(Debug, Clone, SimpleObject)]
pub struct QueryHitObject {
    /// Owning stream.
    pub stream: String,
    /// Event timestamp.
    pub timestamp: i64,
    /// Event key.
    pub key: String,
    /// Payload size in bytes.
    pub payload_len: u64,
    /// Source segment path.
    pub segment: String,
}

impl From<QueryHit> for QueryHitObject {
    fn from(h: QueryHit) -> Self {
        Self {
            stream: h.stream,
            timestamp: h.timestamp,
            key: h.key,
            payload_len: h.payload_len,
            segment: h.segment,
        }
    }
}

/// Store-wide statistics.
#[derive(Debug, Clone, SimpleObject)]
pub struct StoreStatsObject {
    /// Number of segments.
    pub segments: u64,
    /// Number of events.
    pub events: u64,
    /// Number of distinct streams.
    pub streams: u64,
    /// Number of distinct partitions.
    pub partitions: u64,
    /// Total bytes persisted.
    pub bytes: u64,
}

impl From<StoreStats> for StoreStatsObject {
    fn from(s: StoreStats) -> Self {
        Self {
            segments: s.segments,
            events: s.events,
            streams: s.streams,
            partitions: s.partitions,
            bytes: s.bytes,
        }
    }
}

/// The result of an ingest mutation.
#[derive(Debug, Clone, SimpleObject)]
pub struct IngestReceiptObject {
    /// Events accepted into buffers.
    pub accepted: u64,
    /// Segments flushed as a side effect.
    pub segments_flushed: u64,
}

impl From<IngestReceipt> for IngestReceiptObject {
    fn from(r: IngestReceipt) -> Self {
        Self {
            accepted: r.accepted,
            segments_flushed: r.segments_flushed,
        }
    }
}

/// A flattened view of a [`StreamEvent`] for subscriptions.
#[derive(Debug, Clone, SimpleObject)]
pub struct StreamEventObject {
    /// Discriminator: `batch_accepted` | `segment_flushed` | `batch_rejected`.
    pub kind: String,
    /// Number of events (accepted batches).
    pub count: Option<u64>,
    /// Segment path (flushed segments).
    pub segment: Option<String>,
    /// Stream name (flushed segments).
    pub stream: Option<String>,
    /// Partition value (flushed segments).
    pub partition: Option<i64>,
    /// Row count (flushed segments).
    pub rows: Option<u64>,
    /// Byte size (flushed segments).
    pub bytes: Option<u64>,
    /// Reason code (rejected batches).
    pub reason: Option<String>,
    /// Event time (RFC 3339).
    pub at: String,
}

impl From<StreamEvent> for StreamEventObject {
    fn from(e: StreamEvent) -> Self {
        let kind = e.kind().to_string();
        match e {
            StreamEvent::BatchAccepted { count, at } => Self {
                kind,
                count: Some(count),
                segment: None,
                stream: None,
                partition: None,
                rows: None,
                bytes: None,
                reason: None,
                at: at.to_rfc3339(),
            },
            StreamEvent::SegmentFlushed {
                segment,
                stream,
                partition,
                rows,
                bytes,
                at,
            } => Self {
                kind,
                count: None,
                segment: Some(segment),
                stream: Some(stream),
                partition: Some(partition),
                rows: Some(rows),
                bytes: Some(bytes),
                reason: None,
                at: at.to_rfc3339(),
            },
            StreamEvent::BatchRejected { reason, at } => Self {
                kind,
                count: None,
                segment: None,
                stream: None,
                partition: None,
                rows: None,
                bytes: None,
                reason: Some(reason),
                at: at.to_rfc3339(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn input_converts_to_domain() {
        let input = RawEventInput {
            stream: "s".into(),
            timestamp: 1,
            key: "k".into(),
            payload: "hi".into(),
        };
        let ev = input.into_domain().unwrap();
        assert_eq!(ev.payload_len(), 2);
    }

    #[test]
    fn event_object_flattens() {
        let obj = StreamEventObject::from(StreamEvent::SegmentFlushed {
            segment: "s/0/x.parquet".into(),
            stream: "s".into(),
            partition: 0,
            rows: 3,
            bytes: 10,
            at: Utc::now(),
        });
        assert_eq!(obj.kind, "segment_flushed");
        assert_eq!(obj.rows, Some(3));
    }
}
