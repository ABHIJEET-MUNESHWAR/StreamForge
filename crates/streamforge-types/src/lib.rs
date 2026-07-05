//! # streamforge-types
//!
//! Pure domain types for StreamForge — a streaming ingestion service that
//! batches events into partitioned, columnar Parquet segments persisted to an
//! object store, indexed by a queryable manifest.
//!
//! This crate has no I/O and no framework dependencies.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod error;
pub mod event;
pub mod ids;
pub mod query;
pub mod segment;

pub use error::{InvalidEvent, MAX_KEY_LEN, MAX_PAYLOAD_LEN, MAX_STREAM_LEN};
pub use event::{RawEvent, TimeRange};
pub use ids::{PartitionKey, SegmentId, StreamId};
pub use query::RangeQuery;
pub use segment::{QueryHit, SegmentMeta, StoreStats};
