//! # streamforge-api
//!
//! The GraphQL API for StreamForge: batch ingest + explicit flush mutations,
//! partition-pruned range queries, store statistics, and a live pipeline-event
//! subscription (CQRS read side).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod schema;
pub mod types;

pub use schema::{
    build_schema, ApiContext, MutationRoot, QueryRoot, ReadOnlySchema, StreamForgeSchema,
    SubscriptionRoot,
};
pub use types::{
    IngestReceiptObject, QueryHitObject, RangeQueryInput, RawEventInput, StoreStatsObject,
    StreamEventObject,
};
