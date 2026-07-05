//! # streamforge-infra
//!
//! Concrete adapters for StreamForge's ports: an `object_store`-backed blob
//! store, a Parquet segment codec, an in-memory partitioned manifest, a
//! broadcast event bus, and a deterministic data generator.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod bus;
pub mod codec;
pub mod generator;
pub mod manifest;
pub mod object_store_adapter;

pub use bus::BroadcastEventBus;
pub use codec::ParquetSegmentCodec;
pub use generator::{generate, GeneratorPlan};
pub use manifest::MemoryManifestStore;
pub use object_store_adapter::ObjectStoreAdapter;
