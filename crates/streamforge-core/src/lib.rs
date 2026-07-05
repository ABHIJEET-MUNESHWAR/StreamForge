//! # streamforge-core
//!
//! The framework-free heart of StreamForge: outbound [`ports`], the streaming
//! [`StreamEngine`], and the [`QueryService`]. Depends only on domain types and
//! resilience primitives — never on web or storage frameworks.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod config;
pub mod engine;
pub mod error;
pub mod event;
pub mod ports;
pub mod query;

pub use config::EngineConfig;
pub use engine::{IngestReceipt, StreamEngine};
pub use error::{CoreError, PortError};
pub use event::StreamEvent;
pub use ports::{EventSink, ManifestStore, ObjectStorePort, SegmentCodec, StreamEventStream};
pub use query::QueryService;
