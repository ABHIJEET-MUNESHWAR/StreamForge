//! Core error types spanning ports and the engine.

use streamforge_types::InvalidEvent;
use thiserror::Error;

/// An error at an outbound port (object store, manifest, serde).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PortError {
    /// The dependency is temporarily unavailable.
    #[error("port unavailable: {0}")]
    Unavailable(String),
    /// The operation timed out.
    #[error("port timed out: {0}")]
    Timeout(String),
    /// The stored data could not be encoded/decoded.
    #[error("codec error: {0}")]
    Codec(String),
    /// An unexpected internal error.
    #[error("internal error: {0}")]
    Internal(String),
}

impl PortError {
    /// Whether a retry might succeed.
    #[must_use]
    pub const fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable(_) | Self::Timeout(_))
    }

    /// A stable code for metrics/labels.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Unavailable(_) => "unavailable",
            Self::Timeout(_) => "timeout",
            Self::Codec(_) => "codec",
            Self::Internal(_) => "internal",
        }
    }
}

/// The top-level error returned by engine operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CoreError {
    /// A domain-validation failure.
    #[error(transparent)]
    Invalid(#[from] InvalidEvent),
    /// The ingest batch exceeded the configured maximum.
    #[error("batch too large: {got} events (max {max})")]
    BatchTooLarge {
        /// Number of events submitted.
        got: usize,
        /// Configured maximum.
        max: usize,
    },
    /// The request was rate-limited.
    #[error("rate limited")]
    Throttled,
    /// A downstream port failed.
    #[error(transparent)]
    Port(#[from] PortError),
}

impl CoreError {
    /// A stable code for metrics/labels.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Invalid(e) => e.code(),
            Self::BatchTooLarge { .. } => "batch_too_large",
            Self::Throttled => "throttled",
            Self::Port(e) => e.code(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_classification() {
        assert!(PortError::Unavailable("x".into()).is_retryable());
        assert!(!PortError::Codec("x".into()).is_retryable());
    }

    #[test]
    fn core_error_codes() {
        assert_eq!(CoreError::Throttled.code(), "throttled");
        assert_eq!(
            CoreError::BatchTooLarge { got: 5, max: 1 }.code(),
            "batch_too_large"
        );
        assert_eq!(
            CoreError::Port(PortError::Timeout("t".into())).code(),
            "timeout"
        );
    }
}
