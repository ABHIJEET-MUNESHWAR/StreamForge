//! Domain validation errors for StreamForge.

use thiserror::Error;

/// Maximum length of a stream name.
pub const MAX_STREAM_LEN: usize = 128;
/// Maximum length of an event key.
pub const MAX_KEY_LEN: usize = 256;
/// Maximum size of a single event payload (1 MiB).
pub const MAX_PAYLOAD_LEN: usize = 1024 * 1024;

/// An error produced when constructing or validating a domain value.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InvalidEvent {
    /// The stream name was empty.
    #[error("stream name must not be empty")]
    EmptyStream,
    /// The stream name exceeded [`MAX_STREAM_LEN`].
    #[error("stream name too long: {0} bytes")]
    StreamTooLong(usize),
    /// The event key exceeded [`MAX_KEY_LEN`].
    #[error("event key too long: {0} bytes")]
    KeyTooLong(usize),
    /// The payload exceeded [`MAX_PAYLOAD_LEN`].
    #[error("payload too large: {0} bytes")]
    PayloadTooLarge(usize),
    /// The timestamp was negative.
    #[error("timestamp must be non-negative: {0}")]
    NegativeTimestamp(i64),
}

impl InvalidEvent {
    /// A stable, machine-readable code for the error.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::EmptyStream => "empty_stream",
            Self::StreamTooLong(_) => "stream_too_long",
            Self::KeyTooLong(_) => "key_too_long",
            Self::PayloadTooLarge(_) => "payload_too_large",
            Self::NegativeTimestamp(_) => "negative_timestamp",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_stable() {
        assert_eq!(InvalidEvent::EmptyStream.code(), "empty_stream");
        assert_eq!(InvalidEvent::PayloadTooLarge(5).code(), "payload_too_large");
        assert_eq!(
            InvalidEvent::NegativeTimestamp(-1).code(),
            "negative_timestamp"
        );
    }

    #[test]
    fn display_is_human_readable() {
        assert!(InvalidEvent::StreamTooLong(200).to_string().contains("200"));
    }
}
