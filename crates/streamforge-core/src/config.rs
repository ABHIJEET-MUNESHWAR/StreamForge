//! Engine configuration.

use std::time::Duration;

use streamforge_resilience::RetryPolicy;

/// Configuration for the streaming engine.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Time span (in timestamp units) covered by each partition.
    pub partition_span: i64,
    /// Flush a segment once a `(stream, partition)` buffer reaches this size.
    pub segment_max_rows: usize,
    /// Reject ingest batches larger than this.
    pub max_batch: usize,
    /// Token-bucket capacity for ingest.
    pub ingest_capacity: f64,
    /// Token-bucket refill rate (events/sec).
    pub ingest_refill_per_sec: f64,
    /// Per-port operation timeout.
    pub port_timeout: Duration,
    /// Retry policy for retryable port errors.
    pub retry: RetryPolicy,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            partition_span: 60_000, // one minute of millisecond timestamps
            segment_max_rows: 1_000,
            max_batch: 10_000,
            ingest_capacity: 100_000.0,
            ingest_refill_per_sec: 100_000.0,
            port_timeout: Duration::from_secs(5),
            retry: RetryPolicy::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_sane() {
        let c = EngineConfig::default();
        assert!(c.partition_span > 0);
        assert!(c.segment_max_rows > 0);
        assert!(c.max_batch >= c.segment_max_rows);
        assert!(c.ingest_capacity > 0.0);
    }
}
