//! Query request types.

use serde::{Deserialize, Serialize};

use crate::event::TimeRange;
use crate::ids::StreamId;

/// A range query over a single stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeQuery {
    /// The stream to scan.
    pub stream: StreamId,
    /// The time window `[start, end)`.
    pub range: TimeRange,
    /// Optional exact key filter.
    pub key: Option<String>,
    /// Maximum number of hits to return.
    pub limit: usize,
}

impl RangeQuery {
    /// Builds a query with a sane default limit if `limit` is zero.
    #[must_use]
    pub fn new(stream: StreamId, range: TimeRange, key: Option<String>, limit: usize) -> Self {
        Self {
            stream,
            range,
            key,
            limit: if limit == 0 { 1000 } else { limit },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_limit_defaults() {
        let q = RangeQuery::new(
            StreamId::parse("s").unwrap(),
            TimeRange::new(0, 10),
            None,
            0,
        );
        assert_eq!(q.limit, 1000);
    }
}
