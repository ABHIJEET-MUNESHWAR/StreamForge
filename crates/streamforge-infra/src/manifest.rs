//! An in-memory [`ManifestStore`]: a time-partitioned index of segments with
//! partition-pruned range lookups.

use std::collections::BTreeMap;

use async_trait::async_trait;
use parking_lot::RwLock;
use streamforge_core::{ManifestStore, PortError};
use streamforge_types::{SegmentMeta, StoreStats, StreamId, TimeRange};

type Key = (String, i64);

/// A concurrent, in-memory manifest keyed by `(stream, partition)`.
#[derive(Default)]
pub struct MemoryManifestStore {
    inner: RwLock<BTreeMap<Key, Vec<SegmentMeta>>>,
}

impl MemoryManifestStore {
    /// Creates an empty manifest.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ManifestStore for MemoryManifestStore {
    async fn append(&self, meta: SegmentMeta) -> Result<(), PortError> {
        let key = (meta.stream.to_string(), meta.partition.value());
        self.inner.write().entry(key).or_default().push(meta);
        Ok(())
    }

    async fn segments_in_range(
        &self,
        stream: &StreamId,
        range: TimeRange,
    ) -> Result<Vec<SegmentMeta>, PortError> {
        let name = stream.to_string();
        let guard = self.inner.read();
        // Partition pruning: only scan this stream's partition keys.
        let lower = (name.clone(), i64::MIN);
        let upper = (name.clone(), i64::MAX);
        let mut out: Vec<SegmentMeta> = guard
            .range(lower..=upper)
            .filter(|((s, _), _)| *s == name)
            .flat_map(|(_, v)| v.iter())
            .filter(|m| m.overlaps(range))
            .cloned()
            .collect();
        out.sort_by_key(|m| (m.min_timestamp, m.id.as_str().to_string()));
        Ok(out)
    }

    async fn stats(&self) -> Result<StoreStats, PortError> {
        let guard = self.inner.read();
        let mut streams = std::collections::HashSet::new();
        let mut partitions = std::collections::HashSet::new();
        let mut segments = 0u64;
        let mut events = 0u64;
        let mut bytes = 0u64;
        for ((s, p), v) in guard.iter() {
            streams.insert(s.clone());
            partitions.insert((s.clone(), *p));
            for m in v {
                segments += 1;
                events += m.row_count;
                bytes += m.byte_size;
            }
        }
        Ok(StoreStats {
            segments,
            events,
            streams: streams.len() as u64,
            partitions: partitions.len() as u64,
            bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use streamforge_types::{PartitionKey, SegmentId};

    fn meta(stream: &str, partition: i64, min: i64, max: i64) -> SegmentMeta {
        SegmentMeta {
            id: SegmentId::from_path(format!("{stream}/{partition}/s.parquet")),
            stream: StreamId::parse(stream).unwrap(),
            partition: PartitionKey(partition),
            row_count: 4,
            min_timestamp: min,
            max_timestamp: max,
            byte_size: 128,
            created_at: chrono::Utc::now(),
        }
    }

    #[tokio::test]
    async fn prunes_by_range_and_stream() {
        let m = MemoryManifestStore::new();
        m.append(meta("a", 0, 0, 50)).await.unwrap();
        m.append(meta("a", 1, 60, 120)).await.unwrap();
        m.append(meta("b", 0, 0, 50)).await.unwrap();

        let hits = m
            .segments_in_range(&StreamId::parse("a").unwrap(), TimeRange::new(0, 55))
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].partition.value(), 0);
    }

    #[tokio::test]
    async fn stats_aggregate() {
        let m = MemoryManifestStore::new();
        m.append(meta("a", 0, 0, 50)).await.unwrap();
        m.append(meta("a", 1, 60, 120)).await.unwrap();
        let s = m.stats().await.unwrap();
        assert_eq!(s.segments, 2);
        assert_eq!(s.events, 8);
        assert_eq!(s.streams, 1);
        assert_eq!(s.partitions, 2);
        assert_eq!(s.bytes, 256);
    }
}
