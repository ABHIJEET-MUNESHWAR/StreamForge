//! Criterion benchmarks for the StreamForge pipeline.
//!
//! Complexity notes:
//! - `ingest` buffers events into per-(stream, partition) vectors: O(n) in the
//!   batch size, plus O(rows) Parquet encoding on each segment flush.
//! - `range_query` prunes segments by partition via a BTreeMap range scan
//!   (O(log S + k) over S segments), then decodes k matching segments in
//!   O(rows) each. Space is O(rows) per decoded segment.

use std::sync::Arc;

use criterion::{criterion_group, criterion_main, BatchSize, Criterion};
use streamforge_core::{EngineConfig, QueryService, StreamEngine};
use streamforge_infra::{
    generate, BroadcastEventBus, GeneratorPlan, MemoryManifestStore, ObjectStoreAdapter,
    ParquetSegmentCodec,
};
use streamforge_resilience::{RateLimiter, SystemClock};
use streamforge_types::{RangeQuery, StreamId, TimeRange};
use tokio::runtime::Runtime;

fn engine(cfg: EngineConfig) -> (StreamEngine, QueryService) {
    let store = Arc::new(ObjectStoreAdapter::in_memory());
    let codec = Arc::new(ParquetSegmentCodec::new());
    let manifest = Arc::new(MemoryManifestStore::new());
    let bus = Arc::new(BroadcastEventBus::new(64));
    let limiter = RateLimiter::new(1e12, 1e12, Arc::new(SystemClock::new()));
    let engine = StreamEngine::new(
        store.clone(),
        codec.clone(),
        manifest.clone(),
        bus,
        limiter,
        cfg.clone(),
    );
    let query = QueryService::new(store, codec, manifest, cfg);
    (engine, query)
}

fn plan(events: usize) -> Vec<streamforge_types::RawEvent> {
    generate(GeneratorPlan {
        events,
        devices: 16,
        interval_ms: 10,
        payload_bytes: 128,
    })
}

fn bench_ingest(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let cfg = EngineConfig {
        segment_max_rows: 1_000,
        ..EngineConfig::default()
    };
    c.bench_function("ingest_2000", |b| {
        b.iter_batched(
            || plan(2_000),
            |events| {
                rt.block_on(async {
                    let (engine, _q) = engine(cfg.clone());
                    engine.ingest(events).await.unwrap();
                    engine.flush().await.unwrap();
                })
            },
            BatchSize::SmallInput,
        )
    });
}

fn bench_query(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let cfg = EngineConfig {
        segment_max_rows: 1_000,
        ..EngineConfig::default()
    };
    let (engine, query) = engine(cfg.clone());
    rt.block_on(async {
        engine.ingest(plan(5_000)).await.unwrap();
        engine.flush().await.unwrap();
    });
    let stream = StreamId::parse("fleet.telemetry").unwrap();
    c.bench_function("range_query_5000", |b| {
        b.iter(|| {
            rt.block_on(async {
                query
                    .range_query(&RangeQuery::new(
                        stream.clone(),
                        TimeRange::new(0, i64::MAX),
                        None,
                        1_000,
                    ))
                    .await
                    .unwrap()
            })
        })
    });
}

criterion_group!(benches, bench_ingest, bench_query);
criterion_main!(benches);
