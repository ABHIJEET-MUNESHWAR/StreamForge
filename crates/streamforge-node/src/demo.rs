//! A self-contained demo: synthesize events, ingest, flush, then query.

use std::sync::Arc;

use streamforge_core::{EngineConfig, QueryService, StreamEngine};
use streamforge_infra::{
    generate, BroadcastEventBus, GeneratorPlan, MemoryManifestStore, ObjectStoreAdapter,
    ParquetSegmentCodec,
};
use streamforge_resilience::{RateLimiter, SystemClock};
use streamforge_types::{RangeQuery, StreamId, TimeRange};

use crate::config::DemoArgs;

/// Runs the end-to-end demo and prints an ASCII report.
///
/// # Errors
/// Returns an error if any pipeline stage fails.
pub async fn run(args: DemoArgs) -> anyhow::Result<()> {
    let cfg = EngineConfig {
        segment_max_rows: 1_000,
        ..EngineConfig::default()
    };
    let store = Arc::new(ObjectStoreAdapter::in_memory());
    let codec = Arc::new(ParquetSegmentCodec::new());
    let manifest = Arc::new(MemoryManifestStore::new());
    let bus = Arc::new(BroadcastEventBus::new(1024));
    let limiter = RateLimiter::new(
        cfg.ingest_capacity,
        cfg.ingest_refill_per_sec,
        Arc::new(SystemClock::new()),
    );
    let engine = StreamEngine::new(
        store.clone(),
        codec.clone(),
        manifest.clone(),
        bus,
        limiter,
        cfg.clone(),
    );
    let query = QueryService::new(store, codec, manifest, cfg.clone());

    let plan = GeneratorPlan {
        events: args.events,
        devices: args.devices,
        interval_ms: 10,
        payload_bytes: args.payload_bytes,
    };
    let events = generate(plan);
    let total = events.len();

    let mut accepted = 0u64;
    let mut flushed = 0u64;
    for chunk in events.chunks(cfg.max_batch) {
        let receipt = engine.ingest(chunk.to_vec()).await?;
        accepted += receipt.accepted;
        flushed += receipt.segments_flushed;
    }
    flushed += engine.flush().await?;

    let stream = StreamId::parse("fleet.telemetry")?;
    let stats = engine.stats().await?;

    let full = query
        .range_query(&RangeQuery::new(
            stream.clone(),
            TimeRange::new(0, i64::MAX),
            None,
            10,
        ))
        .await?;

    let device0 = query
        .range_query(&RangeQuery::new(
            stream,
            TimeRange::new(0, i64::MAX),
            Some("device-000".to_string()),
            5,
        ))
        .await?;

    println!("== StreamForge demo ==");
    println!("synthesized events   : {total}");
    println!("accepted             : {accepted}");
    println!("segments flushed     : {flushed}");
    println!("-- store stats --");
    println!("  segments           : {}", stats.segments);
    println!("  events             : {}", stats.events);
    println!("  streams            : {}", stats.streams);
    println!("  partitions         : {}", stats.partitions);
    println!("  bytes              : {}", stats.bytes);
    println!("-- sample (first {}) --", full.len());
    for hit in &full {
        println!(
            "  ts={:>8} key={:<12} payload={}B seg={}",
            hit.timestamp, hit.key, hit.payload_len, hit.segment
        );
    }
    println!("-- key filter device-000 ({}) --", device0.len());
    for hit in &device0 {
        println!("  ts={:>8} key={}", hit.timestamp, hit.key);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn demo_runs_small() {
        run(DemoArgs {
            events: 200,
            devices: 4,
            payload_bytes: 16,
        })
        .await
        .unwrap();
    }
}
