//! The GraphQL schema: query/mutation/subscription roots and shared context.

use std::fmt::Display;
use std::sync::Arc;

use async_graphql::{Context, EmptyMutation, Object, Schema, Subscription};
use futures::{Stream, StreamExt};
use streamforge_core::{QueryService, StreamEngine, StreamEventStream};

use crate::types::{
    IngestReceiptObject, QueryHitObject, RangeQueryInput, RawEventInput, StoreStatsObject,
    StreamEventObject,
};

/// Shared context injected into every resolver.
#[derive(Clone)]
pub struct ApiContext {
    /// Write path (buffering + flushing engine).
    pub ingest: Arc<StreamEngine>,
    /// Read path (range queries over persisted segments).
    pub query: Arc<QueryService>,
    /// Live event stream for subscriptions.
    pub events: Arc<dyn StreamEventStream>,
}

/// The fully-typed schema alias.
pub type StreamForgeSchema = Schema<QueryRoot, MutationRoot, SubscriptionRoot>;

fn to_err<E: Display>(e: E) -> async_graphql::Error {
    async_graphql::Error::new(e.to_string())
}

/// Read-only queries.
pub struct QueryRoot;

#[Object]
impl QueryRoot {
    /// The API version.
    async fn api_version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    /// Store-wide statistics.
    async fn store_stats(&self, ctx: &Context<'_>) -> async_graphql::Result<StoreStatsObject> {
        let c = ctx.data_unchecked::<ApiContext>();
        Ok(c.ingest.stats().await.map_err(to_err)?.into())
    }

    /// A partition-pruned range query.
    async fn range_query(
        &self,
        ctx: &Context<'_>,
        input: RangeQueryInput,
    ) -> async_graphql::Result<Vec<QueryHitObject>> {
        let c = ctx.data_unchecked::<ApiContext>();
        let query = input.into_domain().map_err(to_err)?;
        let hits = c.query.range_query(&query).await.map_err(to_err)?;
        Ok(hits.into_iter().map(Into::into).collect())
    }
}

/// Write mutations.
pub struct MutationRoot;

#[Object]
impl MutationRoot {
    /// Ingests a batch of events (auto-flushing full segments).
    async fn ingest(
        &self,
        ctx: &Context<'_>,
        events: Vec<RawEventInput>,
    ) -> async_graphql::Result<IngestReceiptObject> {
        let c = ctx.data_unchecked::<ApiContext>();
        let mut domain = Vec::with_capacity(events.len());
        for e in events {
            domain.push(e.into_domain().map_err(to_err)?);
        }
        Ok(c.ingest.ingest(domain).await.map_err(to_err)?.into())
    }

    /// Flushes all buffered partitions to the object store.
    async fn flush(&self, ctx: &Context<'_>) -> async_graphql::Result<u64> {
        let c = ctx.data_unchecked::<ApiContext>();
        c.ingest.flush().await.map_err(to_err)
    }
}

/// Live subscriptions (CQRS read side).
pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    /// Streams pipeline events (accepted / flushed / rejected).
    async fn stream_events(&self, ctx: &Context<'_>) -> impl Stream<Item = StreamEventObject> {
        let c = ctx.data_unchecked::<ApiContext>();
        c.events.subscribe().map(StreamEventObject::from)
    }
}

/// Builds the schema with depth/complexity limits and the shared context.
#[must_use]
pub fn build_schema(ctx: ApiContext) -> StreamForgeSchema {
    Schema::build(QueryRoot, MutationRoot, SubscriptionRoot)
        .limit_depth(12)
        .limit_complexity(512)
        .data(ctx)
        .finish()
}

/// A schema with no mutations (read-only surface).
pub type ReadOnlySchema = Schema<QueryRoot, EmptyMutation, SubscriptionRoot>;

#[cfg(test)]
mod tests {
    use super::*;
    use streamforge_core::EngineConfig;
    use streamforge_infra::{
        BroadcastEventBus, MemoryManifestStore, ObjectStoreAdapter, ParquetSegmentCodec,
    };
    use streamforge_resilience::{RateLimiter, SystemClock};

    fn ctx() -> ApiContext {
        let store = Arc::new(ObjectStoreAdapter::in_memory());
        let codec = Arc::new(ParquetSegmentCodec::new());
        let manifest = Arc::new(MemoryManifestStore::new());
        let bus = Arc::new(BroadcastEventBus::new(64));
        let limiter = RateLimiter::new(1e9, 1e9, Arc::new(SystemClock::new()));
        let engine = Arc::new(StreamEngine::new(
            store.clone(),
            codec.clone(),
            manifest.clone(),
            bus.clone(),
            limiter,
            EngineConfig {
                segment_max_rows: 2,
                ..EngineConfig::default()
            },
        ));
        let query = Arc::new(QueryService::new(
            store,
            codec,
            manifest,
            EngineConfig::default(),
        ));
        ApiContext {
            ingest: engine,
            query,
            events: bus,
        }
    }

    #[tokio::test]
    async fn ingest_then_query_roundtrip() {
        let schema = build_schema(ctx());
        let m = r#"mutation { ingest(events: [
            { stream: "s", timestamp: 1, key: "a", payload: "one" }
            { stream: "s", timestamp: 2, key: "a", payload: "two" }
        ]) { accepted segmentsFlushed } }"#;
        let res = schema.execute(m).await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
        assert!(res.data.to_string().contains("segmentsFlushed"));

        let q = r#"{ rangeQuery(input: { stream: "s", start: 0, end: 10, key: "a" }) { timestamp key payloadLen } }"#;
        let res = schema.execute(q).await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
        assert!(res.data.to_string().contains("timestamp"));
    }

    #[tokio::test]
    async fn flush_persists_partial() {
        let schema = build_schema(ctx());
        let m = r#"mutation { ingest(events: [
            { stream: "s", timestamp: 1, key: "a", payload: "one" }
        ]) { accepted } }"#;
        schema.execute(m).await;
        let res = schema.execute("mutation { flush }").await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
    }

    #[tokio::test]
    async fn store_stats_query() {
        let schema = build_schema(ctx());
        let res = schema.execute("{ storeStats { segments events } }").await;
        assert!(res.errors.is_empty(), "{:?}", res.errors);
    }

    #[tokio::test]
    async fn api_version_resolves() {
        let schema = build_schema(ctx());
        let res = schema.execute("{ apiVersion }").await;
        assert!(res.errors.is_empty());
    }

    #[tokio::test]
    async fn invalid_stream_rejected() {
        let schema = build_schema(ctx());
        let m = r#"mutation { ingest(events: [
            { stream: "", timestamp: 1, key: "a", payload: "x" }
        ]) { accepted } }"#;
        let res = schema.execute(m).await;
        assert!(!res.errors.is_empty());
    }
}
