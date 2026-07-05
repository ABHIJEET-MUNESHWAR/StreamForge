//! Composition root: wires adapters into the engine and builds the HTTP app.

use std::sync::Arc;

use anyhow::Context as _;
use async_graphql::http::{playground_source, GraphQLPlaygroundConfig};
use async_graphql_axum::{GraphQLRequest, GraphQLResponse, GraphQLSubscription};
use axum::{
    extract::State,
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use metrics_exporter_prometheus::PrometheusHandle;
use streamforge_api::{build_schema, ApiContext, StreamForgeSchema};
use streamforge_core::{EngineConfig, QueryService, StreamEngine};
use streamforge_infra::{
    BroadcastEventBus, MemoryManifestStore, ObjectStoreAdapter, ParquetSegmentCodec,
};
use streamforge_resilience::{RateLimiter, SystemClock};
use tower_http::trace::TraceLayer;

use crate::config::ServeArgs;

/// State shared across HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    /// The GraphQL schema.
    pub schema: StreamForgeSchema,
    /// The Prometheus render handle.
    pub metrics: PrometheusHandle,
}

/// Builds a fully-wired [`ApiContext`]. A single [`BroadcastEventBus`] is shared
/// as both the write-side sink and the read-side stream (CQRS).
///
/// # Errors
/// Returns an error if a local object-store backend cannot be initialized.
pub fn build_context(args: &ServeArgs) -> anyhow::Result<ApiContext> {
    let cfg = EngineConfig {
        partition_span: args.partition_span,
        segment_max_rows: args.segment_max_rows,
        ..EngineConfig::default()
    };
    let store: Arc<ObjectStoreAdapter> = match &args.data_dir {
        Some(dir) => {
            std::fs::create_dir_all(dir).with_context(|| format!("create data dir {dir}"))?;
            Arc::new(ObjectStoreAdapter::local(dir).context("init local object store")?)
        }
        None => Arc::new(ObjectStoreAdapter::in_memory()),
    };
    let codec = Arc::new(ParquetSegmentCodec::new());
    let manifest = Arc::new(MemoryManifestStore::new());
    let bus = Arc::new(BroadcastEventBus::new(args.event_capacity));
    let limiter = RateLimiter::new(
        cfg.ingest_capacity,
        cfg.ingest_refill_per_sec,
        Arc::new(SystemClock::new()),
    );
    let engine = Arc::new(StreamEngine::new(
        store.clone(),
        codec.clone(),
        manifest.clone(),
        bus.clone(),
        limiter,
        cfg.clone(),
    ));
    let query = Arc::new(QueryService::new(store, codec, manifest, cfg));
    Ok(ApiContext {
        ingest: engine,
        query,
        events: bus,
    })
}

/// Builds the axum application router.
pub fn build_app(ctx: ApiContext, metrics: PrometheusHandle) -> Router {
    let schema = build_schema(ctx);
    let state = AppState {
        schema: schema.clone(),
        metrics,
    };
    Router::new()
        .route("/graphql", get(graphql_playground).post(graphql_handler))
        .route_service("/graphql/ws", GraphQLSubscription::new(schema))
        .route("/health/live", get(health_live))
        .route("/health/ready", get(health_ready))
        .route("/metrics", get(metrics_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn graphql_handler(State(state): State<AppState>, req: GraphQLRequest) -> GraphQLResponse {
    state.schema.execute(req.into_inner()).await.into()
}

async fn graphql_playground() -> impl IntoResponse {
    Html(playground_source(
        GraphQLPlaygroundConfig::new("/graphql").subscription_endpoint("/graphql/ws"),
    ))
}

async fn health_live() -> impl IntoResponse {
    "OK"
}

async fn health_ready() -> impl IntoResponse {
    "READY"
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    state.metrics.render()
}

/// Binds the listener and serves until a shutdown signal is received.
pub async fn run_server(args: &ServeArgs, app: Router) -> anyhow::Result<()> {
    let addr = format!("{}:{}", args.host, args.port);
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("failed to bind {addr}"))?;
    let bound = listener.local_addr().context("no local addr")?;
    tracing::info!(%bound, "streamforge listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("server error")?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::build_recorder;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn app() -> Router {
        let ctx = build_context(&ServeArgs::default()).unwrap();
        build_app(ctx, build_recorder())
    }

    #[tokio::test]
    async fn health_ok() {
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/health/live")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    #[tokio::test]
    async fn metrics_renders() {
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/metrics")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = resp.into_body().collect().await.unwrap();
    }

    #[tokio::test]
    async fn graphql_post_executes() {
        let body = serde_json::json!({ "query": "{ apiVersion }" }).to_string();
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/graphql")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8_lossy(&bytes).contains("apiVersion"));
    }

    #[tokio::test]
    async fn playground_served() {
        let resp = app()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/graphql")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }
}
