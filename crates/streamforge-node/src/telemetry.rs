//! Telemetry: structured `tracing` logging and a Prometheus metrics recorder.

use std::sync::atomic::{AtomicBool, Ordering};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

static TRACING_STARTED: AtomicBool = AtomicBool::new(false);

/// Initializes the global tracing subscriber exactly once (idempotent).
pub fn init_tracing(json: bool) {
    if TRACING_STARTED.swap(true, Ordering::SeqCst) {
        return;
    }
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,streamforge=debug"));
    let registry = tracing_subscriber::registry().with(filter);
    if json {
        let _ = registry
            .with(fmt::layer().json().flatten_event(true))
            .try_init();
    } else {
        let _ = registry.with(fmt::layer().compact()).try_init();
    }
}

/// Builds a Prometheus recorder handle without installing it globally.
#[must_use]
pub fn build_recorder() -> PrometheusHandle {
    PrometheusBuilder::new().build_recorder().handle()
}

/// Installs a global Prometheus recorder and returns its render handle.
#[must_use]
pub fn install_recorder() -> PrometheusHandle {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    if metrics::set_global_recorder(recorder).is_err() {
        return build_recorder();
    }
    handle
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recorder_renders() {
        let _ = build_recorder().render();
    }

    #[test]
    fn init_tracing_idempotent() {
        init_tracing(false);
        init_tracing(true);
    }
}
