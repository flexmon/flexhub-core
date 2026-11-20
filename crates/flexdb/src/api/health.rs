//! Health, readiness, and metrics endpoints for K8s probes.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;

use crate::AppState;

/// GET /health — liveness probe, and the one endpoint that says which build
/// this is.
///
/// Still 200-if-alive with no dependencies touched, so it stays safe as a
/// kubelet liveness probe; the body is for humans and for release verification.
/// A probe only reads the status code, so adding it changes nothing there.
///
/// Two versions, because a packaged build has two. `engine` is compiled in.
/// `product` comes from the environment (see [`crate::product_version`]) and is
/// omitted entirely for a plain build of this repository — reporting one number
/// under both names would be worse than reporting one number.
///
/// This is the answer to "which image is actually running?" when the tag is a
/// branch name that has been repushed. The image labels record the same pair,
/// but reading those needs registry access; this needs a port-forward.
pub async fn handle_health() -> Response {
    let mut body = serde_json::json!({
        "status": "ok",
        "engine_version": crate::ENGINE_VERSION,
    });
    if let Some(p) = crate::product_version() {
        body["product_version"] = serde_json::Value::String(p);
    }
    (StatusCode::OK, Json(body)).into_response()
}

/// GET /ready — readiness probe.
/// Returns 200 only when tables are loaded and server is accepting queries.
///
/// A partly-loaded catalog still serves queries, so it still reports 200 —
/// dropping the pod out of rotation would not bring the missing datasets back.
/// It reports `degraded: true` alongside the declared-vs-loaded counts and the
/// per-dataset reasons instead, so a shortfall is visible without grepping the
/// startup log.
pub async fn handle_ready(
    State(state): State<Arc<AppState>>,
) -> Response {
    if state.ready.load(Ordering::Relaxed) {
        let catalog = state.catalog.read().await;
        let report = &catalog.load_report;
        let mut body = serde_json::json!({
            "status": "ready",
            "tables": catalog.table_count(),
            "datasets_declared": report.declared,
            "datasets_loaded": report.loaded,
        });
        if !report.is_clean() {
            body["degraded"] = serde_json::Value::Bool(true);
            body["datasets_failed"] = serde_json::json!(report.failed);
            body["datasets_partial"] = serde_json::json!(report.partial);
        }
        (StatusCode::OK, Json(body)).into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({
            "status": "not_ready",
        }))).into_response()
    }
}

/// GET /metrics — Prometheus-style text metrics.
///
/// Uses the structured FlexMetrics system for full histogram + counter exposition.
pub async fn handle_metrics(
    State(state): State<Arc<AppState>>,
) -> Response {
    let catalog = state.catalog.read().await;
    let tables = catalog.table_count();
    let permits = state.query_semaphore.available_permits();

    // Core metrics from FlexMetrics
    let cache_capacity = state.autotune_config.cache_mb * 1024 * 1024;
    let cache_hits = state.shard_cache.hits.load(std::sync::atomic::Ordering::Relaxed);
    let cache_misses = state.shard_cache.misses.load(std::sync::atomic::Ordering::Relaxed);
    let body = state.metrics.render_all(
        state.shard_cache.size_bytes(),
        state.shard_cache.entry_count(),
        cache_capacity,
        cache_hits,
        cache_misses,
        tables,
        permits,
    );

    // Append auto-tune configuration metrics
    let tune_metrics = state.autotune_config.prometheus_metrics();
    let body = format!(
        "{}\n# HELP flexdb_autotune Auto-tuned configuration values\n# TYPE flexdb_autotune gauge\n{}",
        body, tune_metrics
    );

    (
        StatusCode::OK,
        [("content-type", "text/plain; charset=utf-8")],
        body,
    ).into_response()
}

/// GET /cache — cache statistics and status in JSON format.
pub async fn handle_cache_stats(
    State(state): State<Arc<AppState>>,
) -> Response {
    let hits = state.shard_cache.hits.load(Ordering::Relaxed);
    let misses = state.shard_cache.misses.load(Ordering::Relaxed);
    let size_bytes = state.shard_cache.size_bytes();
    let entry_count = state.shard_cache.entry_count();
    let capacity_bytes = state.autotune_config.cache_mb * 1024 * 1024;
    let index_hits = state.shard_cache.indices.hits.load(Ordering::Relaxed);
    let index_misses = state.shard_cache.indices.misses.load(Ordering::Relaxed);
    let disk_stats = state.root_store.as_ref().and_then(|s| s.disk_cache_stats());

    let (disk_hits, disk_misses) = disk_stats.unwrap_or((0, 0));

    let body = serde_json::json!({
        "in_memory": {
            "hits": hits,
            "misses": misses,
            "hit_ratio": if hits + misses > 0 { hits as f64 / (hits + misses) as f64 } else { 0.0 },
            "size_bytes": size_bytes,
            "capacity_bytes": capacity_bytes,
            "entry_count": entry_count,
        },
        "shard_index": {
            "hits": index_hits,
            "misses": index_misses,
        },
        "disk_cache": {
            "hits": disk_hits,
            "misses": disk_misses,
        }
    });

    (StatusCode::OK, Json(body)).into_response()
}
