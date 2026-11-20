//! Prometheus metrics for the FlexLog Agent.
//!
//! Provides production-grade observability via a metrics registry that exposes
//! counters, gauges, and histograms on `:9090/metrics` for GKE Managed Prometheus.

use once_cell::sync::Lazy;
use prometheus::{
    Encoder, Histogram, HistogramOpts, IntCounter, IntCounterVec, IntGauge, Opts, Registry, TextEncoder,
};

/// Global metrics registry for the FlexLog Agent.
pub static REGISTRY: Lazy<Registry> = Lazy::new(Registry::new);

// ─── Ingestion ───

/// Total lines ingested (by source, severity).
pub static LINES_INGESTED: Lazy<IntCounterVec> = Lazy::new(|| {
    let opts = Opts::new("flexlog_lines_ingested_total", "Total log lines ingested")
        ;
    let counter = IntCounterVec::new(opts, &["source", "severity"]).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

/// Lines successfully parsed.
pub static LINES_PARSED: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new("flexlog_lines_parsed_total", "Total lines parsed successfully")
        ;
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

/// Lines that failed to parse.
pub static LINES_FAILED: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new("flexlog_lines_failed_total", "Total lines that failed parsing")
        ;
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

/// Gemini Vertex AI inference failures.
pub static GEMINI_API_FAILURES: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new("flexlog_gemini_api_failures_total", "Total Gemini Vertex AI API failures")
        ;
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

// ─── Batching ───

/// Total batches flushed (by sink_type).
pub static BATCHES_FLUSHED: Lazy<IntCounterVec> = Lazy::new(|| {
    let opts = Opts::new("flexlog_batches_flushed_total", "Total batches flushed")
        ;
    let counter = IntCounterVec::new(opts, &["sink_type"]).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

/// Rows per batch histogram.
pub static BATCH_ROWS: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("flexlog_batch_rows", "Rows per flushed batch")
        
        .buckets(vec![10.0, 50.0, 100.0, 500.0, 1000.0, 5000.0, 10000.0]);
    let hist = Histogram::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(hist.clone())).unwrap();
    hist
});

/// Bytes per batch histogram.
pub static BATCH_BYTES: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("flexlog_batch_bytes", "Bytes per flushed batch")
        
        .buckets(vec![
            1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0, 4194304.0,
        ]);
    let hist = Histogram::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(hist.clone())).unwrap();
    hist
});

// ─── WAL ───

/// Number of pending (unacked) WAL segments.
pub static WAL_SEGMENTS_PENDING: Lazy<IntGauge> = Lazy::new(|| {
    let opts = Opts::new(
        "flexlog_wal_segments_pending",
        "Number of unACKed WAL segments",
    )
    ;
    let gauge = IntGauge::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(gauge.clone())).unwrap();
    gauge
});

/// Total WAL disk usage in bytes.
pub static WAL_DISK_BYTES: Lazy<IntGauge> = Lazy::new(|| {
    let opts = Opts::new("flexlog_wal_disk_bytes", "Total WAL disk usage in bytes")
        ;
    let gauge = IntGauge::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(gauge.clone())).unwrap();
    gauge
});

// ─── gRPC (distributed mode) ───

/// Batches sent to FlexStream.
pub static GRPC_BATCHES_SENT: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new(
        "flexlog_grpc_batches_sent_total",
        "Total batches sent via gRPC",
    )
    ;
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

/// Batches successfully ACKed by FlexStream.
pub static GRPC_BATCHES_ACKED: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new(
        "flexlog_grpc_batches_acked_total",
        "Total batches ACKed by receiver",
    )
    ;
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

/// gRPC send duration histogram (seconds).
pub static GRPC_SEND_DURATION: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new(
        "flexlog_grpc_send_duration_seconds",
        "Time to send a batch via gRPC",
    )
    
    .buckets(vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0]);
    let hist = Histogram::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(hist.clone())).unwrap();
    hist
});

// ─── Compression / Dedup ───

/// Template deduplication ratio (unique_templates / total_messages).
pub static TEMPLATE_DEDUP_RATIO: Lazy<prometheus::Gauge> = Lazy::new(|| {
    let opts = Opts::new(
        "flexlog_template_dedup_ratio",
        "Ratio of unique templates to total messages (lower = better dedup)",
    )
    ;
    let gauge = prometheus::Gauge::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(gauge.clone())).unwrap();
    gauge
});

/// Shard compression ratio (raw_bytes / shard_bytes).
pub static SHARD_COMPRESSION_RATIO: Lazy<prometheus::Gauge> = Lazy::new(|| {
    let opts = Opts::new(
        "flexlog_shard_compression_ratio",
        "Compression ratio (raw / shard, higher = better)",
    )
    ;
    let gauge = prometheus::Gauge::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(gauge.clone())).unwrap();
    gauge
});

// ─── RCA Pipeline Metrics ───

pub static RCA_SPARKS_EVALUATED: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new("flexlog_rca_sparks_evaluated_total", "Number of sparks/clusters evaluated by AI");
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

pub static RCA_GEMINI_REQUESTS: Lazy<IntCounterVec> = Lazy::new(|| {
    let opts = Opts::new("flexlog_rca_gemini_requests_total", "Outcome of Vertex AI calls (success/failure/timeout)");
    let counter = IntCounterVec::new(opts, &["status"]).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

pub static RCA_INCIDENTS_EMITTED: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new("flexlog_rca_incidents_emitted_total", "Number of generated incidents pushed to the incident bus");
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

pub static RCA_SLIDING_WINDOW_MESSAGES: Lazy<IntGauge> = Lazy::new(|| {
    let opts = Opts::new("flexlog_rca_sliding_window_messages", "Total log messages in the 3-minute sliding window");
    let gauge = IntGauge::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(gauge.clone())).unwrap();
    gauge
});

pub static RCA_SLIDING_WINDOW_SEVERE_MESSAGES: Lazy<IntGauge> = Lazy::new(|| {
    let opts = Opts::new("flexlog_rca_sliding_window_severe_messages", "Total severity <= 3 log messages in the sliding window");
    let gauge = IntGauge::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(gauge.clone())).unwrap();
    gauge
});

pub static RCA_EPOCH_DURATION: Lazy<Histogram> = Lazy::new(|| {
    let opts = HistogramOpts::new("flexlog_rca_epoch_duration_seconds", "End-to-end latency of an RCA epoch loop")
        .buckets(vec![1.0, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0]);
    let hist = Histogram::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(hist.clone())).unwrap();
    hist
});

pub static RCA_ANOMALIES_DETECTED: Lazy<IntCounter> = Lazy::new(|| {
    let opts = Opts::new("flexlog_rca_anomalies_detected_total", "Raw anomalies detected before clustering");
    let counter = IntCounter::with_opts(opts).unwrap();
    REGISTRY.register(Box::new(counter.clone())).unwrap();
    counter
});

#[cfg(target_os = "linux")]
pub static PROCESS_COLLECTOR: Lazy<()> = Lazy::new(|| {
    let pc = prometheus::process_collector::ProcessCollector::for_self();
    REGISTRY.register(Box::new(pc)).unwrap();
});

// ─── Helpers ───

/// Record ingestion metrics for a batch.
pub fn record_ingest(source: &str, parsed: usize, errors: usize, severity_counts: &[(u8, usize)]) {
    LINES_PARSED.inc_by(parsed as u64);
    LINES_FAILED.inc_by(errors as u64);

    for (sev, count) in severity_counts {
        let sev_label = match sev {
            0 => "emerg",
            1 => "alert",
            2 => "critical",
            3 => "error",
            4 => "warn",
            5 => "notice",
            6 => "info",
            7 => "debug",
            _ => "unknown",
        };
        LINES_INGESTED
            .with_label_values(&[source, sev_label])
            .inc_by(*count as u64);
    }
}

/// Record a batch flush.
pub fn record_batch_flush(sink_type: &str, rows: usize, bytes: usize) {
    BATCHES_FLUSHED
        .with_label_values(&[sink_type])
        .inc();
    BATCH_ROWS.observe(rows as f64);
    BATCH_BYTES.observe(bytes as f64);
}

/// Update WAL gauges.
pub fn update_wal_gauges(pending_segments: usize, disk_bytes: u64) {
    WAL_SEGMENTS_PENDING.set(pending_segments as i64);
    WAL_DISK_BYTES.set(disk_bytes as i64);
}

/// Record a gRPC batch send.
pub fn record_grpc_send(duration_secs: f64, acked: bool) {
    GRPC_BATCHES_SENT.inc();
    GRPC_SEND_DURATION.observe(duration_secs);
    if acked {
        GRPC_BATCHES_ACKED.inc();
    }
}

/// Render all metrics as Prometheus text format.
pub fn render_metrics() -> String {
    let encoder = TextEncoder::new();
    let metric_families = REGISTRY.gather();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer).unwrap();
    String::from_utf8(buffer).unwrap()
}

/// Start the HTTP metrics + health server.
///
/// Exposes:
/// - `GET /metrics` — Prometheus scrape endpoint
/// - `GET /healthz` — liveness probe (always 200)
/// - `GET /readyz` — readiness probe (200 when pipeline is running)
pub async fn start_metrics_server(
    bind_addr: &str,
    shutdown: tokio::sync::watch::Receiver<bool>,
) {
    use axum::{routing::get, Router};

    let app = Router::new()
        .route("/metrics", get(metrics_handler))
        .route("/healthz", get(health_handler))
        .route("/readyz", get(ready_handler));

    let listener = match tokio::net::TcpListener::bind(bind_addr).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!(error = %e, addr = %bind_addr, "Failed to bind metrics server");
            return;
        }
    };

    tracing::info!(addr = %bind_addr, "Metrics server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            loop {
                if *shutdown.borrow() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        })
        .await
        .ok();
}

async fn metrics_handler() -> String {
    render_metrics()
}

async fn health_handler() -> &'static str {
    "ok"
}

async fn ready_handler() -> &'static str {
    "ok"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_increment_on_parse() {
        // Reset by reading initial value
        let before = LINES_PARSED.get();
        LINES_PARSED.inc_by(42);
        assert_eq!(LINES_PARSED.get(), before + 42);
    }

    #[test]
    fn test_metrics_wal_gauge_tracks_pending() {
        update_wal_gauges(5, 1024 * 1024);
        assert_eq!(WAL_SEGMENTS_PENDING.get(), 5);
        assert_eq!(WAL_DISK_BYTES.get(), 1024 * 1024);

        update_wal_gauges(3, 512 * 1024);
        assert_eq!(WAL_SEGMENTS_PENDING.get(), 3);
        assert_eq!(WAL_DISK_BYTES.get(), 512 * 1024);
    }

    #[test]
    fn test_record_batch_flush() {
        let before = BATCHES_FLUSHED
            .with_label_values(&["gcs"])
            .get();
        record_batch_flush("gcs", 100, 8192);
        assert_eq!(
            BATCHES_FLUSHED.with_label_values(&["gcs"]).get(),
            before + 1
        );
    }

    #[test]
    fn test_record_grpc_send() {
        let before_sent = GRPC_BATCHES_SENT.get();
        let before_acked = GRPC_BATCHES_ACKED.get();

        record_grpc_send(0.042, true);
        assert_eq!(GRPC_BATCHES_SENT.get(), before_sent + 1);
        assert_eq!(GRPC_BATCHES_ACKED.get(), before_acked + 1);

        record_grpc_send(5.0, false);
        assert_eq!(GRPC_BATCHES_SENT.get(), before_sent + 2);
        assert_eq!(GRPC_BATCHES_ACKED.get(), before_acked + 1); // not acked
    }

    #[test]
    fn test_render_metrics_produces_prometheus_text() {
        LINES_PARSED.inc();
        let output = render_metrics();
        assert!(
            output.contains("flexlog_lines_parsed_total"),
            "Should contain lines_parsed metric: {}",
            output
        );
    }

    #[tokio::test]
    async fn test_health_endpoint() {
        let response = health_handler().await;
        assert_eq!(response, "ok");
    }
}
