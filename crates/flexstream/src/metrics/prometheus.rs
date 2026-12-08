//! Prometheus metrics and K8s health endpoints.
//!
//! Comprehensive instrumentation for FlexStream pipelines:
//! - Per-partition throughput counters with table labels
//! - Batch processing latency histograms
//! - GCS write latency and size histograms
//! - LAG state cardinality gauges
//! - Consumer lag for HPA/KEDA autoscaling
//! - Event-time skew for data freshness monitoring
//! - Error/warning breakdown counters
//! - Process metrics (RSS, CPU) via prometheus process collector
//!
//! Metrics are exposed on /metrics (Prometheus text format), alongside
//! K8s health probes at /healthz and /readyz.
//!
//! All metrics follow the `flexstream_` prefix convention and use
//! snake_case naming per Prometheus best practices.

use axum::{http::StatusCode, routing::get, Router};
use prometheus::{
    Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec,
    IntGauge, IntGaugeVec, Opts, Registry, TextEncoder,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::info;

/// Collected metrics for a FlexStream pipeline.
///
/// Metrics are organized by concern area:
/// - **Throughput**: records consumed/produced, bytes in/out
/// - **Latency**: batch processing, GCS write, Avro decode
/// - **State**: LAG cardinality, active partitions, consumer lag
/// - **Health**: errors, warnings, event-time skew
pub struct FlexStreamMetrics {
    pub registry: Registry,

    // ─── Throughput Counters (labeled by partition + table) ───
    /// Total Kafka records consumed, labeled by {partition, source_index}.
    /// source_index: 0 = primary source, 1+ = union sources (union_sources order).
    pub records_consumed: IntCounterVec,
    /// Total output records produced, labeled by {partition, table}.
    pub records_produced: IntCounterVec,
    /// Total bytes consumed from Kafka, labeled by {partition}.
    pub bytes_consumed: IntCounterVec,
    /// Total bytes written to GCS, labeled by {table}.
    pub bytes_written: IntCounterVec,
    /// Total GCS shard writes, labeled by {table}.
    pub shards_written: IntCounterVec,
    /// Total rows successfully written to BigQuery via Storage Write API, labeled by {table}.
    pub bq_rows_written: IntCounterVec,
    /// Total Kafka loopback records published, labeled by {table}.
    pub loopback_published: IntCounterVec,
    /// Total batches processed, labeled by {partition}.
    pub batches_processed: IntCounterVec,

    // ─── Latency Histograms ───
    /// End-to-end batch processing latency (ms): Avro decode → LAG → buffer.
    pub batch_latency_ms: HistogramVec,
    /// GCS shard write latency (ms).
    pub gcs_write_latency_ms: Histogram,
    /// Avro decode latency per batch (ms).
    pub avro_decode_latency_ms: Histogram,
    /// JSON unnest + MAP extract latency per batch (ms).
    pub transform_latency_ms: Histogram,
    /// LAG delta computation latency per batch (ms).
    pub lag_latency_ms: Histogram,
    /// Flex encoding latency per shard (ms).
    pub encode_latency_ms: Histogram,

    // ─── State Gauges ───
    /// Unique entity keys in shared LAG state (across all partitions).
    pub lag_state_keys: IntGauge,
    /// Estimated LAG state memory in bytes.
    pub lag_state_bytes: IntGauge,
    /// LAG entries evicted on last shard flush.
    pub lag_evicted: IntCounter,
    /// Live entry count in `shared_slot_state` / `shared_direct_state` maps
    /// (backing `slot_window_state_update`, `direct_state_update`, `state_enrich`).
    /// Label: kind = "slot" | "direct".
    pub shared_state_size: IntGaugeVec,
    /// Entries evicted from shared state maps by the TTL evictor.
    /// Label: kind = "slot" | "direct".
    pub shared_state_evicted: IntCounterVec,
    /// Number of Kafka partitions assigned to this instance.
    pub partition_count: IntGauge,
    /// Total consumer lag across all assigned partitions.
    pub consumer_lag: IntGaugeVec,

    // ─── Health / Freshness ───
    /// Event-time skew per partition: wall clock − partition watermark (seconds).
    /// High values indicate backlog or stale data on specific partitions.
    pub event_time_skew_seconds: IntGaugeVec,
    /// Total unrecoverable processing errors (decode failures, GCS write errors).
    pub errors_total: IntCounterVec,
    /// Total recoverable warnings (partial decode, loopback fail, filter mismatch).
    pub warnings_total: IntCounterVec,
    /// Messages decoded with the startup schema instead of their own wire schema id,
    /// labeled by {source}. Non-zero means field order — not field name — decided how
    /// those rows were read, which is the one remaining way a decode can be wrong
    /// without erroring. Expected to be zero for any Confluent-framed producer.
    pub avro_fallback_decodes: IntCounterVec,
    /// Current shard index per partition (monotonically increasing).
    pub shard_index: IntGaugeVec,

    // ─── Pipeline Info (constant labels, for dashboards) ───
    /// Pipeline info gauge (always 1, carries pipeline_name label).
    pub pipeline_info: IntGaugeVec,

    // ─── Activity Tracking (for liveness) ───
    /// Unix timestamp (seconds) when the health server started (liveness warm-up).
    pub startup_at: AtomicU64,
    /// Per-source consumer health, evaluated by `/healthz` (CPENG-1372).
    pub source_health: crate::source::source_health::SourceHealthRegistry,
    /// Seconds since each source last received a message, labeled by {source, topic}.
    pub source_seconds_since_message: IntGaugeVec,
    /// Partitions assigned to each source, labeled by {source, topic}.
    pub source_assigned_partitions: IntGaugeVec,
    /// Unread messages on the broker per source from the last idle check (-1 = unknown).
    pub source_unread_messages: IntGaugeVec,
    /// 1 when the source is stuck (would fail liveness), else 0.
    pub source_stuck: IntGaugeVec,

    // ─── Checkpoint Metrics ───
    /// Bytes written per checkpoint, labeled by {tier} (boundary|sigterm).
    pub checkpoint_bytes: HistogramVec,
    /// Total checkpoint write time (ms), labeled by {tier}.
    pub checkpoint_latency_ms: HistogramVec,
    /// Per-file GCS write latency (ms), labeled by {tier, file_type}.
    pub checkpoint_gcs_latency_ms: HistogramVec,
    /// LAG entity keys included in most recent checkpoint.
    pub checkpoint_lag_keys: IntGauge,
    /// Window groups serialized in most recent checkpoint.
    pub checkpoint_window_groups: IntGauge,
    /// Total checkpoints attempted, labeled by {tier, result}.
    pub checkpoint_total: IntCounterVec,
    /// Startup recovery attempts, labeled by {result}.
    pub checkpoint_recovery_total: IntCounterVec,
    /// Shutdown event info (always 1), labeled by {cause, trigger}.
    pub shutdown_info: IntGaugeVec,

    // ─── Composable Stage Metrics ───
    /// Per-stage processing duration (seconds), labeled by {stage_type, stage_index}.
    /// Dashboard Layer 1: aggregate by pipeline → sum(rate(stage_duration_seconds_sum)) / sum(rate(stage_duration_seconds_count))
    /// Dashboard Layer 2: drill down by stage_type + stage_index.
    pub stage_duration_seconds: HistogramVec,
    /// Per-stage error count, labeled by {stage_type, error_policy}.
    pub stage_errors_total: IntCounterVec,
    /// Per-stage rows processed (input), labeled by {stage_type, stage_index}.
    pub stage_rows_in: IntCounterVec,
    /// Per-stage rows produced (output), labeled by {stage_type, stage_index}.
    pub stage_rows_out: IntCounterVec,
}

/// Histogram bucket boundaries for batch latency (milliseconds).
const LATENCY_BUCKETS_MS: &[f64] = &[1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0];

/// Histogram bucket boundaries for GCS write / encode latency (milliseconds).
const IO_LATENCY_BUCKETS_MS: &[f64] = &[10.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0];

/// Histogram bucket boundaries for stage duration (seconds).
/// Sub-millisecond to 5s — covers everything from pass-through to window flush.
const STAGE_DURATION_BUCKETS_S: &[f64] = &[0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0];

/// Histogram bucket boundaries for checkpoint bytes.
const CHECKPOINT_BYTES_BUCKETS: &[f64] = &[
    1024.0,        // 1 KB
    10240.0,       // 10 KB
    102400.0,      // 100 KB
    1048576.0,     // 1 MB
    10485760.0,    // 10 MB
    52428800.0,    // 50 MB
    104857600.0,   // 100 MB
    524288000.0,   // 500 MB
];

/// Histogram bucket boundaries for checkpoint latency (milliseconds).
const CHECKPOINT_LATENCY_BUCKETS_MS: &[f64] = &[
    100.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0, 30000.0, 60000.0,
];

impl FlexStreamMetrics {
    /// Create a new metrics registry with `pipeline` as a const label on every metric.
    /// This ensures multi-job clusters can filter by `pipeline="job-name"` in PromQL.
    pub fn new(pipeline_name: &str) -> Self {
        let registry = Registry::new();
        let pl = pipeline_name; // short alias for const_label calls

        // ─── Throughput ───
        let records_consumed = IntCounterVec::new(
            Opts::new("flexstream_records_consumed_total", "Total Kafka records consumed")
                .const_label("pipeline", pl),
            &["partition", "source_index"],
        ).unwrap();
        let records_produced = IntCounterVec::new(
            Opts::new("flexstream_records_produced_total", "Total output records produced (post-unnest)")
                .const_label("pipeline", pl),
            &["partition", "table"],
        ).unwrap();
        let bytes_consumed = IntCounterVec::new(
            Opts::new("flexstream_bytes_consumed_total", "Total payload bytes consumed from Kafka")
                .const_label("pipeline", pl),
            &["partition"],
        ).unwrap();
        let bytes_written = IntCounterVec::new(
            Opts::new("flexstream_bytes_written_total", "Total bytes written to GCS")
                .const_label("pipeline", pl),
            &["table"],
        ).unwrap();
        let shards_written = IntCounterVec::new(
            Opts::new("flexstream_shards_written_total", "Total GCS shard files written")
                .const_label("pipeline", pl),
            &["table"],
        ).unwrap();
        let bq_rows_written = IntCounterVec::new(
            Opts::new("flexstream_bq_rows_written_total", "Total rows successfully written to BigQuery via Storage Write API")
                .const_label("pipeline", pl),
            &["table"],
        ).unwrap();
        let loopback_published = IntCounterVec::new(
            Opts::new("flexstream_loopback_published_total", "Total Kafka loopback records published")
                .const_label("pipeline", pl),
            &["table"],
        ).unwrap();
        let batches_processed = IntCounterVec::new(
            Opts::new("flexstream_batches_processed_total", "Total Kafka batches processed")
                .const_label("pipeline", pl),
            &["partition"],
        ).unwrap();

        // ─── Latency Histograms ───
        let batch_latency_ms = HistogramVec::new(
            HistogramOpts::new("flexstream_batch_latency_ms", "End-to-end batch processing latency (ms)")
                .const_label("pipeline", pl)
                .buckets(LATENCY_BUCKETS_MS.to_vec()),
            &["partition"],
        ).unwrap();
        let gcs_write_latency_ms = Histogram::with_opts(
            HistogramOpts::new("flexstream_gcs_write_latency_ms", "GCS shard write latency (ms)")
                .const_label("pipeline", pl)
                .buckets(IO_LATENCY_BUCKETS_MS.to_vec()),
        ).unwrap();
        let avro_decode_latency_ms = Histogram::with_opts(
            HistogramOpts::new("flexstream_avro_decode_latency_ms", "Avro decode latency per batch (ms)")
                .const_label("pipeline", pl)
                .buckets(LATENCY_BUCKETS_MS.to_vec()),
        ).unwrap();
        let transform_latency_ms = Histogram::with_opts(
            HistogramOpts::new("flexstream_transform_latency_ms", "JSON unnest + MAP extract latency (ms)")
                .const_label("pipeline", pl)
                .buckets(LATENCY_BUCKETS_MS.to_vec()),
        ).unwrap();
        let lag_latency_ms = Histogram::with_opts(
            HistogramOpts::new("flexstream_lag_latency_ms", "LAG delta computation latency (ms)")
                .const_label("pipeline", pl)
                .buckets(LATENCY_BUCKETS_MS.to_vec()),
        ).unwrap();
        let encode_latency_ms = Histogram::with_opts(
            HistogramOpts::new("flexstream_encode_latency_ms", "Flex binary encoding latency per shard (ms)")
                .const_label("pipeline", pl)
                .buckets(IO_LATENCY_BUCKETS_MS.to_vec()),
        ).unwrap();

        // ─── State ───
        let lag_state_keys = IntGauge::with_opts(
            Opts::new("flexstream_lag_state_keys", "Unique entity keys in shared LAG state")
                .const_label("pipeline", pl),
        ).unwrap();
        let lag_state_bytes = IntGauge::with_opts(
            Opts::new("flexstream_lag_state_bytes", "Estimated LAG state memory (bytes)")
                .const_label("pipeline", pl),
        ).unwrap();
        let lag_evicted = IntCounter::with_opts(
            Opts::new("flexstream_lag_evicted_total", "LAG entries evicted after shard flush")
                .const_label("pipeline", pl),
        ).unwrap();
        let shared_state_size = IntGaugeVec::new(
            Opts::new(
                "flexstream_shared_state_size",
                "Live entries in shared state maps (slot / direct) after last eviction",
            ).const_label("pipeline", pl),
            &["kind"],
        ).unwrap();
        let shared_state_evicted = IntCounterVec::new(
            Opts::new(
                "flexstream_shared_state_evicted_total",
                "Entries evicted from shared state maps by TTL after shard flush",
            ).const_label("pipeline", pl),
            &["kind"],
        ).unwrap();
        let partition_count = IntGauge::with_opts(
            Opts::new("flexstream_partition_count", "Kafka partitions assigned to this instance")
                .const_label("pipeline", pl),
        ).unwrap();
        let consumer_lag = IntGaugeVec::new(
            Opts::new("flexstream_consumer_lag", "Consumer lag per partition (records behind)")
                .const_label("pipeline", pl),
            &["partition"],
        ).unwrap();

        let source_gauge = |name: &str, help: &str| IntGaugeVec::new(
            Opts::new(name, help).const_label("pipeline", pl),
            &["source", "topic"],
        ).unwrap();
        let source_seconds_since_message = source_gauge(
            "flexstream_source_seconds_since_message", "Seconds since the source last received a message");
        let source_assigned_partitions = source_gauge(
            "flexstream_source_assigned_partitions", "Kafka partitions assigned to the source");
        let source_unread_messages = source_gauge(
            "flexstream_source_unread_messages", "Unread messages on the broker from the last idle check (-1 = unknown)");
        let source_stuck = source_gauge(
            "flexstream_source_stuck", "1 when the source is stuck and liveness fails");

        // ─── Health ───
        let event_time_skew_seconds = IntGaugeVec::new(
            Opts::new("flexstream_event_time_skew_seconds", "Wall clock minus partition watermark (seconds)")
                .const_label("pipeline", pl),
            &["partition"],
        ).unwrap();
        let errors_total = IntCounterVec::new(
            Opts::new("flexstream_errors_total", "Total errors by category")
                .const_label("pipeline", pl),
            &["category"],
        ).unwrap();
        let warnings_total = IntCounterVec::new(
            Opts::new("flexstream_warnings_total", "Total warnings by category")
                .const_label("pipeline", pl),
            &["category"],
        ).unwrap();
        let avro_fallback_decodes = IntCounterVec::new(
            Opts::new("flexstream_avro_fallback_decodes_total",
                      "Messages decoded with the startup schema instead of their own wire schema id")
                .const_label("pipeline", pl),
            &["source"],
        ).unwrap();
        let shard_index = IntGaugeVec::new(
            Opts::new("flexstream_shard_index", "Current shard index per partition")
                .const_label("pipeline", pl),
            &["partition"],
        ).unwrap();
        let pipeline_info = IntGaugeVec::new(
            Opts::new("flexstream_pipeline_info", "Pipeline metadata (always 1)")
                .const_label("pipeline", pl),
            &["format", "mode"],
        ).unwrap();

        // ─── Checkpoint Metrics ───
        let checkpoint_bytes = HistogramVec::new(
            HistogramOpts::new("flexstream_checkpoint_bytes", "Bytes written per checkpoint")
                .const_label("pipeline", pl)
                .buckets(CHECKPOINT_BYTES_BUCKETS.to_vec()),
            &["tier"],
        ).unwrap();
        let checkpoint_latency_ms = HistogramVec::new(
            HistogramOpts::new("flexstream_checkpoint_latency_ms", "Total checkpoint write time (ms)")
                .const_label("pipeline", pl)
                .buckets(CHECKPOINT_LATENCY_BUCKETS_MS.to_vec()),
            &["tier"],
        ).unwrap();
        let checkpoint_gcs_latency_ms = HistogramVec::new(
            HistogramOpts::new("flexstream_checkpoint_gcs_latency_ms", "Per-file GCS write latency (ms)")
                .const_label("pipeline", pl)
                .buckets(IO_LATENCY_BUCKETS_MS.to_vec()),
            &["tier", "file_type"],
        ).unwrap();
        let checkpoint_lag_keys = IntGauge::with_opts(
            Opts::new("flexstream_checkpoint_lag_keys", "LAG entity keys in most recent checkpoint")
                .const_label("pipeline", pl),
        ).unwrap();
        let checkpoint_window_groups = IntGauge::with_opts(
            Opts::new("flexstream_checkpoint_window_groups", "Window groups serialized in most recent checkpoint")
                .const_label("pipeline", pl),
        ).unwrap();
        let checkpoint_total = IntCounterVec::new(
            Opts::new("flexstream_checkpoint_total", "Total checkpoints attempted")
                .const_label("pipeline", pl),
            &["tier", "result"],
        ).unwrap();
        let checkpoint_recovery_total = IntCounterVec::new(
            Opts::new("flexstream_checkpoint_recovery_total", "Startup recovery attempts")
                .const_label("pipeline", pl),
            &["result"],
        ).unwrap();
        let shutdown_info = IntGaugeVec::new(
            Opts::new("flexstream_shutdown_info", "Shutdown event info (always 1)")
                .const_label("pipeline", pl),
            &["cause", "trigger"],
        ).unwrap();

        // ─── Composable Stage Metrics ───
        let stage_duration_seconds = HistogramVec::new(
            HistogramOpts::new("flexstream_stage_duration_seconds", "Per-stage processing duration (seconds)")
                .const_label("pipeline", pl)
                .buckets(STAGE_DURATION_BUCKETS_S.to_vec()),
            &["stage_type", "stage_index"],
        ).unwrap();
        let stage_errors_total = IntCounterVec::new(
            Opts::new("flexstream_stage_errors_total", "Per-stage processing errors")
                .const_label("pipeline", pl),
            &["stage_type", "error_policy"],
        ).unwrap();
        let stage_rows_in = IntCounterVec::new(
            Opts::new("flexstream_stage_rows_in_total", "Input rows per stage")
                .const_label("pipeline", pl),
            &["stage_type", "stage_index"],
        ).unwrap();
        let stage_rows_out = IntCounterVec::new(
            Opts::new("flexstream_stage_rows_out_total", "Output rows per stage")
                .const_label("pipeline", pl),
            &["stage_type", "stage_index"],
        ).unwrap();

        // Register all metrics
        let registrations: Vec<Box<dyn prometheus::core::Collector>> = vec![
            Box::new(records_consumed.clone()),
            Box::new(records_produced.clone()),
            Box::new(bytes_consumed.clone()),
            Box::new(bytes_written.clone()),
            Box::new(shards_written.clone()),
            Box::new(bq_rows_written.clone()),
            Box::new(loopback_published.clone()),
            Box::new(batches_processed.clone()),
            Box::new(batch_latency_ms.clone()),
            Box::new(gcs_write_latency_ms.clone()),
            Box::new(avro_decode_latency_ms.clone()),
            Box::new(transform_latency_ms.clone()),
            Box::new(lag_latency_ms.clone()),
            Box::new(encode_latency_ms.clone()),
            Box::new(lag_state_keys.clone()),
            Box::new(lag_state_bytes.clone()),
            Box::new(lag_evicted.clone()),
            Box::new(shared_state_size.clone()),
            Box::new(shared_state_evicted.clone()),
            Box::new(partition_count.clone()),
            Box::new(consumer_lag.clone()),
            Box::new(event_time_skew_seconds.clone()),
            Box::new(errors_total.clone()),
            Box::new(warnings_total.clone()),
            Box::new(avro_fallback_decodes.clone()),
            Box::new(shard_index.clone()),
            Box::new(pipeline_info.clone()),
            Box::new(checkpoint_bytes.clone()),
            Box::new(checkpoint_latency_ms.clone()),
            Box::new(checkpoint_gcs_latency_ms.clone()),
            Box::new(checkpoint_lag_keys.clone()),
            Box::new(checkpoint_window_groups.clone()),
            Box::new(checkpoint_total.clone()),
            Box::new(checkpoint_recovery_total.clone()),
            Box::new(shutdown_info.clone()),
            Box::new(stage_duration_seconds.clone()),
            Box::new(stage_errors_total.clone()),
            Box::new(stage_rows_in.clone()),
            Box::new(stage_rows_out.clone()),
            Box::new(source_seconds_since_message.clone()),
            Box::new(source_assigned_partitions.clone()),
            Box::new(source_unread_messages.clone()),
            Box::new(source_stuck.clone()),
        ];
        for collector in registrations {
            registry.register(collector).unwrap();
        }

        // Note: To expose process_resident_memory_bytes, process_cpu_seconds_total, etc.,
        // enable the "process" feature in Cargo.toml: prometheus = { version = "0.13", features = ["process"] }

        Self {
            registry,
            records_consumed,
            records_produced,
            bytes_consumed,
            bytes_written,
            shards_written,
            bq_rows_written,
            loopback_published,
            batches_processed,
            batch_latency_ms,
            gcs_write_latency_ms,
            avro_decode_latency_ms,
            transform_latency_ms,
            lag_latency_ms,
            encode_latency_ms,
            lag_state_keys,
            lag_state_bytes,
            lag_evicted,
            shared_state_size,
            shared_state_evicted,
            partition_count,
            consumer_lag,
            event_time_skew_seconds,
            errors_total,
            warnings_total,
            avro_fallback_decodes,
            shard_index,
            pipeline_info,
            checkpoint_bytes,
            checkpoint_latency_ms,
            checkpoint_gcs_latency_ms,
            checkpoint_lag_keys,
            checkpoint_window_groups,
            checkpoint_total,
            checkpoint_recovery_total,
            shutdown_info,
            stage_duration_seconds,
            stage_errors_total,
            stage_rows_in,
            stage_rows_out,
            startup_at: AtomicU64::new(0),
            source_health: Default::default(),
            source_seconds_since_message,
            source_assigned_partitions,
            source_unread_messages,
            source_stuck,
        }
    }

    /// Set pipeline info label (called once at startup).
    /// Note: `pipeline` is already a const label, so only format and mode are variable.
    pub fn set_pipeline_info(&self, format: &str, mode: &str) {
        self.pipeline_info
            .with_label_values(&[format, mode])
            .set(1);
    }

    /// Evaluate every registered source, refresh the per-source gauges, and
    /// return `(source, topic, reason, terminal)` for each stuck source.
    /// `terminal` = the consumer exited or hit a fatal error: never a false
    /// positive, so `/healthz` fails on it without waiting for the warm-up.
    pub fn stuck_sources(&self, threshold_secs: i64) -> Vec<(String, String, String, bool)> {
        use crate::source::source_health::{now_secs, stuck_reason, SourceState};
        let now = now_secs();
        let mut stuck = Vec::new();
        for h in self.source_health.all() {
            let snap = h.snapshot(now);
            let labels = [h.source_label.as_str(), h.topic.as_str()];
            self.source_seconds_since_message.with_label_values(&labels).set(snap.idle_secs);
            self.source_assigned_partitions.with_label_values(&labels).set(snap.assigned_partitions);
            self.source_unread_messages.with_label_values(&labels).set(snap.unread_messages);
            let reason = stuck_reason(&snap, threshold_secs);
            self.source_stuck.with_label_values(&labels).set(reason.is_some() as i64);
            if let Some(r) = reason {
                let terminal = matches!(snap.state, SourceState::Exited(_) | SourceState::Fatal(_));
                stuck.push((h.source_label.clone(), h.topic.clone(), r, terminal));
            }
        }
        stuck
    }
}

/// Start the health/metrics HTTP server on the given port.
///
/// Endpoints:
/// - `GET /healthz` — Kubernetes liveness probe; returns 503 when any Kafka source is
///                    stuck (see `source::source_health`) for longer than
///                    `STUCK_THRESHOLD_SECS` (default 180s), after a 300s warm-up;
///                    a consumer that exited or hit a fatal error fails it at once.
///                    `STUCK_THRESHOLD_SECS=0` turns this off (always 200).
/// - `GET /readyz`  — Kubernetes readiness probe (always 200)
/// - `GET /metrics` — Prometheus text exposition format
pub async fn start_health_server(port: u16, metrics: Arc<FlexStreamMetrics>) {
    let healthz_metrics = metrics.clone();
    let stuck_threshold_secs = crate::source::source_health::stuck_threshold_secs();
    let liveness_enabled = crate::source::source_health::liveness_enabled();
    if !liveness_enabled {
        tracing::warn!("STUCK_THRESHOLD_SECS=0 — a stuck Kafka source will NOT fail /healthz \
            (no automatic restart); flexstream_source_* gauges still report");
    }
    let _ = metrics.startup_at.compare_exchange(
        0,
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
        Ordering::Relaxed,
        Ordering::Relaxed,
    );

    let app = Router::new()
        .route(
            "/healthz",
            get(move || {
                let m = healthz_metrics.clone();
                async move {
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs();
                    let startup = m.startup_at.load(Ordering::Relaxed);
                    let stuck = m.stuck_sources(stuck_threshold_secs);
                    // Only fail liveness after warm-up, so slow starts (partition
                    // assignment, checkpoint restore) never trigger a restart —
                    // except for a consumer that exited or hit a fatal error,
                    // which can't recover by waiting.
                    let warmed_up = now.saturating_sub(startup) > 300;
                    if !stuck.is_empty() && !liveness_enabled {
                        for (source, topic, reason, _) in &stuck {
                            tracing::warn!(source = %source, topic = %topic, reason = %reason,
                                "Kafka source stuck (liveness off, STUCK_THRESHOLD_SECS=0)");
                        }
                        (StatusCode::OK, "ok")
                    } else if !stuck.is_empty() && (warmed_up || stuck.iter().any(|s| s.3)) {
                        for (source, topic, reason, _) in &stuck {
                            tracing::error!(source = %source, topic = %topic, reason = %reason,
                                "Liveness FAILED — Kafka source stuck");
                        }
                        (StatusCode::SERVICE_UNAVAILABLE, "stuck")
                    } else {
                        (StatusCode::OK, "ok")
                    }
                }
            }),
        )
        .route("/readyz", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(move || {
                let metrics = metrics.clone();
                async move {
                    // Refresh the per-source gauges before exposing them.
                    let _ = metrics.stuck_sources(crate::source::source_health::stuck_threshold_secs());
                    let encoder = TextEncoder::new();
                    let metric_families = metrics.registry.gather();
                    let mut buffer = Vec::new();
                    encoder.encode(&metric_families, &mut buffer).unwrap();
                    String::from_utf8(buffer).unwrap()
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port))
        .await
        .expect("Failed to bind health server");

    info!(port = port, "Health/metrics server started on /healthz, /readyz, /metrics");

    axum::serve(listener, app)
        .await
        .expect("Health server failed");
}
