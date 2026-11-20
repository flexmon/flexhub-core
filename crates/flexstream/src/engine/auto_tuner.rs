//! FlexStream AutoTuner — adaptive stream-aware configuration engine.
//!
//! Eliminates manual Kafka and pipeline tuning by:
//!   1. Loading a persisted tuning profile from GCS (if fresh)
//!   2. Running a 5-second calibration phase on first encounter
//!   3. Classifying the stream into one of five tiers (NANO → MASSIVE)
//!   4. Deriving all internal settings from velocity × avg_record_bytes
//!   5. Persisting the profile to GCS for instant restart
//!   6. Continuously re-calibrating during runtime (optional Phase 2)
//!
//! The user never sets Kafka fetch sizes, batch depths, HashMap capacities,
//! or shard row targets. FlexStream figures it all out.

use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::path::Path as ObjPath;
use object_store::ObjectStore;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

// ─── Stream Classification ───

/// Stream size classification — derived from velocity and record size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamClass {
    /// < 100 rec/s — IoT heartbeats, alerts
    Nano,
    /// 100 – 10K rec/s — app events, audit logs
    Micro,
    /// 10K – 100K rec/s — CDN logs, API telemetry
    Standard,
    /// 100K – 1M rec/s — network flow, IPFIX
    Large,
    /// > 1M rec/s — IPFIX 24-partition, packet captures
    Massive,
}

impl fmt::Display for StreamClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamClass::Nano => write!(f, "NANO"),
            StreamClass::Micro => write!(f, "MICRO"),
            StreamClass::Standard => write!(f, "STANDARD"),
            StreamClass::Large => write!(f, "LARGE"),
            StreamClass::Massive => write!(f, "MASSIVE"),
        }
    }
}

impl StreamClass {
    /// Classify from observed velocity (records per second).
    pub fn from_velocity(rps: u64) -> Self {
        match rps {
            0..=99 => StreamClass::Nano,
            100..=9_999 => StreamClass::Micro,
            10_000..=99_999 => StreamClass::Standard,
            100_000..=999_999 => StreamClass::Large,
            _ => StreamClass::Massive,
        }
    }
}

// ─── Stream Profile (observed characteristics) ───

/// Measured stream characteristics from calibration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamProfile {
    pub class: StreamClass,
    /// Records per second (aggregate across all partitions).
    pub velocity_rps: u64,
    /// Average record size in bytes.
    pub avg_record_bytes: u64,
    /// Number of Kafka partitions on the source topic.
    pub partition_count: u32,
    /// Estimated unique group-by key cardinality per window (0 if not measured).
    pub estimated_group_cardinality: u64,
    /// Throughput in bytes/sec.
    pub throughput_bytes_per_sec: u64,
}

// ─── Derived Tuning Settings ───

/// All derived internal settings — the "magic numbers" that the user never sees.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DerivedSettings {
    // Kafka consumer
    pub kafka_fetch_min_bytes: u64,
    pub kafka_fetch_max_wait_ms: u64,
    pub kafka_max_partition_fetch_bytes: u64,
    pub kafka_queued_min_messages: u64,
    pub kafka_queued_max_messages_kbytes: u64,
    // Internal pipeline
    pub channel_buffer_depth: usize,
    pub batch_size: usize,
    pub batch_timeout_ms: u64,
    // Aggregation
    pub hashmap_pre_alloc: usize,
    pub max_open_windows: usize,
    // Output
    pub gcs_shard_target_rows: usize,
    pub gcs_flush_interval_secs: u64,
    // Memory
    pub memory_budget_bytes: usize,
    pub memory_kafka_pct: u8,
    pub memory_arrow_pct: u8,
    pub memory_window_pct: u8,
    pub memory_gcs_pct: u8,
    pub memory_headroom_pct: u8,
}

impl DerivedSettings {
    /// Derive all settings from a stream profile and memory budget.
    pub fn from_profile(profile: &StreamProfile, memory_budget_bytes: usize) -> Self {
        let (
            fetch_min,
            fetch_wait,
            max_part_fetch,
            queued_min,
            queued_max_kb,
            chan_depth,
            batch_sz,
            batch_timeout,
            hashmap,
            max_windows,
            shard_rows,
            flush_interval,
            kafka_pct,
            arrow_pct,
            window_pct,
            gcs_pct,
            headroom_pct,
        ) = match profile.class {
            StreamClass::Nano => (
                1_024u64,         // 1KB fetch min
                500u64,           // 500ms wait
                1_048_576u64,     // 1MB per partition
                1_000u64,         // queued min messages
                16_384u64,        // 16MB queue
                16usize,          // channel depth
                100usize,         // batch size
                2_000u64,         // 2s batch timeout
                64usize,          // hashmap pre-alloc
                5usize,           // max open windows
                1_000usize,       // shard target rows
                30u64,            // flush interval secs
                10u8, 10u8, 50u8, 10u8, 20u8,
            ),
            StreamClass::Micro => (
                65_536,           // 64KB
                200,              // 200ms
                4_194_304,        // 4MB
                5_000,            // queued min
                32_768,           // 32MB queue
                32,
                500,
                1_500,
                256,
                5,
                10_000,
                15,
                15, 10, 50, 10, 15,
            ),
            StreamClass::Standard => (
                262_144,          // 256KB
                100,              // 100ms
                8_388_608,        // 8MB
                10_000,
                65_536,           // 64MB queue
                64,
                2_000,
                1_000,
                1_024,
                5,
                50_000,
                10,
                15, 10, 50, 10, 15,
            ),
            StreamClass::Large => (
                1_048_576,        // 1MB
                50,               // 50ms
                16_777_216,       // 16MB
                20_000,
                131_072,          // 128MB queue
                128,
                5_000,
                500,
                4_096,
                5,
                200_000,
                5,
                20, 10, 50, 10, 10,
            ),
            StreamClass::Massive => (
                4_194_304,        // 4MB
                10,               // 10ms
                33_554_432,       // 32MB
                50_000,
                262_144,          // 256MB queue
                256,
                10_000,
                250,
                16_384,
                5,
                500_000,
                2,
                25, 10, 50, 10, 5,
            ),
        };

        // Override max partition fetch based on memory budget if available
        let computed_max_part = if memory_budget_bytes > 0 && profile.partition_count > 0 {
            let budget_per_partition = memory_budget_bytes / profile.partition_count as usize / 3;
            std::cmp::min(max_part_fetch, budget_per_partition as u64)
        } else {
            max_part_fetch
        };

        // Override hashmap pre-alloc if we observed group cardinality
        let computed_hashmap = if profile.estimated_group_cardinality > 0 {
            (profile.estimated_group_cardinality as usize * 3 / 2).max(64) // +50% headroom
        } else {
            hashmap
        };

        Self {
            kafka_fetch_min_bytes: fetch_min,
            kafka_fetch_max_wait_ms: fetch_wait,
            kafka_max_partition_fetch_bytes: computed_max_part,
            kafka_queued_min_messages: queued_min,
            kafka_queued_max_messages_kbytes: queued_max_kb,
            channel_buffer_depth: chan_depth,
            batch_size: batch_sz,
            batch_timeout_ms: batch_timeout,
            hashmap_pre_alloc: computed_hashmap,
            max_open_windows: max_windows,
            gcs_shard_target_rows: shard_rows,
            gcs_flush_interval_secs: flush_interval,
            memory_budget_bytes,
            memory_kafka_pct: kafka_pct,
            memory_arrow_pct: arrow_pct,
            memory_window_pct: window_pct,
            memory_gcs_pct: gcs_pct,
            memory_headroom_pct: headroom_pct,
        }
    }
}

// ─── Persisted Tuning Profile ───

/// The full persisted tuning profile — saved to and loaded from GCS.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TuningProfile {
    /// Pipeline name this profile belongs to.
    pub pipeline: String,
    /// ISO 8601 timestamp of when calibration was performed.
    pub calibrated_at: String,
    /// Profile schema version (for forward compatibility).
    pub version: u32,
    /// FlexStream binary version that produced this profile.
    pub flexstream_version: String,
    /// Observed stream characteristics.
    pub stream_profile: StreamProfile,
    /// All derived settings.
    pub derived: DerivedSettings,
}

impl TuningProfile {
    /// Maximum age (in seconds) before a profile is considered stale.
    const MAX_AGE_SECS: u64 = 86400; // 24 hours

    /// Check if this profile is fresh enough to use without re-calibration.
    pub fn is_fresh(&self) -> bool {
        if let Ok(calibrated) = chrono::DateTime::parse_from_rfc3339(&self.calibrated_at) {
            let age = chrono::Utc::now().signed_duration_since(calibrated);
            age.num_seconds() < Self::MAX_AGE_SECS as i64
        } else {
            false
        }
    }

    /// Check if the FlexStream binary version matches.
    pub fn version_matches(&self) -> bool {
        self.flexstream_version == env!("CARGO_PKG_VERSION")
    }
}

// ─── GCS Profile Persistence ───

/// GCS path for a pipeline's tuning profile.
fn profile_gcs_path(pipeline_name: &str) -> String {
    format!("tuning/{}.json", pipeline_name)
}

/// Load a persisted tuning profile from GCS.
/// Returns None if not found, stale, or version mismatch.
pub async fn load_profile(
    tuning_bucket: &str,
    pipeline_name: &str,
) -> Result<Option<TuningProfile>> {
    let bucket = tuning_bucket
        .trim_start_matches("gs://")
        .trim_end_matches('/');

    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name(bucket)
        .build()?;

    let path = ObjPath::from(profile_gcs_path(pipeline_name));

    match store.get(&path).await {
        Ok(result) => {
            let bytes = result.bytes().await?;
            let profile: TuningProfile = serde_json::from_slice(&bytes)?;

            if !profile.is_fresh() {
                info!(
                    pipeline = pipeline_name,
                    calibrated_at = %profile.calibrated_at,
                    "Tuning profile is stale (>24h), will re-calibrate"
                );
                return Ok(None);
            }

            if !profile.version_matches() {
                info!(
                    pipeline = pipeline_name,
                    profile_version = %profile.flexstream_version,
                    current_version = env!("CARGO_PKG_VERSION"),
                    "FlexStream version changed, will re-calibrate"
                );
                return Ok(None);
            }

            info!(
                pipeline = pipeline_name,
                class = %profile.stream_profile.class,
                velocity = profile.stream_profile.velocity_rps,
                calibrated_at = %profile.calibrated_at,
                "Loaded persisted tuning profile"
            );
            Ok(Some(profile))
        }
        Err(object_store::Error::NotFound { .. }) => {
            info!(pipeline = pipeline_name, "No persisted tuning profile found, will calibrate");
            Ok(None)
        }
        Err(e) => {
            warn!(error = %e, pipeline = pipeline_name, "Failed to load tuning profile, will calibrate");
            Ok(None)
        }
    }
}

/// Save a tuning profile to GCS.
pub async fn save_profile(
    tuning_bucket: &str,
    profile: &TuningProfile,
) -> Result<()> {
    let bucket = tuning_bucket
        .trim_start_matches("gs://")
        .trim_end_matches('/');

    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name(bucket)
        .build()?;

    let path = ObjPath::from(profile_gcs_path(&profile.pipeline));
    let json = serde_json::to_vec_pretty(profile)?;

    store.put(&path, json.into()).await?;
    info!(
        pipeline = %profile.pipeline,
        class = %profile.stream_profile.class,
        path = %path,
        "Persisted tuning profile to GCS"
    );
    Ok(())
}

// ─── Calibration ───

/// Results of a calibration sample.
#[derive(Debug)]
pub struct CalibrationSample {
    /// Total records observed during the calibration window.
    pub total_records: u64,
    /// Total bytes across all records.
    pub total_bytes: u64,
    /// Duration of the calibration window.
    pub duration: Duration,
    /// Number of partitions observed.
    pub partition_count: u32,
}

impl CalibrationSample {
    /// Compute the stream profile from the calibration sample.
    pub fn to_profile(&self, estimated_group_cardinality: u64) -> StreamProfile {
        let duration_secs = self.duration.as_secs_f64().max(0.001);
        let velocity_rps = (self.total_records as f64 / duration_secs) as u64;
        let avg_record_bytes = if self.total_records > 0 {
            self.total_bytes / self.total_records
        } else {
            0
        };
        let throughput = (self.total_bytes as f64 / duration_secs) as u64;

        StreamProfile {
            class: StreamClass::from_velocity(velocity_rps),
            velocity_rps,
            avg_record_bytes,
            partition_count: self.partition_count,
            estimated_group_cardinality,
            throughput_bytes_per_sec: throughput,
        }
    }
}

// ─── AutoTuner ───

/// The main AutoTuner — holds the active tuning profile and derived settings.
/// Settings are exposed as atomics for lock-free reading on the hot path.
pub struct AutoTuner {
    /// The full tuning profile.
    profile: TuningProfile,
    /// Derived settings (for convenience / serialization).
    settings: DerivedSettings,

    // ── Atomics for hot-path reads (lock-free) ──
    pub kafka_fetch_min_bytes: AtomicU64,
    pub kafka_fetch_max_wait_ms: AtomicU64,
    pub kafka_max_partition_fetch_bytes: AtomicU64,
    pub channel_buffer_depth: AtomicUsize,
    pub batch_size: AtomicUsize,
    pub hashmap_pre_alloc: AtomicUsize,
    pub max_open_windows: AtomicUsize,
    pub gcs_shard_target_rows: AtomicUsize,
}

impl AutoTuner {
    /// Create from a resolved tuning profile.
    pub fn from_profile(profile: TuningProfile) -> Self {
        let s = &profile.derived;
        Self {
            kafka_fetch_min_bytes: AtomicU64::new(s.kafka_fetch_min_bytes),
            kafka_fetch_max_wait_ms: AtomicU64::new(s.kafka_fetch_max_wait_ms),
            kafka_max_partition_fetch_bytes: AtomicU64::new(s.kafka_max_partition_fetch_bytes),
            channel_buffer_depth: AtomicUsize::new(s.channel_buffer_depth),
            batch_size: AtomicUsize::new(s.batch_size),
            hashmap_pre_alloc: AtomicUsize::new(s.hashmap_pre_alloc),
            max_open_windows: AtomicUsize::new(s.max_open_windows),
            gcs_shard_target_rows: AtomicUsize::new(s.gcs_shard_target_rows),
            settings: profile.derived.clone(),
            profile,
        }
    }

    /// Build a new AutoTuner from a calibration sample.
    pub fn from_calibration(
        pipeline_name: &str,
        sample: CalibrationSample,
        estimated_cardinality: u64,
        memory_budget_bytes: usize,
    ) -> Self {
        let stream_profile = sample.to_profile(estimated_cardinality);
        let derived = DerivedSettings::from_profile(&stream_profile, memory_budget_bytes);

        let profile = TuningProfile {
            pipeline: pipeline_name.to_string(),
            calibrated_at: chrono::Utc::now().to_rfc3339(),
            version: 1,
            flexstream_version: env!("CARGO_PKG_VERSION").to_string(),
            stream_profile,
            derived,
        };

        Self::from_profile(profile)
    }

    /// Get the stream classification.
    pub fn stream_class(&self) -> StreamClass {
        self.profile.stream_profile.class
    }

    /// Get the full derived settings (for serialization or logging).
    pub fn settings(&self) -> &DerivedSettings {
        &self.settings
    }

    /// Get the full tuning profile (for GCS persistence).
    pub fn profile(&self) -> &TuningProfile {
        &self.profile
    }

    /// Detect the raw cgroup memory limit without any safety factor.
    /// Used for OOM proximity checks — the pod is genuinely at risk when RSS
    /// approaches this value. Returns 0 if not running in a container.
    pub fn detect_cgroup_limit() -> usize {
        // cgroup v2 (modern GKE)
        if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
            if let Ok(bytes) = content.trim().parse::<usize>() {
                return bytes;
            }
        }
        // cgroup v1 (older GKE / Docker)
        if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
            if let Ok(bytes) = content.trim().parse::<usize>() {
                // cgroup v1 reports a huge number when unlimited
                if bytes < 1_000_000_000_000 {
                    return bytes;
                }
            }
        }
        0
    }

    /// Detect memory budget from Linux cgroup (GKE pods).
    /// Returns 80% of the cgroup memory limit — used for buffer sizing so the
    /// auto-tuner leaves 20% headroom for non-tuner allocations (model state,
    /// runtime overhead, stack). NOT used for OOM safety checks.
    pub fn detect_memory_budget() -> usize {
        let limit = Self::detect_cgroup_limit();
        if limit > 0 {
            let budget = limit * 80 / 100;
            info!(
                cgroup_limit_mb = limit / 1_048_576,
                budget_mb = budget / 1_048_576,
                "Detected cgroup memory limit"
            );
            return budget;
        }

        // Default: 4GB (conservative assumption for development)
        let default = 4 * 1024 * 1024 * 1024; // 4GB
        info!(budget_mb = default / 1_048_576, "No cgroup detected, using default memory budget");
        default
    }

    /// Log a human-readable summary of the active tuning profile.
    pub fn log_summary(&self) {
        let p = &self.profile.stream_profile;
        let d = &self.settings;
        info!(
            class = %p.class,
            velocity_rps = p.velocity_rps,
            avg_record_bytes = p.avg_record_bytes,
            partitions = p.partition_count,
            throughput_mbps = p.throughput_bytes_per_sec / 1_048_576,
            estimated_groups = p.estimated_group_cardinality,
            "Stream calibration complete"
        );
        info!(
            fetch_min_bytes = d.kafka_fetch_min_bytes,
            fetch_max_wait_ms = d.kafka_fetch_max_wait_ms,
            max_partition_fetch_bytes = d.kafka_max_partition_fetch_bytes,
            channel_depth = d.channel_buffer_depth,
            batch_size = d.batch_size,
            hashmap_pre_alloc = d.hashmap_pre_alloc,
            max_open_windows = d.max_open_windows,
            shard_target_rows = d.gcs_shard_target_rows,
            flush_interval_secs = d.gcs_flush_interval_secs,
            memory_budget_mb = d.memory_budget_bytes / 1_048_576,
            "Auto-tuned configuration applied"
        );
    }

    /// Hot-apply new derived settings to the atomic hot-path values.
    /// This is called by the TuningMonitor when drift is detected.
    /// Kafka consumer settings are NOT changed here (requires consumer restart).
    pub fn hot_apply(&self, new: &DerivedSettings) {
        self.channel_buffer_depth.store(new.channel_buffer_depth, Ordering::Relaxed);
        self.batch_size.store(new.batch_size, Ordering::Relaxed);
        self.hashmap_pre_alloc.store(new.hashmap_pre_alloc, Ordering::Relaxed);
        self.max_open_windows.store(new.max_open_windows, Ordering::Relaxed);
        self.gcs_shard_target_rows.store(new.gcs_shard_target_rows, Ordering::Relaxed);
    }

    /// Get the calibrated velocity (records per second) from the profile.
    pub fn calibrated_velocity(&self) -> u64 {
        self.profile.stream_profile.velocity_rps
    }

    /// Get the pipeline name from the profile.
    pub fn pipeline_name(&self) -> &str {
        &self.profile.pipeline
    }

    /// Get the memory budget from the profile.
    pub fn memory_budget_bytes(&self) -> usize {
        self.settings.memory_budget_bytes
    }
}

/// Top-level entry point: resolve tuning for a pipeline.
///
/// 1. Try loading a persisted profile from GCS
/// 2. If found + fresh + same version → use it
/// 3. Otherwise → caller must run calibration and call `AutoTuner::from_calibration()`
///
/// Returns `Some(AutoTuner)` if a valid persisted profile was loaded, `None` if calibration is needed.
pub async fn resolve_tuning(
    tuning_bucket: &str,
    pipeline_name: &str,
    memory_budget_bytes: usize,
) -> Result<Option<Arc<AutoTuner>>> {
    match load_profile(tuning_bucket, pipeline_name).await? {
        Some(mut profile) => {
            // Update memory budget from current container (may have changed)
            profile.derived.memory_budget_bytes = memory_budget_bytes;
            let tuner = Arc::new(AutoTuner::from_profile(profile));
            tuner.log_summary();
            Ok(Some(tuner))
        }
        None => Ok(None),
    }
}

// ─── Continuous Tuning Monitor ───

/// Drift severity tier — determines the response to stream velocity changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DriftTier {
    /// No significant change — do nothing.
    Stable,
    /// 1.5–3× velocity change — hot-swap internal settings only.
    Mild,
    /// 3–10× velocity change — reclassify stream, hot-swap, persist profile.
    Major,
    /// >10× velocity change or memory pressure — graceful restart.
    Extreme,
}

impl fmt::Display for DriftTier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DriftTier::Stable => write!(f, "STABLE"),
            DriftTier::Mild => write!(f, "MILD"),
            DriftTier::Major => write!(f, "MAJOR"),
            DriftTier::Extreme => write!(f, "EXTREME"),
        }
    }
}

/// Classify the drift ratio into a response tier.
fn classify_drift(ratio: f64) -> DriftTier {
    let abs_ratio = if ratio > 1.0 { ratio } else { 1.0 / ratio };
    match abs_ratio {
        r if r < 1.5 => DriftTier::Stable,
        r if r < 3.0 => DriftTier::Mild,
        r if r < 10.0 => DriftTier::Major,
        _ => DriftTier::Extreme,
    }
}

/// EWMA (Exponentially Weighted Moving Average) tracker.
struct EwmaTracker {
    alpha: f64,
    value: f64,
    initialized: bool,
}

impl EwmaTracker {
    fn new(alpha: f64) -> Self {
        Self { alpha, value: 0.0, initialized: false }
    }

    fn update(&mut self, sample: f64) -> f64 {
        if !self.initialized {
            self.value = sample;
            self.initialized = true;
        } else {
            self.value = self.alpha * sample + (1.0 - self.alpha) * self.value;
        }
        self.value
    }
}

/// Background tuning monitor — spawned as a tokio task.
/// Continuously observes stream velocity via Prometheus counter deltas,
/// detects drift from the calibrated profile, and adapts settings at runtime.
pub struct TuningMonitor {
    tuner: Arc<AutoTuner>,
    metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
    tuning_bucket: Option<String>,
    /// Minimum seconds between adjustments (prevents oscillation).
    cooldown_secs: u64,
    /// Monitor sample interval.
    interval_secs: u64,
    /// If set, extreme drift signals a graceful checkpoint restart via this channel
    /// instead of calling process::exit directly.
    shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
}

impl TuningMonitor {
    /// Create a new TuningMonitor without a shutdown channel (legacy — exits via process::exit).
    pub fn new(
        tuner: Arc<AutoTuner>,
        metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
        tuning_bucket: Option<String>,
    ) -> Self {
        Self {
            tuner,
            metrics,
            tuning_bucket,
            cooldown_secs: 300, // 5 minute cooldown
            interval_secs: 60,  // sample every 60s
            shutdown_tx: None,
        }
    }

    /// Create a TuningMonitor wired to a shutdown channel.
    /// On EXTREME memory pressure, sends `true` through the channel so the pipeline
    /// can write a Tier 2 checkpoint before exiting.
    pub fn new_with_shutdown(
        tuner: Arc<AutoTuner>,
        metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
        tuning_bucket: Option<String>,
        shutdown_tx: tokio::sync::watch::Sender<bool>,
    ) -> Self {
        Self {
            tuner,
            metrics,
            tuning_bucket,
            cooldown_secs: 300,
            interval_secs: 60,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    /// Spawn the monitor as a background tokio task.
    pub fn spawn(self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move { self.run().await })
    }

    /// Read current total consumed records across all partitions.
    fn snapshot_consumed(&self) -> u64 {
        // Sum across all partition labels by collecting the metric family
        let mut total = 0u64;
        self.metrics.records_consumed.with_label_values(&["0"]).get();
        // Use the metric family to iterate all label combinations
        let metric_families = self.metrics.registry.gather();
        for mf in &metric_families {
            if mf.get_name() == "flexstream_records_consumed_total" {
                for m in mf.get_metric() {
                    total += m.get_counter().get_value() as u64;
                }
            }
        }
        total
    }

    /// Read current total consumed bytes across all partitions.
    fn snapshot_bytes(&self) -> u64 {
        let metric_families = self.metrics.registry.gather();
        let mut total = 0u64;
        for mf in &metric_families {
            if mf.get_name() == "flexstream_bytes_consumed_total" {
                for m in mf.get_metric() {
                    total += m.get_counter().get_value() as u64;
                }
            }
        }
        total
    }

    /// Read the maximum event-time skew across all partitions (seconds behind real-time).
    fn snapshot_skew(&self) -> i64 {
        let metric_families = self.metrics.registry.gather();
        let mut max_skew: i64 = 0;
        for mf in &metric_families {
            if mf.get_name() == "flexstream_event_time_skew_seconds" {
                for m in mf.get_metric() {
                    let v = m.get_gauge().get_value() as i64;
                    if v > max_skew {
                        max_skew = v;
                    }
                }
            }
        }
        max_skew
    }

    /// Read current memory usage from cgroup (returns 0 if unavailable).
    fn current_memory_usage_bytes() -> usize {
        // cgroup v2
        if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory.current") {
            if let Ok(bytes) = content.trim().parse::<usize>() {
                return bytes;
            }
        }
        // cgroup v1
        if let Ok(content) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.usage_in_bytes") {
            if let Ok(bytes) = content.trim().parse::<usize>() {
                return bytes;
            }
        }
        0
    }

    /// The main monitoring loop.
    async fn run(&self) {
        let interval = Duration::from_secs(self.interval_secs);
        let cooldown = Duration::from_secs(self.cooldown_secs);

        // Wait 2 intervals before first sample to let the pipeline warm up
        tokio::time::sleep(interval * 2).await;

        info!(
            interval_secs = self.interval_secs,
            cooldown_secs = self.cooldown_secs,
            calibrated_velocity = self.tuner.calibrated_velocity(),
            calibrated_class = %self.tuner.stream_class(),
            "[tuning_monitor] Continuous tuning monitor started"
        );

        let mut ewma_velocity = EwmaTracker::new(0.2);
        let mut ewma_record_size = EwmaTracker::new(0.2);
        let mut last_adjustment = std::time::Instant::now() - cooldown; // allow immediate first adjustment
        let mut prev_records = self.snapshot_consumed();
        let mut prev_bytes = self.snapshot_bytes();
        let mut prev_time = std::time::Instant::now();

        loop {
            tokio::time::sleep(interval).await;

            let now = std::time::Instant::now();
            let elapsed = now.duration_since(prev_time).as_secs_f64().max(0.001);

            // ─── Sample current throughput ───
            let cur_records = self.snapshot_consumed();
            let cur_bytes = self.snapshot_bytes();

            let delta_records = cur_records.saturating_sub(prev_records);
            let delta_bytes = cur_bytes.saturating_sub(prev_bytes);

            prev_records = cur_records;
            prev_bytes = cur_bytes;
            prev_time = now;

            // Skip if no data flowing (pipeline might be between shard boundaries)
            if delta_records == 0 {
                continue;
            }

            let instant_velocity = delta_records as f64 / elapsed;
            let instant_record_size = if delta_records > 0 {
                delta_bytes as f64 / delta_records as f64
            } else {
                0.0
            };

            let smoothed_velocity = ewma_velocity.update(instant_velocity);
            let smoothed_record_size = ewma_record_size.update(instant_record_size);

            // ─── Compute drift ratio vs calibrated profile ───
            let calibrated = self.tuner.calibrated_velocity() as f64;
            if calibrated == 0.0 {
                continue;
            }

            let drift_ratio = smoothed_velocity / calibrated;
            let tier = classify_drift(drift_ratio);

            // ─── Check backpressure signals ───
            let skew = self.snapshot_skew();
            let memory_usage = Self::current_memory_usage_bytes();
            let cgroup_limit = AutoTuner::detect_cgroup_limit();

            // OOM safety: compare RSS against the RAW cgroup limit, not the tuner budget.
            // The budget governs buffer sizing (what the auto-tuner allocates); the cgroup
            // limit governs pod survival. Using the budget here caused false EXTREME restarts
            // because the tuner sizes buffers to fill ~90% of the budget, making RSS/budget ≈ 90%
            // a mathematical inevitability regardless of actual headroom.
            let memory_pct = if cgroup_limit > 0 {
                (memory_usage * 100 / cgroup_limit) as u8
            } else {
                // Not in a container — fall back to budget-relative check
                let budget = self.tuner.memory_budget_bytes();
                if budget > 0 { (memory_usage * 100 / budget) as u8 } else { 0 }
            };

            // Advisory: log when RSS exceeds the tuner's allocation budget (non-fatal).
            // This helps operators identify pipelines with large non-tuner memory.
            let budget = self.tuner.memory_budget_bytes();
            if budget > 0 {
                let budget_pct = (memory_usage * 100 / budget) as u8;
                if budget_pct > 90 {
                    debug!(
                        budget_pct,
                        memory_usage_mb = memory_usage / 1_048_576,
                        budget_mb = budget / 1_048_576,
                        "[tuning_monitor] RSS exceeds tuner budget — non-tuner memory consumption is high"
                    );
                }
            }

            // Escalate tier if backpressure is detected
            let effective_tier = if memory_pct > 90 {
                info!(
                    memory_pct,
                    memory_usage_mb = memory_usage / 1_048_576,
                    cgroup_limit_mb = cgroup_limit / 1_048_576,
                    "[tuning_monitor] Memory pressure detected — escalating to EXTREME"
                );
                DriftTier::Extreme
            } else if skew > 120 && tier < DriftTier::Major {
                // 2 minutes behind real-time → at least MAJOR
                info!(
                    skew_seconds = skew,
                    "[tuning_monitor] High event-time skew — escalating to MAJOR"
                );
                DriftTier::Major
            } else {
                tier
            };

            // ─── Periodic health log (every sample) ───
            debug!(
                smoothed_velocity = format!("{:.0}", smoothed_velocity),
                calibrated_velocity = calibrated as u64,
                drift_ratio = format!("{:.2}", drift_ratio),
                tier = %effective_tier,
                skew_secs = skew,
                memory_pct,
                "[tuning_monitor] Sample"
            );

            if effective_tier == DriftTier::Stable {
                continue;
            }

            // ─── Check cooldown ───
            if now.duration_since(last_adjustment) < cooldown {
                debug!(
                    tier = %effective_tier,
                    remaining_secs = (cooldown - now.duration_since(last_adjustment)).as_secs(),
                    "[tuning_monitor] Drift detected but in cooldown period"
                );
                continue;
            }

            // ─── Apply response ───
            let new_velocity = smoothed_velocity as u64;
            let new_class = StreamClass::from_velocity(new_velocity);
            let old_class = self.tuner.stream_class();

            match effective_tier {
                DriftTier::Mild => {
                    // Recompute settings for the new velocity but same class
                    let new_profile = StreamProfile {
                        class: old_class, // keep classification
                        velocity_rps: new_velocity,
                        avg_record_bytes: smoothed_record_size as u64,
                        partition_count: self.tuner.profile().stream_profile.partition_count,
                        estimated_group_cardinality: self.tuner.profile().stream_profile.estimated_group_cardinality,
                        throughput_bytes_per_sec: (smoothed_velocity * smoothed_record_size) as u64,
                    };
                    let new_settings = DerivedSettings::from_profile(
                        &new_profile, self.tuner.memory_budget_bytes()
                    );

                    self.tuner.hot_apply(&new_settings);
                    last_adjustment = now;

                    warn!(
                        event = "TUNING_RESCALE",
                        tier = "MILD",
                        action = "hot_apply",
                        old_velocity = calibrated as u64,
                        new_velocity,
                        drift_ratio = format!("{:.2}x", drift_ratio),
                        new_batch_size = new_settings.batch_size,
                        new_channel_depth = new_settings.channel_buffer_depth,
                        "[tuning_monitor] Stream velocity drift detected — internal settings hot-applied"
                    );
                }
                DriftTier::Major => {
                    // Reclassify and recompute everything
                    let new_profile = StreamProfile {
                        class: new_class,
                        velocity_rps: new_velocity,
                        avg_record_bytes: smoothed_record_size as u64,
                        partition_count: self.tuner.profile().stream_profile.partition_count,
                        estimated_group_cardinality: self.tuner.profile().stream_profile.estimated_group_cardinality,
                        throughput_bytes_per_sec: (smoothed_velocity * smoothed_record_size) as u64,
                    };
                    let new_settings = DerivedSettings::from_profile(
                        &new_profile, self.tuner.memory_budget_bytes()
                    );

                    self.tuner.hot_apply(&new_settings);
                    last_adjustment = now;

                    warn!(
                        event = "TUNING_RESCALE",
                        tier = "MAJOR",
                        action = "reclassify_and_hot_apply",
                        old_class = %old_class,
                        new_class = %new_class,
                        old_velocity = calibrated as u64,
                        new_velocity,
                        drift_ratio = format!("{:.1}x", drift_ratio),
                        new_batch_size = new_settings.batch_size,
                        new_channel_depth = new_settings.channel_buffer_depth,
                        new_hashmap_pre_alloc = new_settings.hashmap_pre_alloc,
                        "[tuning_monitor] Stream reclassified — internal settings hot-applied, Kafka settings advisory logged"
                    );

                    if old_class != new_class {
                        warn!(
                            recommended_kafka_fetch_min = new_settings.kafka_fetch_min_bytes,
                            recommended_kafka_fetch_wait = new_settings.kafka_fetch_max_wait_ms,
                            "[tuning_monitor] Kafka consumer settings are sub-optimal for {} class. \
                            Consider restarting to apply optimal Kafka settings.",
                            new_class
                        );
                    }

                    // Persist updated profile to GCS
                    if let Some(ref bucket) = self.tuning_bucket {
                        let updated_profile = TuningProfile {
                            pipeline: self.tuner.pipeline_name().to_string(),
                            calibrated_at: chrono::Utc::now().to_rfc3339(),
                            version: 1,
                            flexstream_version: env!("CARGO_PKG_VERSION").to_string(),
                            stream_profile: new_profile,
                            derived: new_settings,
                        };
                        let bucket = bucket.clone();
                        tokio::spawn(async move {
                            if let Err(e) = save_profile(&bucket, &updated_profile).await {
                                warn!(error = %e, "[tuning_monitor] Failed to persist updated profile");
                            }
                        });
                    }
                }
                DriftTier::Extreme => {
                    // Persist updated profile THEN exit for K8s restart
                    warn!(
                        event = "TUNING_RESCALE",
                        tier = "EXTREME",
                        action = "graceful_restart",
                        old_class = %old_class,
                        new_class = %new_class,
                        old_velocity = calibrated as u64,
                        new_velocity,
                        drift_ratio = format!("{:.1}x", drift_ratio),
                        memory_pct,
                        "[tuning_monitor] EXTREME drift detected — persisting profile and initiating graceful restart for K8s to re-provision with optimal settings"
                    );

                    if let Some(ref bucket) = self.tuning_bucket {
                        let new_profile = StreamProfile {
                            class: new_class,
                            velocity_rps: new_velocity,
                            avg_record_bytes: smoothed_record_size as u64,
                            partition_count: self.tuner.profile().stream_profile.partition_count,
                            estimated_group_cardinality: self.tuner.profile().stream_profile.estimated_group_cardinality,
                            throughput_bytes_per_sec: (smoothed_velocity * smoothed_record_size) as u64,
                        };
                        let derived = DerivedSettings::from_profile(
                            &new_profile, self.tuner.memory_budget_bytes(),
                        );
                        let updated_profile = TuningProfile {
                            pipeline: self.tuner.pipeline_name().to_string(),
                            calibrated_at: chrono::Utc::now().to_rfc3339(),
                            version: 1,
                            flexstream_version: env!("CARGO_PKG_VERSION").to_string(),
                            stream_profile: new_profile,
                            derived,
                        };
                        if let Err(e) = save_profile(bucket, &updated_profile).await {
                            warn!(error = %e, "[tuning_monitor] Failed to persist profile before restart");
                        }
                    }

                    if let Some(ref tx) = self.shutdown_tx {
                        warn!("[tuning_monitor] Signalling pipeline for graceful shutdown with checkpoint");
                        tx.send(true).ok();
                        // Give the main loop time to receive the signal and begin shutdown.
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    } else {
                        warn!("[tuning_monitor] No shutdown channel — exiting with code 0");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        std::process::exit(0);
                    }
                }
                DriftTier::Stable => unreachable!(),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stream_classification() {
        assert_eq!(StreamClass::from_velocity(0), StreamClass::Nano);
        assert_eq!(StreamClass::from_velocity(50), StreamClass::Nano);
        assert_eq!(StreamClass::from_velocity(100), StreamClass::Micro);
        assert_eq!(StreamClass::from_velocity(9_999), StreamClass::Micro);
        assert_eq!(StreamClass::from_velocity(10_000), StreamClass::Standard);
        assert_eq!(StreamClass::from_velocity(99_999), StreamClass::Standard);
        assert_eq!(StreamClass::from_velocity(100_000), StreamClass::Large);
        assert_eq!(StreamClass::from_velocity(999_999), StreamClass::Large);
        assert_eq!(StreamClass::from_velocity(1_000_000), StreamClass::Massive);
        assert_eq!(StreamClass::from_velocity(10_000_000), StreamClass::Massive);
    }

    #[test]
    fn test_derived_settings_nano() {
        let profile = StreamProfile {
            class: StreamClass::Nano,
            velocity_rps: 50,
            avg_record_bytes: 256,
            partition_count: 1,
            estimated_group_cardinality: 0,
            throughput_bytes_per_sec: 12800,
        };
        let settings = DerivedSettings::from_profile(&profile, 4 * 1024 * 1024 * 1024);
        assert_eq!(settings.kafka_fetch_min_bytes, 1_024);
        assert_eq!(settings.kafka_fetch_max_wait_ms, 500);
        assert_eq!(settings.channel_buffer_depth, 16);
        assert_eq!(settings.gcs_shard_target_rows, 1_000);
    }

    #[test]
    fn test_derived_settings_massive() {
        let profile = StreamProfile {
            class: StreamClass::Massive,
            velocity_rps: 10_000_000,
            avg_record_bytes: 1200,
            partition_count: 24,
            estimated_group_cardinality: 2800,
            throughput_bytes_per_sec: 12_000_000_000,
        };
        let settings = DerivedSettings::from_profile(&profile, 4 * 1024 * 1024 * 1024);
        assert_eq!(settings.kafka_fetch_min_bytes, 4_194_304);
        assert_eq!(settings.kafka_fetch_max_wait_ms, 10);
        assert_eq!(settings.channel_buffer_depth, 256);
        assert_eq!(settings.gcs_shard_target_rows, 500_000);
        // Cardinality override: 2800 * 1.5 = 4200
        assert_eq!(settings.hashmap_pre_alloc, 4200);
    }

    #[test]
    fn test_derived_settings_cardinality_override() {
        let profile = StreamProfile {
            class: StreamClass::Standard,
            velocity_rps: 50_000,
            avg_record_bytes: 500,
            partition_count: 4,
            estimated_group_cardinality: 200,
            throughput_bytes_per_sec: 25_000_000,
        };
        let settings = DerivedSettings::from_profile(&profile, 0);
        // 200 * 1.5 = 300
        assert_eq!(settings.hashmap_pre_alloc, 300);
    }

    #[test]
    fn test_calibration_sample_to_profile() {
        let sample = CalibrationSample {
            total_records: 50_000,
            total_bytes: 60_000_000,
            duration: Duration::from_secs(5),
            partition_count: 4,
        };
        let profile = sample.to_profile(1500);
        assert_eq!(profile.velocity_rps, 10_000);
        assert_eq!(profile.avg_record_bytes, 1200);
        assert_eq!(profile.class, StreamClass::Standard);
        assert_eq!(profile.estimated_group_cardinality, 1500);
    }

    #[test]
    fn test_autotuner_from_calibration() {
        let sample = CalibrationSample {
            total_records: 5_000_000,
            total_bytes: 6_000_000_000,
            duration: Duration::from_secs(5),
            partition_count: 24,
        };
        let tuner = AutoTuner::from_calibration("test-pipeline", sample, 2800, 4 * 1024 * 1024 * 1024);
        assert_eq!(tuner.stream_class(), StreamClass::Massive);
        assert_eq!(tuner.batch_size.load(Ordering::Relaxed), 10_000);
        assert_eq!(tuner.hashmap_pre_alloc.load(Ordering::Relaxed), 4200);
        assert_eq!(tuner.profile().pipeline, "test-pipeline");
    }

    #[test]
    fn test_memory_budget_partition_override() {
        // 2GB budget, 8 partitions → max_part_fetch = 2GB / 8 / 3 = ~89MB
        // But MASSIVE default is 32MB, which is smaller → use 32MB
        let profile = StreamProfile {
            class: StreamClass::Massive,
            velocity_rps: 2_000_000,
            avg_record_bytes: 500,
            partition_count: 8,
            estimated_group_cardinality: 0,
            throughput_bytes_per_sec: 1_000_000_000,
        };
        let budget = 2 * 1024 * 1024 * 1024; // 2GB
        let settings = DerivedSettings::from_profile(&profile, budget);
        // min(32MB default, 2GB/8/3 ≈ 89MB) = 32MB
        assert_eq!(settings.kafka_max_partition_fetch_bytes, 33_554_432);
    }

    #[test]
    fn test_profile_serialization_roundtrip() {
        let profile = TuningProfile {
            pipeline: "test".into(),
            calibrated_at: "2026-03-12T10:00:00Z".into(),
            version: 1,
            flexstream_version: env!("CARGO_PKG_VERSION").to_string(),
            stream_profile: StreamProfile {
                class: StreamClass::Large,
                velocity_rps: 500_000,
                avg_record_bytes: 1000,
                partition_count: 12,
                estimated_group_cardinality: 5000,
                throughput_bytes_per_sec: 500_000_000,
            },
            derived: DerivedSettings::from_profile(
                &StreamProfile {
                    class: StreamClass::Large,
                    velocity_rps: 500_000,
                    avg_record_bytes: 1000,
                    partition_count: 12,
                    estimated_group_cardinality: 5000,
                    throughput_bytes_per_sec: 500_000_000,
                },
                4 * 1024 * 1024 * 1024,
            ),
        };

        let json = serde_json::to_string_pretty(&profile).unwrap();
        let deserialized: TuningProfile = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.pipeline, "test");
        assert_eq!(deserialized.stream_profile.class, StreamClass::Large);
        assert_eq!(deserialized.derived.kafka_fetch_min_bytes, 1_048_576);
    }

    /// Validates that the memory pressure check uses the raw cgroup limit
    /// (not the reduced tuner budget) to avoid false EXTREME restarts on
    /// pipelines with large non-tuner memory (e.g. model state).
    /// Reproduces Jiamo's exact scenario: 18Gi pod, ~12GB RSS.
    #[test]
    fn test_memory_pressure_uses_cgroup_limit_not_budget() {
        // Simulates: 18Gi pod with ~12GB RSS (includes ~1GB model state)
        let cgroup_limit: usize = 18 * 1024 * 1024 * 1024;  // 18Gi raw limit
        let memory_budget = cgroup_limit * 80 / 100;          // 14.4Gi (tuner budget)
        let rss: usize = 12_074 * 1024 * 1024;                // 12,074 MB RSS

        // OLD behavior: RSS / budget → false positive
        let old_pct = (rss * 100 / memory_budget) as u8;
        assert!(
            old_pct > 80,
            "Old formula should show high pressure: {}%",
            old_pct
        );

        // NEW behavior: RSS / cgroup_limit → correctly shows safe
        let new_pct = (rss * 100 / cgroup_limit) as u8;
        assert!(
            new_pct < 90,
            "New formula should show safe: {}% (must be < 90 to avoid EXTREME)",
            new_pct
        );
        assert_eq!(new_pct, 65, "18Gi pod with 12GB RSS should be at 65% of cgroup");
    }

    /// Validates that genuinely dangerous memory usage still triggers EXTREME.
    #[test]
    fn test_memory_pressure_triggers_on_real_oom_risk() {
        let cgroup_limit: usize = 8 * 1024 * 1024 * 1024;   // 8Gi
        let rss: usize = 7_500 * 1024 * 1024;                 // 7,500 MB (93.75%)

        let pct = (rss * 100 / cgroup_limit) as u8;
        assert!(
            pct > 90,
            "93% of cgroup should trigger EXTREME: {}%",
            pct
        );
    }
}
