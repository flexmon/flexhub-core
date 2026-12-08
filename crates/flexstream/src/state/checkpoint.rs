//! Two-tier checkpoint serialization for FlexStream state recovery.
//!
//! Boundary checkpoints are written periodically (every 60s) and capped
//! at MAX_BOUNDARY_CHECKPOINTS (default 5) via rolling cleanup.
//!
//! ## Tier 1: Window-Boundary Snapshots (crash safety)
//! After every window flush, snapshot LAG state + GFB position cache as JSON.
//! Cost: < 500ms. At most one window period lost on unexpected crash.
//!
//! ## Tier 2: Full SIGTERM Snapshots (planned restart safety)
//! On SIGTERM, snapshot all state including window accumulators as MFB.
//! Zero data loss — windows resume accumulating after restart.
//!
//! ## GCS Layout
//! ```text
//! {gcs_path}/
//!   latest.json                     ← pointer to current checkpoint
//!   boundary/
//!     lag-{epoch}.json              ← Tier 1: LAG state at window boundary
//!     gfb-cache-{epoch}.json        ← Tier 1: GFB position cache
//!   sigterm/
//!     checkpoint-{timestamp}.json   ← Tier 2: full metadata + Kafka offsets
//!     lag-{timestamp}.json          ← Tier 2: LAG state
//!     gfb-cache-{timestamp}.json    ← Tier 2: GFB position cache
//!     windows-{timestamp}.mfb.gz    ← Tier 2: window accumulator state as MFB
//! ```

use anyhow::{Context, Result};
use crate::state::shared_state::{DirectMap, SharedStateSnapshot, SlotMap};
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, info};
use crate::engine::aggregator::SharedWindowAggState;
use crate::engine::window::WindowKey;
use crate::sink::gcs_writer::GcsWriter;
use crate::transform::lag::LagEntry;

// ─── Checkpoint Metadata ───

/// `(topic, partition, last processed offset)`.
pub type TopicOffset = (String, i32, i64);

/// One window's groups already emitted early by per-key closing
/// (key_watermark), as compact group keys.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmittedWindow {
    pub start: i64,
    pub end: i64,
    pub keys: Vec<String>,
}

/// Per-aggregation state of one window group that the window MFB can't hold
/// (it stores 9 Float64 fields per accumulator). Only the parts that are set
/// are written.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AggExtra {
    /// Aggregation index (position in `GroupAccumulator.columns`).
    pub i: usize,
    /// Last/First value of a text column (`GroupAccumulator.string_columns[i]`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub s: Option<String>,
    /// Mid value and its distance to the window centre.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mid: Option<(f64, i64)>,
    /// COUNT DISTINCT set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distinct: Option<Vec<String>>,
}

/// Window-group state written next to the window MFB in the SIGTERM checkpoint
/// (`sigterm/window-extras-<ts>.json`) and applied right after the MFB restore.
/// Without it, restored groups emitted NULL text Last/First columns (e.g.
/// source_type), lost their Mid value and restarted COUNT DISTINCT from empty
/// (CPENG-1281). A sidecar file rather than extra MFB columns: restore derives
/// the aggregation count from the MFB column count, so an older image rolled
/// back onto a newer checkpoint keeps working (it simply ignores this file).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowGroupExtras {
    pub start: i64,
    pub end: i64,
    /// Compact group key (`GroupKey::compact_str`).
    pub key: String,
    pub aggs: Vec<AggExtra>,
}

/// Collect the window-group state the MFB can't hold; groups with none are skipped.
pub fn collect_window_extras(windows: &[(WindowKey, Arc<SharedWindowAggState>)]) -> Vec<WindowGroupExtras> {
    let mut out = Vec::new();
    for (wk, state) in windows {
        for entry in state.groups.iter() {
            let acc = entry.value();
            let mut aggs = Vec::new();
            for (i, col) in acc.columns.iter().enumerate() {
                let extra = AggExtra {
                    i,
                    s: acc.string_columns.get(i).cloned().flatten(),
                    mid: (col.best_mid_distance != i64::MAX).then_some((col.mid, col.best_mid_distance)),
                    distinct: col.distinct_values.as_ref().map(|set| set.iter().cloned().collect()),
                };
                if extra.s.is_some() || extra.mid.is_some() || extra.distinct.is_some() {
                    aggs.push(extra);
                }
            }
            if !aggs.is_empty() {
                out.push(WindowGroupExtras { start: wk.start, end: wk.end, key: entry.key().compact_str().to_string(), aggs });
            }
        }
    }
    out
}

/// Checkpoint metadata — serialized as JSON alongside state files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointMeta {
    pub pipeline: String,
    pub timestamp: String,
    pub tier: String, // "boundary" or "sigterm"
    /// Per-partition Kafka offsets of the PRIMARY topic only (last processed
    /// offset). Kept so an older image rolled back onto this checkpoint still
    /// seeks its primary consumer correctly. New code reads
    /// `kafka_topic_offsets` and only falls back to this field for
    /// checkpoints written before it existed.
    pub kafka_offsets: Vec<(i32, i64)>,
    /// Kafka offsets keyed by topic and partition: `(topic, partition,
    /// last processed offset)`, one entry per partition of every source
    /// (primary and union). Union jobs read several topics that all have a
    /// "partition 0", so partition alone can't identify an offset.
    /// Empty for checkpoints written before this field was added.
    #[serde(default)]
    pub kafka_topic_offsets: Vec<TopicOffset>,
    /// Event-time watermark per source partition: `(topic, partition, epoch of
    /// the last batch)`, in the same units as `event_time_watermark`. Recovery
    /// uses it to decide staleness per source, so one stalled source among
    /// fresh ones seeks to End instead of replaying its whole backlog into
    /// windows already written (CPENG-1372). Empty for older checkpoints.
    #[serde(default)]
    pub kafka_topic_watermarks: Vec<TopicOffset>,
    /// GCS path to LAG state JSON.
    pub lag_state_path: Option<String>,
    /// GCS path to GFB position cache JSON.
    pub gfb_cache_path: Option<String>,
    /// GCS path to window accumulator MFB (Tier 2 only).
    pub window_state_path: Option<String>,
    /// Number of window accumulators in the MFB (for verification).
    pub window_group_count: Option<usize>,
    /// Shutdown cause ("sigterm" or "consumer_end") — set during SIGTERM checkpoints.
    #[serde(default)]
    pub shutdown_cause: Option<String>,
    /// Shutdown trigger ("rollout_restart", "gke_maintenance", etc.) — set during SIGTERM checkpoints.
    #[serde(default)]
    pub shutdown_trigger: Option<String>,
    /// Min event-time watermark across all Kafka partitions at checkpoint time.
    ///
    /// UNITS ARE NOT NORMALISED HERE. This holds whatever unit the source produced:
    /// seconds for L1 pipelines, milliseconds for L2 (`kafka_source.rs` derives the
    /// batch epoch from `timestamp_ms`). `release-1.6.0` converted to seconds before
    /// writing; that step was lost when batch construction moved into the source, so
    /// checkpoints on disk hold raw milliseconds. Readers MUST normalise —
    /// see `recovery::normalize_watermark_to_secs`.
    ///
    /// Used at recovery to compute event_time_lag = now - watermark and compare against
    /// max_replay_seconds, replacing the old was_crash + file-age heuristic.
    /// None for checkpoints written before this field was added (backward compat via #[serde(default)]).
    #[serde(default)]
    pub event_time_watermark: Option<i64>,
    /// GCS path of the per-window emitted-key list (sigterm tier only).
    /// Only key_watermark jobs emit groups early, so only they write this
    /// file; it is None for every other job and for older checkpoints.
    #[serde(default)]
    pub emitted_state_path: Option<String>,
    /// GCS path of the shared slot/direct state snapshot (both tiers). Written
    /// only by pipelines whose shared maps are non-empty (slot/direct state
    /// stages); None for every other job and for older checkpoints.
    #[serde(default)]
    pub shared_state_path: Option<String>,
    /// GCS path of the window-group state the window MFB can't hold (text
    /// Last/First, Mid, COUNT DISTINCT; sigterm tier only, CPENG-1281). None
    /// for jobs without windows or without such state, and for older checkpoints.
    #[serde(default)]
    pub window_extras_path: Option<String>,
}

// ─── Latest Pointer ───

/// Points to the most recent valid checkpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatestPointer {
    pub meta_path: String,
    pub timestamp: String,
    pub tier: String,
}

// ─── Checkpoint Stats ───

/// Stats returned from checkpoint write operations — feeds Prometheus metrics.
#[derive(Debug, Clone)]
pub struct CheckpointStats {
    pub tier: String,
    pub lag_bytes: u64,
    pub gfb_bytes: u64,
    pub mfb_bytes: u64,       // 0 for Tier 1
    pub meta_bytes: u64,
    pub total_bytes: u64,
    pub lag_keys: usize,
    pub window_groups: usize, // 0 for Tier 1
    pub total_ms: u64,        // end-to-end time
    /// Per-file GCS write latencies: (file_type, ms)
    pub gcs_writes: Vec<(String, u64)>,
}

/// Maximum boundary checkpoints to keep before pruning oldest.
/// Set to 1 — only the latest checkpoint is retained.
const MAX_BOUNDARY_CHECKPOINTS: usize = 1;

// ─── Checkpoint Writer ───

/// Writes checkpoint state to GCS with rolling cleanup.
pub struct CheckpointWriter {
    pipeline: String,
    gcs_base: String,
    gcs_writer: Arc<GcsWriter>,
    /// Rolling window of recent boundary checkpoint epochs for cleanup.
    boundary_epochs: std::collections::VecDeque<i64>,
    /// Shared slot/direct state maps, snapshotted into every checkpoint when attached.
    shared_state: Option<(SlotMap, DirectMap)>,
    /// Per-source watermarks for the next checkpoint (see `CheckpointMeta::kafka_topic_watermarks`).
    topic_watermarks: std::sync::Mutex<Vec<TopicOffset>>,
}

impl CheckpointWriter {
    pub fn new(pipeline: &str, gcs_base: &str, gcs_writer: Arc<GcsWriter>) -> Self {
        Self {
            pipeline: pipeline.to_string(),
            gcs_base: gcs_base.to_string(),
            gcs_writer,
            boundary_epochs: std::collections::VecDeque::with_capacity(MAX_BOUNDARY_CHECKPOINTS + 1),
            shared_state: None,
            topic_watermarks: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Set the per-source watermarks recorded by the next checkpoint write.
    pub fn set_topic_watermarks(&self, watermarks: Vec<TopicOffset>) {
        if let Ok(mut w) = self.topic_watermarks.lock() {
            *w = watermarks;
        }
    }

    fn topic_watermarks(&self) -> Vec<TopicOffset> {
        self.topic_watermarks.lock().map(|w| w.clone()).unwrap_or_default()
    }

    /// Include the shared slot/direct state maps in every checkpoint (CPENG-1261).
    pub fn attach_shared_state(&mut self, slot: SlotMap, direct: DirectMap) {
        self.shared_state = Some((slot, direct));
    }

    /// Write the shared state snapshot to `path` if the maps are attached and non-empty.
    async fn write_shared_state(&self, path: String, gcs_writes: &mut Vec<(String, u64)>) -> Result<(Option<String>, u64)> {
        let Some((slot, direct)) = self.shared_state.as_ref() else { return Ok((None, 0)) };
        let snapshot = SharedStateSnapshot::capture(slot, direct);
        if snapshot.is_empty() {
            return Ok((None, 0));
        }
        let json = serde_json::to_vec(&snapshot).context("Failed to serialize shared state")?;
        let ms = self.timed_write(&path, &json).await.context("Failed to write shared state to GCS")?;
        gcs_writes.push(("shared_state_json".to_string(), ms));
        info!(slot_keys = snapshot.slot.len(), direct_keys = snapshot.direct.len(), bytes = json.len(), gcs_ms = ms, "Checkpoint: shared state written");
        Ok((Some(path), json.len() as u64))
    }

    /// Hydrate the boundary_epochs deque from existing GCS checkpoint files
    /// and prune any stale checkpoints beyond MAX_BOUNDARY_CHECKPOINTS.
    /// Must be called once after construction before the first write.
    pub async fn hydrate_and_prune(&mut self) {
        let prefix = format!("{}/boundary/meta-", self.gcs_base);
        match self.gcs_writer.list_prefix(&prefix).await {
            Ok(files) => {
                // Extract epochs from filenames like "meta-1776048362.json"
                let mut epochs: Vec<i64> = files.iter().filter_map(|path| {
                    let fname = path.rsplit('/').next()?;
                    let epoch_str = fname.strip_prefix("meta-")?.strip_suffix(".json")?;
                    epoch_str.parse::<i64>().ok()
                }).collect();
                epochs.sort_unstable();

                // Seed the deque with the most recent epochs (up to MAX)
                let keep_start = epochs.len().saturating_sub(MAX_BOUNDARY_CHECKPOINTS);
                for &epoch in &epochs[keep_start..] {
                    self.boundary_epochs.push_back(epoch);
                }

                // Prune everything older
                let stale_epochs = &epochs[..keep_start];
                let mut pruned = 0usize;
                for &old_epoch in stale_epochs {
                    let paths = [
                        format!("{}/boundary/lag-{}.json", self.gcs_base, old_epoch),
                        format!("{}/boundary/gfb-cache-{}.json", self.gcs_base, old_epoch),
                        format!("{}/boundary/shared-state-{}.json", self.gcs_base, old_epoch),
                        format!("{}/boundary/meta-{}.json", self.gcs_base, old_epoch),
                    ];
                    for path in &paths {
                        if let Err(e) = self.gcs_writer.delete(path).await {
                            debug!(path, error = %e, "Startup prune: failed to delete stale checkpoint file");
                        }
                    }
                    pruned += 1;
                }

                if pruned > 0 || !stale_epochs.is_empty() {
                    info!(
                        pruned,
                        retained = self.boundary_epochs.len(),
                        total_found = epochs.len(),
                        "Checkpoint startup: hydrated deque and pruned stale boundary checkpoints"
                    );
                } else {
                    info!(
                        retained = self.boundary_epochs.len(),
                        "Checkpoint startup: hydrated deque from existing boundary checkpoints"
                    );
                }
            }
            Err(e) => {
                debug!(error = %e, "Checkpoint startup: could not list boundary files (clean start assumed)");
            }
        }
    }

    /// Timed GCS write — returns bytes written and milliseconds taken.
    async fn timed_write(&self, path: &str, data: &[u8]) -> Result<u64> {
        let start = std::time::Instant::now();
        self.gcs_writer.write_bytes(path, data).await
            .with_context(|| format!("Failed to write checkpoint file: {}", path))?;
        Ok(start.elapsed().as_millis() as u64)
    }

    // ─── Tier 1: Boundary Snapshot ───

    /// Write a lightweight boundary snapshot after a window flush.
    /// Includes LAG state + GFB position cache. Cost: < 500ms.
    pub async fn write_boundary_snapshot(
        &mut self,
        epoch: i64,
        lag_snapshots: &HashMap<String, Vec<(String, LagEntry)>>,
        gfb_cache: &HashMap<String, (f32, f32, f32)>,
        kafka_offsets: &[(i32, i64)],
        kafka_topic_offsets: &[TopicOffset],
        event_time_watermark: Option<i64>,
    ) -> Result<CheckpointStats> {
        let total_start = std::time::Instant::now();
        let ts = chrono::Utc::now().to_rfc3339();
        let mut gcs_writes = Vec::new();

        // Serialize LAG state
        let lag_path = format!("{}/boundary/lag-{}.json", self.gcs_base, epoch);
        let lag_json = serde_json::to_vec(lag_snapshots)
            .context("Failed to serialize LAG state")?;
        let lag_ms = self.timed_write(&lag_path, &lag_json).await?;
        gcs_writes.push(("lag_json".to_string(), lag_ms));

        // Serialize GFB position cache
        let gfb_path = format!("{}/boundary/gfb-cache-{}.json", self.gcs_base, epoch);
        let gfb_json = serde_json::to_vec(gfb_cache)
            .context("Failed to serialize GFB position cache")?;
        let gfb_ms = self.timed_write(&gfb_path, &gfb_json).await?;
        gcs_writes.push(("gfb_json".to_string(), gfb_ms));

        let (shared_state_path, shared_bytes) = self
            .write_shared_state(format!("{}/boundary/shared-state-{}.json", self.gcs_base, epoch), &mut gcs_writes)
            .await?;

        // Write metadata
        let meta = CheckpointMeta {
            pipeline: self.pipeline.clone(),
            timestamp: ts.clone(),
            tier: "boundary".into(),
            kafka_offsets: kafka_offsets.to_vec(),
            kafka_topic_offsets: kafka_topic_offsets.to_vec(),
            kafka_topic_watermarks: self.topic_watermarks(),
            lag_state_path: Some(lag_path.clone()),
            gfb_cache_path: Some(gfb_path.clone()),
            window_state_path: None,
            window_group_count: None,
            shutdown_cause: None,
            shutdown_trigger: None,
            event_time_watermark,
            emitted_state_path: None,
            shared_state_path,
            window_extras_path: None,
        };
        let meta_path = format!("{}/boundary/meta-{}.json", self.gcs_base, epoch);
        let meta_json = serde_json::to_vec(&meta)
            .context("Failed to serialize checkpoint metadata")?;
        let meta_ms = self.timed_write(&meta_path, &meta_json).await?;
        gcs_writes.push(("meta_json".to_string(), meta_ms));

        // Update latest pointer
        let latest = LatestPointer {
            meta_path: meta_path.clone(),
            timestamp: ts,
            tier: "boundary".into(),
        };
        let latest_path = format!("{}/latest.json", self.gcs_base);
        let latest_json = serde_json::to_vec(&latest)?;
        let latest_ms = self.timed_write(&latest_path, &latest_json).await?;
        gcs_writes.push(("latest_json".to_string(), latest_ms));

        let lag_keys: usize = lag_snapshots.values().map(|v| v.len()).sum();
        let total_bytes = lag_json.len() as u64 + gfb_json.len() as u64 + shared_bytes + meta_json.len() as u64 + latest_json.len() as u64;
        let total_ms = total_start.elapsed().as_millis() as u64;

        // ── Rolling cleanup: delete old boundary checkpoints ──
        self.boundary_epochs.push_back(epoch);
        while self.boundary_epochs.len() > MAX_BOUNDARY_CHECKPOINTS {
            if let Some(old_epoch) = self.boundary_epochs.pop_front() {
                let paths = [
                    format!("{}/boundary/lag-{}.json", self.gcs_base, old_epoch),
                    format!("{}/boundary/gfb-cache-{}.json", self.gcs_base, old_epoch),
                    format!("{}/boundary/shared-state-{}.json", self.gcs_base, old_epoch),
                    format!("{}/boundary/meta-{}.json", self.gcs_base, old_epoch),
                ];
                for path in &paths {
                    if let Err(e) = self.gcs_writer.delete(path).await {
                        debug!(path, error = %e, "Failed to delete old checkpoint file (may not exist)");
                    }
                }
                debug!(old_epoch, "Pruned old boundary checkpoint");
            }
        }

        info!(
            epoch,
            lag_keys,
            gfb_entities = gfb_cache.len(),
            lag_bytes = lag_json.len(),
            gfb_bytes = gfb_json.len(),
            total_bytes,
            total_ms,
            retained = self.boundary_epochs.len(),
            "Boundary checkpoint written"
        );

        Ok(CheckpointStats {
            tier: "boundary".into(),
            lag_bytes: lag_json.len() as u64,
            gfb_bytes: gfb_json.len() as u64,
            mfb_bytes: 0,
            meta_bytes: meta_json.len() as u64,
            total_bytes,
            lag_keys,
            window_groups: 0,
            total_ms,
            gcs_writes,
        })
    }

    // ─── Tier 2: SIGTERM Full Snapshot ───

    /// Write a full SIGTERM snapshot including window accumulator state as MFB.
    pub async fn write_sigterm_snapshot(
        &self,
        lag_snapshots: &HashMap<String, Vec<(String, LagEntry)>>,
        gfb_cache: &HashMap<String, (f32, f32, f32)>,
        kafka_offsets: &[(i32, i64)],
        kafka_topic_offsets: &[TopicOffset],
        window_state: Option<&Vec<(WindowKey, Arc<SharedWindowAggState>)>>,
        n_group_cols: usize,
        shutdown_cause: &str,
        shutdown_trigger: &str,
        event_time_watermark: Option<i64>,
    ) -> Result<CheckpointStats> {
        let total_start = std::time::Instant::now();
        let ts_str = chrono::Utc::now().format("%Y%m%dT%H%M%S").to_string();
        let mut gcs_writes = Vec::new();

        // Serialize LAG state
        let lag_path = format!("{}/sigterm/lag-{}.json", self.gcs_base, ts_str);
        let lag_json = serde_json::to_vec(lag_snapshots)
            .context("Failed to serialize LAG state")?;
        let lag_ms = self.timed_write(&lag_path, &lag_json).await?;
        gcs_writes.push(("lag_json".to_string(), lag_ms));
        info!(lag_bytes = lag_json.len(), lag_gcs_ms = lag_ms, "SIGTERM: LAG state written");

        // Serialize GFB position cache
        let gfb_path = format!("{}/sigterm/gfb-cache-{}.json", self.gcs_base, ts_str);
        let gfb_json = serde_json::to_vec(gfb_cache)?;
        let gfb_ms = self.timed_write(&gfb_path, &gfb_json).await?;
        gcs_writes.push(("gfb_json".to_string(), gfb_ms));

        // Serialize window accumulator state as MFB
        let mut mfb_compressed_bytes = 0u64;
        let mut window_groups = 0usize;
        let (window_path, group_count) = if let Some(windows) = window_state {
            let windows: &Vec<(WindowKey, Arc<SharedWindowAggState>)> = windows;
            if !windows.is_empty() {
                let mfb_bytes = serialize_window_state_to_mfb(windows, n_group_cols)?;
                let path = format!("{}/sigterm/windows-{}.shard", self.gcs_base, ts_str);

                let total_groups: usize = windows.iter()
                    .map(|w| w.1.group_count())
                    .sum();

                mfb_compressed_bytes = mfb_bytes.len() as u64;
                window_groups = total_groups;

                let mfb_ms = self.timed_write(&path, &mfb_bytes).await
                    .context("Failed to write window state MFB to GCS")?;
                gcs_writes.push(("mfb".to_string(), mfb_ms));

                (Some(path), Some(total_groups))
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };

        // Groups already emitted early by per-key closing (key_watermark).
        // Without this list a restart forgets them, accepts their late rows
        // again and emits a second, partial row for each one. Deliberately
        // gated on key_watermark: no other job ever populates `emitted`, so
        // the list is empty and no file is written.
        let mut emitted_path = None;
        if let Some(windows) = window_state {
            let emitted: Vec<EmittedWindow> = windows.iter()
                .map(|(wk, st)| EmittedWindow { start: wk.start, end: wk.end, keys: st.emitted_keys() })
                .filter(|w| !w.keys.is_empty())
                .collect();
            if !emitted.is_empty() {
                let path = format!("{}/sigterm/emitted-{}.json", self.gcs_base, ts_str);
                let json = serde_json::to_vec(&emitted)?;
                let ms = self.timed_write(&path, &json).await
                    .context("Failed to write emitted keys to GCS")?;
                gcs_writes.push(("emitted_json".to_string(), ms));
                let n_keys: usize = emitted.iter().map(|w| w.keys.len()).sum();
                info!(windows = emitted.len(), keys = n_keys, bytes = json.len(), "SIGTERM: emitted keys written");
                emitted_path = Some(path);
            }
        }

        // Window-group state the MFB can't hold (text Last/First, Mid, COUNT
        // DISTINCT). Without it every restart emitted NULL text columns (e.g.
        // source_type) for the restored windows (CPENG-1281).
        let mut extras_path = None;
        if let Some(windows) = window_state {
            let extras = collect_window_extras(windows);
            if !extras.is_empty() {
                let path = format!("{}/sigterm/window-extras-{}.json", self.gcs_base, ts_str);
                let json = serde_json::to_vec(&extras)?;
                let ms = self.timed_write(&path, &json).await
                    .context("Failed to write window extras to GCS")?;
                gcs_writes.push(("window_extras_json".to_string(), ms));
                info!(groups = extras.len(), bytes = json.len(), "SIGTERM: window extras written");
                extras_path = Some(path);
            }
        }

        let (shared_state_path, shared_bytes) = self
            .write_shared_state(format!("{}/sigterm/shared-state-{}.json", self.gcs_base, ts_str), &mut gcs_writes)
            .await?;

        // Write metadata
        let ts = chrono::Utc::now().to_rfc3339();
        let meta = CheckpointMeta {
            pipeline: self.pipeline.clone(),
            timestamp: ts.clone(),
            tier: "sigterm".into(),
            kafka_offsets: kafka_offsets.to_vec(),
            kafka_topic_offsets: kafka_topic_offsets.to_vec(),
            kafka_topic_watermarks: self.topic_watermarks(),
            lag_state_path: Some(lag_path),
            gfb_cache_path: Some(gfb_path),
            window_state_path: window_path,
            window_group_count: group_count,
            shutdown_cause: Some(shutdown_cause.to_string()),
            shutdown_trigger: Some(shutdown_trigger.to_string()),
            event_time_watermark,
            emitted_state_path: emitted_path,
            shared_state_path,
            window_extras_path: extras_path,
        };
        let meta_path = format!("{}/sigterm/meta-{}.json", self.gcs_base, ts_str);
        let meta_json = serde_json::to_vec(&meta)?;
        let meta_ms = self.timed_write(&meta_path, &meta_json).await?;
        gcs_writes.push(("meta_json".to_string(), meta_ms));

        // Update latest pointer
        let latest = LatestPointer {
            meta_path: meta_path.clone(),
            timestamp: ts,
            tier: "sigterm".into(),
        };
        let latest_path = format!("{}/latest.json", self.gcs_base);
        let latest_json = serde_json::to_vec(&latest)?;
        let latest_ms = self.timed_write(&latest_path, &latest_json).await?;
        gcs_writes.push(("latest_json".to_string(), latest_ms));

        let lag_keys: usize = lag_snapshots.values().map(|v| v.len()).sum();
        let total_bytes = lag_json.len() as u64 + gfb_json.len() as u64
            + mfb_compressed_bytes + shared_bytes + meta_json.len() as u64 + latest_json.len() as u64;
        let total_ms = total_start.elapsed().as_millis() as u64;

        // ── Cleanup: delete all previous sigterm files ──
        // List existing sigterm files and delete any that aren't from this snapshot.
        let sigterm_prefix = format!("{}/sigterm/", self.gcs_base);
        match self.gcs_writer.list_prefix(&sigterm_prefix).await {
            Ok(existing_files) => {
                let current_suffix = format!("-{}", ts_str);
                let mut pruned = 0;
                for old_path in &existing_files {
                    if !old_path.contains(&current_suffix) {
                        if let Err(e) = self.gcs_writer.delete(old_path).await {
                            debug!(path = %old_path, error = %e, "Failed to prune old sigterm file");
                        } else {
                            pruned += 1;
                        }
                    }
                }
                if pruned > 0 {
                    info!(pruned, "Pruned old sigterm checkpoint files");
                }
            }
            Err(e) => {
                debug!(error = %e, "Could not list sigterm files for cleanup");
            }
        }

        info!(
            lag_keys,
            window_groups,
            total_bytes,
            total_ms,
            tier = "sigterm",
            "SIGTERM: full checkpoint written"
        );

        Ok(CheckpointStats {
            tier: "sigterm".into(),
            lag_bytes: lag_json.len() as u64,
            gfb_bytes: gfb_json.len() as u64,
            mfb_bytes: mfb_compressed_bytes,
            meta_bytes: meta_json.len() as u64,
            total_bytes,
            lag_keys,
            window_groups,
            total_ms,
            gcs_writes,
        })
    }
}

// ─── Window State MFB Serialization ───

/// Serialize window accumulator state into MFB-format bytes.
///
/// Each (window, group) pair becomes one row. Columns:
/// - `_win_start` (Int64): window start epoch
/// - `_win_end` (Int64): window end epoch
/// - `_group_key` (Utf8): compact group key string
/// - `_record_count` (Int64): records accumulated
/// - `_acc_{i}_sum` (Float64): per-accumulator sum
/// - `_acc_{i}_count` (Float64): per-accumulator count
/// - `_acc_{i}_min` (Float64)
/// - `_acc_{i}_max` (Float64)
/// - `_acc_{i}_first` (Float64)
/// - `_acc_{i}_last` (Float64)
/// - `_acc_{i}_has_first` (Float64): 0.0 or 1.0
/// - `_acc_{i}_wsum` (Float64): weighted_sum
/// - `_acc_{i}_wt` (Float64): weight_sum
pub fn serialize_window_state_to_mfb(
    windows: &[(WindowKey, Arc<SharedWindowAggState>)],
    _n_group_cols: usize,
) -> Result<Vec<u8>> {
    // Count total rows
    let total_rows: usize = windows.iter().map(|w| w.1.group_count()).sum();
    if total_rows == 0 {
        return Ok(Vec::new());
    }

    // Determine n_aggs from first non-empty window
    let n_aggs = windows.iter()
        .flat_map(|(_, s)| s.groups.iter().next())
        .map(|entry| entry.value().columns.len())
        .next()
        .unwrap_or(0);

    // Build Arrow arrays
    let mut win_start_builder = Int64Builder::with_capacity(total_rows);
    let mut win_end_builder = Int64Builder::with_capacity(total_rows);
    let mut group_key_builder = StringBuilder::with_capacity(total_rows, total_rows * 64);
    let mut record_count_builder = Int64Builder::with_capacity(total_rows);

    // 9 fields per accumulator: sum, count, min, max, first, last, has_first, weighted_sum, weight_sum
    const FIELDS_PER_ACC: usize = 9;
    let mut acc_builders: Vec<Float64Builder> = (0..n_aggs * FIELDS_PER_ACC)
        .map(|_| Float64Builder::with_capacity(total_rows))
        .collect();

    for (wk, state) in windows {
        for entry in state.groups.iter() {
            let key = entry.key();
            let acc = entry.value();

            win_start_builder.append_value(wk.start);
            win_end_builder.append_value(wk.end);
            group_key_builder.append_value(&key.compact_str());
            record_count_builder.append_value(acc.record_count as i64);

            for (i, col_acc) in acc.columns.iter().enumerate() {
                let base = i * FIELDS_PER_ACC;
                acc_builders[base + 0].append_value(col_acc.sum);
                acc_builders[base + 1].append_value(col_acc.count as f64);
                acc_builders[base + 2].append_value(col_acc.min);
                acc_builders[base + 3].append_value(col_acc.max);
                acc_builders[base + 4].append_value(col_acc.first);
                acc_builders[base + 5].append_value(col_acc.last);
                acc_builders[base + 6].append_value(if col_acc.has_first { 1.0 } else { 0.0 });
                acc_builders[base + 7].append_value(col_acc.weighted_sum);
                acc_builders[base + 8].append_value(col_acc.weight_sum);
            }
        }
    }

    // Build schema
    let mut fields: Vec<Field> = vec![
        Field::new("_win_start", DataType::Int64, false),
        Field::new("_win_end", DataType::Int64, false),
        Field::new("_group_key", DataType::Utf8, false),
        Field::new("_record_count", DataType::Int64, false),
    ];
    let acc_field_names = ["sum", "count", "min", "max", "first", "last", "has_first", "wsum", "wt"];
    for i in 0..n_aggs {
        for name in &acc_field_names {
            fields.push(Field::new(format!("_acc_{}_{}", i, name), DataType::Float64, false));
        }
    }

    let schema = Arc::new(Schema::new(fields));

    // Build columns
    let mut columns: Vec<Arc<dyn Array>> = vec![
        Arc::new(win_start_builder.finish()),
        Arc::new(win_end_builder.finish()),
        Arc::new(group_key_builder.finish()),
        Arc::new(record_count_builder.finish()),
    ];
    for builder in &mut acc_builders {
        columns.push(Arc::new(builder.finish()));
    }

    let batch = RecordBatch::try_new(schema, columns)
        .context("Failed to create checkpoint RecordBatch")?;

    // Encode to MFB using the existing flex_encoder
    let mfb_bytes = crate::sink::flex_encoder::encode_mfb_from_batch(&batch)
        .context("Failed to encode checkpoint MFB")?;

    info!(
        total_rows,
        n_aggs,
        columns = 4 + n_aggs * FIELDS_PER_ACC,
        mfb_bytes = mfb_bytes.len(),
        "Window state serialized to MFB"
    );

    Ok(mfb_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::aggregator::{
        ColumnAccumulator, GroupAccumulator, GroupKey, SharedWindowAggState,
    };
    use crate::engine::window::WindowKey;
    use crate::transform::lag::LagEntry;

    // ─── Helper: build a SharedWindowAggState with known values ───

    fn make_test_window_state(n_aggs: usize, groups: &[(&str, Vec<[f64; 9]>)]) -> SharedWindowAggState {
        let state = SharedWindowAggState::new(n_aggs);
        for (key_str, accs) in groups {
            let key = GroupKey::new(key_str.split('\x00').map(String::from).collect());
            let mut ga = GroupAccumulator::new(n_aggs);
            ga.record_count = 42; // known value for verification
            for (i, fields) in accs.iter().enumerate() {
                ga.columns[i] = ColumnAccumulator {
                    sum: fields[0],
                    count: fields[1] as u64,
                    min: fields[2],
                    max: fields[3],
                    first: fields[4],
                    last: fields[5],
                    has_first: fields[6] > 0.5,
                    weighted_sum: fields[7],
                    weight_sum: fields[8],
                    mid: 0.0,
                    best_mid_distance: i64::MAX,
                    distinct_values: None,
                };
            }
            state.groups.insert(key, ga);
        }
        state
    }

    // ─── MFB Window State Round-Trip ───

    #[test]
    fn test_window_state_mfb_roundtrip_single_window() {
        // Build a window with 2 agg columns, 3 groups
        let state = make_test_window_state(2, &[
            ("carrier_a", vec![
                [100.0, 10.0, 5.0, 50.0, 5.0, 50.0, 1.0, 200.0, 10.0],
                [300.0, 10.0, 15.0, 150.0, 15.0, 150.0, 1.0, 600.0, 20.0],
            ]),
            ("carrier_b", vec![
                [50.0, 5.0, 10.0, 20.0, 10.0, 20.0, 1.0, 100.0, 5.0],
                [75.0, 5.0, 5.0, 25.0, 5.0, 25.0, 1.0, 150.0, 5.0],
            ]),
            ("carrier_c", vec![
                [999.0, 1.0, 999.0, 999.0, 999.0, 999.0, 1.0, 0.0, 0.0],
                [0.0,   0.0, f64::MAX, f64::MIN, 0.0, 0.0, 0.0, 0.0, 0.0],
            ]),
        ]);

        let wk = WindowKey::new(1000, 1060);
        let windows = vec![(wk, Arc::new(state))];

        // Encode
        let mfb_bytes = serialize_window_state_to_mfb(&windows, 1).unwrap();
        assert!(!mfb_bytes.is_empty(), "MFB bytes should not be empty");

        // Decode
        let batch = crate::sink::flex_encoder::decode_mfb_to_batch(&mfb_bytes).unwrap();
        assert_eq!(batch.num_rows(), 3, "Should have 3 groups");
        // 4 metadata cols + 2 aggs × 9 fields = 22 columns
        assert_eq!(batch.num_columns(), 4 + 2 * 9, "Column count mismatch");

        // Verify metadata columns exist and have correct types
        // (SHD2 format natively preserves Int64)
        let win_starts = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let win_ends = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();

        for i in 0..3 {
            assert_eq!(win_starts.value(i), 1000, "Window start should be 1000");
            assert_eq!(win_ends.value(i), 1060, "Window end should be 1060");
        }
    }

    #[test]
    fn test_window_state_mfb_roundtrip_multiple_windows() {
        // 2 windows × 2 groups each = 4 rows total
        let state1 = make_test_window_state(1, &[
            ("group_a", vec![[10.0, 1.0, 10.0, 10.0, 10.0, 10.0, 1.0, 0.0, 0.0]]),
            ("group_b", vec![[20.0, 2.0, 10.0, 10.0, 10.0, 10.0, 1.0, 0.0, 0.0]]),
        ]);
        let state2 = make_test_window_state(1, &[
            ("group_c", vec![[30.0, 3.0, 10.0, 10.0, 10.0, 10.0, 1.0, 0.0, 0.0]]),
            ("group_d", vec![[40.0, 4.0, 10.0, 10.0, 10.0, 10.0, 1.0, 0.0, 0.0]]),
        ]);

        let windows = vec![
            (WindowKey::new(1000, 1060), Arc::new(state1)),
            (WindowKey::new(1060, 1120), Arc::new(state2)),
        ];

        let mfb_bytes = serialize_window_state_to_mfb(&windows, 1).unwrap();
        let batch = crate::sink::flex_encoder::decode_mfb_to_batch(&mfb_bytes).unwrap();
        assert_eq!(batch.num_rows(), 4, "Should have 4 groups across 2 windows");
    }

    #[test]
    fn test_window_state_mfb_empty() {
        let windows: Vec<(WindowKey, Arc<SharedWindowAggState>)> = vec![];
        let mfb_bytes = serialize_window_state_to_mfb(&windows, 1).unwrap();
        assert!(mfb_bytes.is_empty(), "Empty window state should produce empty bytes");
    }

    #[test]
    fn test_window_state_mfb_accumulator_precision() {
        // Verify that accumulator values survive the MFB round-trip with f64 precision
        let state = make_test_window_state(1, &[
            ("precision_test", vec![
                [123456.789012, 99999.0, 0.000001, 999999.999999, 42.42, 84.84, 1.0, 5555.5555, 3333.3333]
            ]),
        ]);

        let wk = WindowKey::new(2000, 2060);
        let windows = vec![(wk, Arc::new(state))];

        let mfb_bytes = serialize_window_state_to_mfb(&windows, 1).unwrap();
        let batch = crate::sink::flex_encoder::decode_mfb_to_batch(&mfb_bytes).unwrap();

        // Column layout: _win_start(0), _win_end(1), _group_key(2), _record_count(3),
        // then acc_0_sum(4), acc_0_count(5), acc_0_min(6), acc_0_max(7),
        //      acc_0_first(8), acc_0_last(9), acc_0_has_first(10), acc_0_wsum(11), acc_0_wt(12)
        let sum_col = batch.column(4).as_any().downcast_ref::<Float64Array>().unwrap();
        let count_col = batch.column(5).as_any().downcast_ref::<Float64Array>().unwrap();
        let min_col = batch.column(6).as_any().downcast_ref::<Float64Array>().unwrap();
        let max_col = batch.column(7).as_any().downcast_ref::<Float64Array>().unwrap();
        let first_col = batch.column(8).as_any().downcast_ref::<Float64Array>().unwrap();
        let last_col = batch.column(9).as_any().downcast_ref::<Float64Array>().unwrap();
        let has_first_col = batch.column(10).as_any().downcast_ref::<Float64Array>().unwrap();
        let wsum_col = batch.column(11).as_any().downcast_ref::<Float64Array>().unwrap();
        let wt_col = batch.column(12).as_any().downcast_ref::<Float64Array>().unwrap();

        assert!((sum_col.value(0) - 123456.789012).abs() < 1e-6, "sum precision lost");
        assert!((count_col.value(0) - 99999.0).abs() < 1e-6, "count precision lost");
        assert!((min_col.value(0) - 0.000001).abs() < 1e-9, "min precision lost");
        assert!((max_col.value(0) - 999999.999999).abs() < 1e-6, "max precision lost");
        assert!((first_col.value(0) - 42.42).abs() < 1e-6, "first precision lost");
        assert!((last_col.value(0) - 84.84).abs() < 1e-6, "last precision lost");
        assert!(has_first_col.value(0) > 0.5, "has_first should be true (1.0)");
        assert!((wsum_col.value(0) - 5555.5555).abs() < 1e-4, "weighted_sum precision lost");
        assert!((wt_col.value(0) - 3333.3333).abs() < 1e-4, "weight_sum precision lost");
    }

    // ─── LAG State JSON Round-Trip ───

    #[test]
    fn test_lag_state_json_roundtrip() {
        let mut lag_map: HashMap<String, Vec<(String, LagEntry)>> = HashMap::new();
        lag_map.insert("octets".to_string(), vec![
            ("router-1".to_string(), LagEntry { values: vec![100, 200, 300], last_seen_epoch: 1000 }),
            ("router-2".to_string(), LagEntry { values: vec![500, 600], last_seen_epoch: 900 }),
        ]);
        lag_map.insert("packets".to_string(), vec![
            ("router-1".to_string(), LagEntry { values: vec![10, 20], last_seen_epoch: 1000 }),
        ]);

        let json = serde_json::to_vec(&lag_map).unwrap();
        let restored: HashMap<String, Vec<(String, LagEntry)>> = serde_json::from_slice(&json).unwrap();

        // Verify structure
        assert_eq!(restored.len(), 2);
        let octets = restored.get("octets").unwrap();
        assert_eq!(octets.len(), 2);

        // Find router-1 and verify values
        let r1 = octets.iter().find(|(k, _)| k == "router-1").unwrap();
        assert_eq!(r1.1.values, vec![100, 200, 300]);
        assert_eq!(r1.1.last_seen_epoch, 1000);
    }

    // ─── GFB Cache JSON Round-Trip ───

    #[test]
    fn test_gfb_cache_json_roundtrip() {
        let mut cache: HashMap<String, (f32, f32, f32)> = HashMap::new();
        cache.insert("aircraft-N123".to_string(), (37.7749, -122.4194, 10668.0));
        cache.insert("aircraft-N456".to_string(), (-33.8688, 151.2093, 0.0));

        let json = serde_json::to_vec(&cache).unwrap();
        let restored: HashMap<String, (f32, f32, f32)> = serde_json::from_slice(&json).unwrap();

        assert_eq!(restored.len(), 2);
        let n123 = restored.get("aircraft-N123").unwrap();
        assert!((n123.0 - 37.7749).abs() < 0.001);
        assert!((n123.1 - (-122.4194)).abs() < 0.001);
        assert!((n123.2 - 10668.0).abs() < 0.1);
    }

    // ─── Checkpoint Metadata Round-Trip ───

    #[test]
    fn test_checkpoint_meta_roundtrip() {
        let meta = CheckpointMeta {
            pipeline: "ipfix-metrics".to_string(),
            timestamp: "2026-03-15T09:00:00Z".to_string(),
            tier: "sigterm".to_string(),
            kafka_offsets: vec![(0, 12345), (1, 67890), (2, 11111)],
            kafka_topic_offsets: vec![("t.a".to_string(), 0, 12345), ("t.b".to_string(), 0, 555)],
            kafka_topic_watermarks: vec![("t.a".to_string(), 0, 1779477000), ("t.b".to_string(), 0, 1779390000)],
            lag_state_path: Some("sigterm/lag-20260315T090000.json".to_string()),
            gfb_cache_path: Some("sigterm/gfb-cache-20260315T090000.json".to_string()),
            window_state_path: Some("sigterm/windows-20260315T090000.mfb.gz".to_string()),
            window_group_count: Some(5000),
            shutdown_cause: Some("sigterm".to_string()),
            shutdown_trigger: Some("rollout_restart".to_string()),
            event_time_watermark: Some(1779477000),
            emitted_state_path: Some("sigterm/emitted-20260315T090000.json".to_string()),
            shared_state_path: Some("sigterm/shared-state-20260315T090000.json".to_string()),
            window_extras_path: Some("sigterm/window-extras-20260315T090000.json".to_string()),
        };

        let json = serde_json::to_vec(&meta).unwrap();
        let restored: CheckpointMeta = serde_json::from_slice(&json).unwrap();

        assert_eq!(restored.pipeline, "ipfix-metrics");
        assert_eq!(restored.tier, "sigterm");
        assert_eq!(restored.kafka_offsets.len(), 3);
        assert_eq!(restored.kafka_offsets[0], (0, 12345));
        assert_eq!(restored.kafka_topic_offsets[1], ("t.b".to_string(), 0, 555));
        assert_eq!(restored.kafka_topic_watermarks[1], ("t.b".to_string(), 0, 1779390000));
        assert_eq!(restored.window_group_count, Some(5000));
    }

    #[test]
    fn test_checkpoint_meta_without_topic_offsets_still_parses() {
        // Checkpoints written before kafka_topic_offsets existed.
        let json = br#"{"pipeline":"p","timestamp":"t","tier":"boundary",
            "kafka_offsets":[[0,882239063]],"lag_state_path":null,"gfb_cache_path":null,
            "window_state_path":null,"window_group_count":null}"#;
        let meta: CheckpointMeta = serde_json::from_slice(json).unwrap();
        assert_eq!(meta.kafka_offsets, vec![(0, 882239063)]);
        assert!(meta.kafka_topic_offsets.is_empty());
    }
}

