//! Checkpoint recovery — loads state from GCS on startup.
//!
//! On startup, the recovery manager:
//! 1. Reads `latest.json` to find the most recent checkpoint
//! 2. Checks checkpoint age (skips if older than `max_age_hours`)
//! 3. Loads LAG state → `LagState::restore()`
//! 4. Loads GFB position cache
//! 5. If Tier 2 (SIGTERM): loads window MFB → rebuilds accumulated state
//! 6. Returns Kafka offsets for consumer seek

use anyhow::{Context, Result};
use arrow::array::*;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{info, warn, debug};

use crate::engine::aggregator::{
    ColumnAccumulator, GroupAccumulator, GroupKey,
};
use crate::engine::window::{SharedWindowStore, WindowKey};
use crate::sink::gcs_writer::GcsWriter;
use crate::state::checkpoint::{CheckpointMeta, EmittedWindow, LatestPointer, TopicOffset, WindowGroupExtras};
use crate::transform::lag::LagEntry;

/// Result of a successful checkpoint recovery.
pub struct RecoveredState {
    /// Per lag_key: Vec of (entity_key, LagEntry) to restore.
    pub lag_snapshots: HashMap<String, Vec<(String, LagEntry)>>,
    /// GFB position cache: entity_key → (lon, lat, alt).
    pub gfb_cache: HashMap<String, (f32, f32, f32)>,
    /// Legacy: primary-topic partition → last processed offset. Only used
    /// when `kafka_topic_offsets` is empty (checkpoint from an older image).
    pub kafka_offsets: Vec<(i32, i64)>,
    /// (topic, partition, last processed offset) for every source.
    pub kafka_topic_offsets: Vec<TopicOffset>,
    /// Whether window state was restored (Tier 2 only).
    pub windows_restored: bool,
    /// Checkpoint tier that was loaded.
    pub tier: String,
    /// Shutdown cause from the checkpoint that triggered this recovery (e.g. "sigterm").
    pub shutdown_cause: Option<String>,
    /// Shutdown trigger from the checkpoint (e.g. "rollout_restart", "gke_maintenance").
    pub shutdown_trigger: Option<String>,
    /// Wall-clock time the checkpoint was written.
    pub checkpoint_timestamp: chrono::DateTime<chrono::Utc>,
    /// Min event-time watermark (epoch seconds) across all partitions at checkpoint time.
    /// None for legacy checkpoints → treated as stale (seek to End).
    pub event_time_watermark: Option<i64>,
    /// Per-source watermarks `(topic, partition, epoch)` (CPENG-1372); empty
    /// for checkpoints written before the field existed.
    pub kafka_topic_watermarks: Vec<TopicOffset>,
    /// GCS path to the window MFB shard (Tier 2 only). Used for deferred window restoration
    /// after build_executor has created the SharedWindowStore.
    pub window_state_path: Option<String>,
    /// GCS path to the emitted-key list (key_watermark jobs only). Restored
    /// right after the window state.
    pub emitted_state_path: Option<String>,
    /// GCS path to the shared slot/direct state snapshot (pipelines with slot or
    /// direct state stages only). Restored right after build_executor.
    pub shared_state_path: Option<String>,
    /// GCS path to the window-group state the window MFB can't hold (text
    /// Last/First, Mid, COUNT DISTINCT). Applied right after the window state.
    pub window_extras_path: Option<String>,
}

/// Attempt to recover state from a GCS checkpoint.
///
/// Returns `None` if no valid checkpoint exists or it's too old.
pub async fn try_recover(
    gcs_writer: &GcsWriter,
    gcs_base: &str,
    max_age_hours: u64,
    shared_window_store: Option<&Arc<SharedWindowStore>>,
) -> Result<Option<RecoveredState>> {
    // 1. Read latest pointer
    let latest_path = format!("{}/latest.json", gcs_base);
    let latest_bytes = match gcs_writer.read_bytes(&latest_path).await {
        Ok(bytes) => bytes,
        Err(e) => {
            debug!(error = %e, "No checkpoint found — cold start");
            return Ok(None);
        }
    };

    let latest: LatestPointer = serde_json::from_slice(&latest_bytes)
        .context("Failed to parse latest.json")?;

    // 2. Check age
    let checkpoint_timestamp = chrono::DateTime::parse_from_rfc3339(&latest.timestamp)
        .map(|t| t.with_timezone(&chrono::Utc))
        .unwrap_or_else(|_| chrono::Utc::now());
    {
        let age = chrono::Utc::now() - checkpoint_timestamp;
        let age_hours = age.num_hours() as u64;
        if age_hours >= max_age_hours {
            info!(
                age_hours,
                max_age_hours,
                "Checkpoint too old — ignoring (cold start)"
            );
            return Ok(None);
        }
        info!(
            tier = %latest.tier,
            age_minutes = age.num_minutes(),
            "Found valid checkpoint"
        );
    }

    // 3. Read checkpoint metadata
    let meta_bytes = gcs_writer.read_bytes(&latest.meta_path).await
        .context("Failed to read checkpoint metadata")?;
    let meta: CheckpointMeta = serde_json::from_slice(&meta_bytes)
        .context("Failed to parse checkpoint metadata")?;

    // 4. Load LAG state
    let lag_snapshots: HashMap<String, Vec<(String, LagEntry)>> =
        if let Some(ref lag_path) = meta.lag_state_path {
            let lag_bytes = gcs_writer.read_bytes(lag_path).await
                .context("Failed to read LAG checkpoint")?;
            let snapshots: HashMap<String, Vec<(String, LagEntry)>> =
                serde_json::from_slice(&lag_bytes)
                    .context("Failed to deserialize LAG state")?;
            info!(
                lag_keys = snapshots.values().map(|v| v.len()).sum::<usize>(),
                "LAG state loaded from checkpoint"
            );
            snapshots
        } else {
            HashMap::new()
        };

    // 5. Load GFB position cache
    let gfb_cache: HashMap<String, (f32, f32, f32)> =
        if let Some(ref gfb_path) = meta.gfb_cache_path {
            match gcs_writer.read_bytes(gfb_path).await {
                Ok(bytes) => {
                    let cache: HashMap<String, (f32, f32, f32)> =
                        serde_json::from_slice(&bytes)
                            .context("Failed to deserialize GFB cache")?;
                    info!(entities = cache.len(), "GFB position cache loaded");
                    cache
                }
                Err(e) => {
                    warn!(error = %e, "Failed to load GFB cache — starting fresh");
                    HashMap::new()
                }
            }
        } else {
            HashMap::new()
        };

    // 6. Load window state (Tier 2 only)
    let mut windows_restored = false;
    if let (Some(ref window_path), Some(store)) = (&meta.window_state_path, shared_window_store) {
        match gcs_writer.read_bytes(window_path).await {
            Ok(mfb_bytes) => {
                // Decode MFB and restore into shared window store
                match restore_window_state_from_mfb(&mfb_bytes, store) {
                    Ok(count) => {
                        info!(
                            groups = count,
                            windows = store.open_count(),
                            "Window state restored from MFB checkpoint"
                        );
                        windows_restored = true;
                    }
                    Err(e) => {
                        println!("CRITICAL DECODE ERROR: {:?}", e);
                        warn!(error = %e, "Failed to restore window state — starting fresh");
                    }
                }
            }
            Err(e) => {
                warn!(error = %e, "Failed to load window MFB — starting fresh");
            }
        }
    }

    Ok(Some(RecoveredState {
        lag_snapshots,
        gfb_cache,
        kafka_offsets: meta.kafka_offsets,
        kafka_topic_offsets: meta.kafka_topic_offsets,
        windows_restored,
        tier: meta.tier,
        shutdown_cause: meta.shutdown_cause,
        shutdown_trigger: meta.shutdown_trigger,
        checkpoint_timestamp,
        event_time_watermark: meta.event_time_watermark,
        kafka_topic_watermarks: meta.kafka_topic_watermarks,
        window_state_path: meta.window_state_path,
        emitted_state_path: meta.emitted_state_path,
        shared_state_path: meta.shared_state_path,
        window_extras_path: meta.window_extras_path,
    }))
}

/// Restore window state from MFB bytes into a SharedWindowStore.
///
/// Reads the columnar checkpoint format and rebuilds GroupKey → GroupAccumulator
/// entries in the appropriate windows.
fn restore_window_state_from_mfb(
    mfb_bytes: &[u8],
    store: &SharedWindowStore,
) -> Result<usize> {
    // Decode MFB to Arrow RecordBatch
    let batch = crate::sink::flex_encoder::decode_mfb_to_batch(mfb_bytes)
        .context("Failed to decode checkpoint MFB")?;

    let n_rows = batch.num_rows();
    if n_rows == 0 {
        return Ok(0);
    }

    // Extract metadata columns
    // (SHD2 format natively preserves Int64)
    let win_starts = batch.column(0).as_any().downcast_ref::<Int64Array>()
        .context("_win_start column missing or wrong type")?;
    let win_ends = batch.column(1).as_any().downcast_ref::<Int64Array>()
        .context("_win_end column missing or wrong type")?;

    // Extract group keys safely handling MFB Dictionary encoding
    let group_keys: Vec<String> = if let Some(arr) = batch.column(2).as_any().downcast_ref::<StringArray>() {
        arr.iter().map(|s| s.unwrap_or("").to_string()).collect()
    } else if let Some(dict_arr) = batch.column(2).as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt16Type>>() {
        let values = dict_arr.values().as_any().downcast_ref::<StringArray>()
            .context("_group_key dictionary values are not strings")?;
        dict_arr.keys().iter().map(|opt_k| {
            if let Some(k) = opt_k {
                values.value(k as usize).to_string()
            } else {
                "".to_string()
            }
        }).collect()
    } else if let Some(dict_arr) = batch.column(2).as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>() {
        let values = dict_arr.values().as_any().downcast_ref::<StringArray>()
            .context("_group_key dictionary values are not strings")?;
        dict_arr.keys().iter().map(|opt_k| {
            if let Some(k) = opt_k {
                values.value(k as usize).to_string()
            } else {
                "".to_string()
            }
        }).collect()
    } else {
        anyhow::bail!("_group_key column missing or wrong type (expected StringArray or DictionaryArray)");
    };

    let record_counts = batch.column(3).as_any().downcast_ref::<Int64Array>()
        .context("_record_count column missing or wrong type")?;

    // Determine n_aggs from remaining columns
    let remaining_cols = batch.num_columns() - 4;
    const FIELDS_PER_ACC: usize = 9;
    let n_aggs = remaining_cols / FIELDS_PER_ACC;

    // Pre-downcast accumulator columns
    let acc_cols: Vec<&Float64Array> = (4..batch.num_columns())
        .map(|i| batch.column(i).as_any().downcast_ref::<Float64Array>()
            .expect("accumulator column should be Float64"))
        .collect();

    let mut restored = 0usize;

    for row in 0..n_rows {
        let wk = WindowKey::new(win_starts.value(row), win_ends.value(row));
        let compact = group_keys[row].clone();
        let key = GroupKey::from_compact(compact);
        let record_count = record_counts.value(row) as u64;

        // Rebuild accumulators
        let mut acc = GroupAccumulator::new(n_aggs);
        acc.record_count = record_count;
        for i in 0..n_aggs {
            let base = i * FIELDS_PER_ACC;
            acc.columns[i] = ColumnAccumulator {
                sum: acc_cols[base + 0].value(row),
                count: acc_cols[base + 1].value(row) as u64,
                min: acc_cols[base + 2].value(row),
                max: acc_cols[base + 3].value(row),
                first: acc_cols[base + 4].value(row),
                last: acc_cols[base + 5].value(row),
                has_first: acc_cols[base + 6].value(row) > 0.5,
                weighted_sum: acc_cols[base + 7].value(row),
                weight_sum: acc_cols[base + 8].value(row),
                // Mid, COUNT DISTINCT and text Last/First state is not in the
                // MFB; it comes from the window-extras sidecar, applied right
                // after this (restore_window_extras, CPENG-1281).
                mid: 0.0,
                best_mid_distance: i64::MAX,
                distinct_values: None,
            };
        }

        // Insert into shared window store
        if let Some(window_state) = store.get_or_create_window(wk) {
            window_state.groups.insert(key, acc);
            restored += 1;
        }
    }

    Ok(restored)
}

/// Restore window state from a GCS MFB path into a SharedWindowStore.
/// Called after build_executor has created the store, using the path from RecoveredState.
pub async fn restore_window_state(
    gcs_writer: &GcsWriter,
    window_state_path: &str,
    store: &Arc<SharedWindowStore>,
) -> Result<usize> {
    let mfb_bytes = gcs_writer.read_bytes(window_state_path).await
        .context("Failed to read window state MFB from GCS")?;
    let count = restore_window_state_from_mfb(&mfb_bytes, store)
        .context("Failed to restore window state from MFB")?;
    info!(groups = count, windows = store.open_count(), "Window state restored from checkpoint");
    Ok(count)
}

/// Re-mark the groups each window had already emitted early (key_watermark
/// per-key closing) before the restart, so their late rows are dropped again
/// instead of producing a second, partial row. Only key_watermark jobs write
/// this file, so this never runs for other jobs.
pub async fn restore_emitted_state(
    gcs_writer: &GcsWriter,
    emitted_state_path: &str,
    store: &Arc<SharedWindowStore>,
) -> Result<usize> {
    let bytes = gcs_writer.read_bytes(emitted_state_path).await
        .context("Failed to read emitted keys from GCS")?;
    let count = restore_emitted_from_json(&bytes, store)?;
    info!(keys = count, "Emitted keys restored from checkpoint");
    Ok(count)
}

/// Load the shared slot/direct state snapshot into the freshly built maps, skipping
/// entries already older than `ttl_secs` (0 = keep all). Without this, every restart
/// empties the maps and state-enriched fields stay NULL until each key reports again.
pub async fn restore_shared_state(
    gcs_writer: &GcsWriter,
    shared_state_path: &str,
    slot: &crate::state::shared_state::SlotMap,
    direct: &crate::state::shared_state::DirectMap,
    ttl_secs: u64,
) -> Result<(usize, usize)> {
    let bytes = gcs_writer.read_bytes(shared_state_path).await
        .context("Failed to read shared state from GCS")?;
    let snapshot: crate::state::shared_state::SharedStateSnapshot = serde_json::from_slice(&bytes)
        .context("Failed to parse shared state")?;
    let (n_slot, n_direct) = snapshot.restore_into(slot, direct, ttl_secs);
    info!(slot_keys = n_slot, direct_keys = n_direct, bytes = bytes.len(), "Shared state restored from checkpoint");
    Ok((n_slot, n_direct))
}

/// Put back the window-group state the MFB can't hold — text Last/First values
/// (e.g. source_type), Mid and COUNT DISTINCT sets — into the groups restored by
/// `restore_window_state`. Without it, rows from restored windows had those
/// columns NULL / reset after every restart (CPENG-1281).
pub async fn restore_window_extras(
    gcs_writer: &GcsWriter,
    window_extras_path: &str,
    store: &Arc<SharedWindowStore>,
) -> Result<usize> {
    let bytes = gcs_writer.read_bytes(window_extras_path).await
        .context("Failed to read window extras from GCS")?;
    let count = restore_window_extras_from_json(&bytes, store)?;
    info!(groups = count, bytes = bytes.len(), "Window extras restored from checkpoint (text Last/First, Mid, COUNT DISTINCT)");
    Ok(count)
}

fn restore_window_extras_from_json(bytes: &[u8], store: &SharedWindowStore) -> Result<usize> {
    let groups: Vec<WindowGroupExtras> = serde_json::from_slice(bytes)
        .context("Failed to parse window extras")?;
    let mut restored = 0usize;
    for g in groups {
        let Some(window) = store.get_or_create_window(WindowKey::new(g.start, g.end)) else { continue };
        let Some(mut acc) = window.groups.get_mut(&GroupKey::from_compact(g.key)) else { continue };
        for a in g.aggs {
            if a.i >= acc.columns.len() {
                continue;
            }
            if let Some(s) = a.s {
                if a.i < acc.string_columns.len() {
                    acc.string_columns[a.i] = Some(s);
                }
            }
            if let Some((mid, dist)) = a.mid {
                acc.columns[a.i].mid = mid;
                acc.columns[a.i].best_mid_distance = dist;
            }
            if let Some(values) = a.distinct {
                acc.columns[a.i].distinct_values = Some(Box::new(values.into_iter().collect()));
            }
        }
        restored += 1;
    }
    Ok(restored)
}

fn restore_emitted_from_json(bytes: &[u8], store: &SharedWindowStore) -> Result<usize> {
    let windows: Vec<EmittedWindow> = serde_json::from_slice(bytes)
        .context("Failed to parse emitted keys")?;
    let mut restored = 0usize;
    for w in windows {
        // None = window already flushed; nothing left to protect.
        if let Some(state) = store.get_or_create_window(WindowKey::new(w.start, w.end)) {
            restored += w.keys.len();
            state.mark_emitted(w.keys);
        }
    }
    Ok(restored)
}

/// Normalise a checkpoint `event_time_watermark` to epoch **seconds**.
///
/// The watermark is stored in whatever unit the source produced: seconds for L1
/// pipelines, milliseconds for L2 (`kafka_source.rs` builds the batch epoch from
/// `timestamp_ms`). `release-1.6.0` normalised at the write site; that conversion
/// was dropped when batch construction moved into the source, so checkpoints on
/// disk today hold raw milliseconds despite `CheckpointMeta`'s field having
/// documented seconds.
///
/// Normalising on read rather than on write keeps checkpoints written by older
/// engines readable, so the staleness guard behaves correctly across an upgrade
/// instead of only after the first new checkpoint lands.
///
/// The 1e12 threshold is unambiguous for any realistic timestamp: as seconds it is
/// the year 33658, as milliseconds it is 2001. Anything above it is milliseconds.
pub fn normalize_watermark_to_secs(watermark: i64) -> i64 {
    if watermark > 1_000_000_000_000 {
        watermark / 1000
    } else {
        watermark
    }
}

/// Normalise an epoch to milliseconds. Counterpart of [`normalize_watermark_to_secs`]
/// using the same 1e12 threshold: Kafka sources set the batch epoch in milliseconds,
/// other sources in seconds.
pub fn normalize_epoch_to_ms(epoch: i64) -> i64 {
    if epoch > 1_000_000_000_000 {
        epoch
    } else {
        epoch.saturating_mul(1000)
    }
}

/// Split recovered checkpoint offsets into one seek list per Kafka topic.
///
/// `source_topics` lists the topic of every active source, primary first.
/// Topics left out of the result fall back to their startup_mode.
///
/// - New checkpoints carry `(topic, partition, offset)` and map directly.
///   A topic used by more than one source is skipped: its offsets can't be
///   told apart.
/// - Older checkpoints only have `(partition, offset)`. For a single-topic
///   job these are the primary's offsets, as before. For a union job every
///   topic wrote over the same "partition 0", so the value belongs to an
///   unknown topic. Seeking any consumer to it would read the wrong range, so
///   they're ignored and the first restart after the upgrade behaves as it
///   did before.
pub fn offsets_by_topic(
    topic_offsets: &[TopicOffset],
    legacy_offsets: &[(i32, i64)],
    source_topics: &[&str],
) -> HashMap<String, Vec<(i32, i64)>> {
    let mut out: HashMap<String, Vec<(i32, i64)>> = HashMap::new();
    if topic_offsets.is_empty() {
        match source_topics {
            [primary] if !legacy_offsets.is_empty() => {
                out.insert(primary.to_string(), legacy_offsets.to_vec());
            }
            [_, _, ..] if !legacy_offsets.is_empty() => {
                warn!(
                    sources = source_topics.len(),
                    "Checkpoint has only partition-keyed offsets (written by an older image) — \
                     ambiguous for a union job, ignoring them; consumers use startup_mode"
                );
            }
            _ => {}
        }
        return out;
    }
    for topic in source_topics {
        if source_topics.iter().filter(|t| *t == topic).count() > 1 {
            warn!(topic, "Topic is read by more than one source — not restoring its checkpoint offsets");
            continue;
        }
        let offsets: Vec<(i32, i64)> = topic_offsets.iter()
            .filter(|(t, _, _)| t == topic)
            .map(|(_, p, o)| (*p, *o))
            .collect();
        if !offsets.is_empty() {
            out.insert(topic.to_string(), offsets);
        }
    }
    out
}

/// Per-source restart staleness (CPENG-1372).
///
/// For each latest-offset source `(topic, max_replay_seconds)`, drop the
/// checkpoint offset of every partition whose own watermark is older than that
/// source's `max_replay_seconds`, so its consumer seeks to End
/// (`seek_to_offsets` seeks partitions missing from the list to End; a topic
/// with no partitions left is removed and falls back to its startup_mode).
/// Fresh partitions, and all partitions of earliest-offset sources, keep their
/// offsets. A partition with an offset but no watermark counts as stale.
///
/// Without this, recovery used one job-wide watermark, and on 2026-11-23 a
/// source stalled for 25.6 h replayed its whole backlog into windows already
/// written because the job's other sources were fresh.
///
/// Returns the dropped `(topic, partition, lag_secs)`.
pub fn drop_stale_partitions(
    by_topic: &mut HashMap<String, Vec<(i32, i64)>>,
    topic_watermarks: &[TopicOffset],
    latest_sources: &[(&str, u64)],
    now_secs: i64,
) -> Vec<(String, i32, u64)> {
    let watermarks: HashMap<(&str, i32), i64> = topic_watermarks
        .iter()
        .map(|(t, p, w)| ((t.as_str(), *p), *w))
        .collect();
    let mut dropped = Vec::new();
    for &(topic, max_replay_seconds) in latest_sources {
        let Some(offsets) = by_topic.get_mut(topic) else { continue };
        offsets.retain(|&(partition, _)| {
            let lag = match watermarks.get(&(topic, partition)) {
                Some(&wm) => (now_secs - normalize_watermark_to_secs(wm)).max(0) as u64,
                None => u64::MAX,
            };
            if lag > max_replay_seconds {
                dropped.push((topic.to_string(), partition, lag));
                false
            } else {
                true
            }
        });
        if offsets.is_empty() {
            by_topic.remove(topic);
        }
    }
    dropped
}

#[cfg(test)]
mod drop_stale_partitions_tests {
    use super::drop_stale_partitions;
    use std::collections::HashMap;

    const NOW: i64 = 1_795_000_000;

    fn offsets(entries: &[(&str, i32, i64)]) -> HashMap<String, Vec<(i32, i64)>> {
        let mut m: HashMap<String, Vec<(i32, i64)>> = HashMap::new();
        for (t, p, o) in entries {
            m.entry(t.to_string()).or_default().push((*p, *o));
        }
        m
    }

    fn wm(t: &str, p: i32, w: i64) -> (String, i32, i64) { (t.to_string(), p, w) }

    #[test]
    fn one_stalled_source_among_fresh_ones_seeks_to_end_alone() {
        // The 2026-11-23 case: one source of a union job stalled 25.6 h, the others fresh.
        let mut by_topic = offsets(&[("fresh_a", 0, 10), ("stalled", 0, 20), ("fresh_b", 0, 30)]);
        let wms = [wm("fresh_a", 0, NOW - 30), wm("stalled", 0, NOW - 92_160), wm("fresh_b", 0, NOW - 45)];
        let dropped = drop_stale_partitions(
            &mut by_topic, &wms, &[("fresh_a", 300), ("stalled", 300), ("fresh_b", 300)], NOW);
        assert_eq!(dropped, vec![("stalled".to_string(), 0, 92_160)]);
        assert!(!by_topic.contains_key("stalled"));
        assert_eq!(by_topic["fresh_a"], vec![(0, 10)]);
        assert_eq!(by_topic["fresh_b"], vec![(0, 30)]);
    }

    #[test]
    fn all_fresh_keeps_everything() {
        let mut by_topic = offsets(&[("a", 0, 1), ("a", 1, 2), ("b", 0, 3)]);
        let wms = [wm("a", 0, NOW - 10), wm("a", 1, NOW - 299), wm("b", 0, NOW)];
        assert!(drop_stale_partitions(&mut by_topic, &wms, &[("a", 300), ("b", 300)], NOW).is_empty());
        assert_eq!(by_topic["a"].len(), 2);
    }

    #[test]
    fn only_the_stale_partition_of_a_topic_is_dropped() {
        let mut by_topic = offsets(&[("a", 0, 1), ("a", 1, 2)]);
        let wms = [wm("a", 0, NOW - 10), wm("a", 1, NOW - 600)];
        let dropped = drop_stale_partitions(&mut by_topic, &wms, &[("a", 300)], NOW);
        assert_eq!(dropped, vec![("a".to_string(), 1, 600)]);
        assert_eq!(by_topic["a"], vec![(0, 1)]);
    }

    #[test]
    fn earliest_offset_sources_are_never_dropped() {
        // "b" is not in latest_sources (earliest-offset): completeness first.
        let mut by_topic = offsets(&[("a", 0, 1), ("b", 0, 2)]);
        let wms = [wm("a", 0, NOW - 10), wm("b", 0, NOW - 86_400)];
        assert!(drop_stale_partitions(&mut by_topic, &wms, &[("a", 300)], NOW).is_empty());
        assert_eq!(by_topic["b"], vec![(0, 2)]);
    }

    #[test]
    fn per_source_max_replay_is_used() {
        let mut by_topic = offsets(&[("a", 0, 1), ("b", 0, 2)]);
        let wms = [wm("a", 0, NOW - 900), wm("b", 0, NOW - 900)];
        let dropped = drop_stale_partitions(&mut by_topic, &wms, &[("a", 3_600), ("b", 300)], NOW);
        assert_eq!(dropped, vec![("b".to_string(), 0, 900)]);
        assert!(by_topic.contains_key("a"));
    }

    #[test]
    fn millisecond_watermarks_are_normalised() {
        let mut by_topic = offsets(&[("a", 0, 1), ("b", 0, 2)]);
        let wms = [wm("a", 0, (NOW - 10) * 1000), wm("b", 0, (NOW - 1_000) * 1000)];
        let dropped = drop_stale_partitions(&mut by_topic, &wms, &[("a", 300), ("b", 300)], NOW);
        assert_eq!(dropped, vec![("b".to_string(), 0, 1_000)]);
    }

    #[test]
    fn partition_without_watermark_is_stale() {
        let mut by_topic = offsets(&[("a", 0, 1)]);
        let dropped = drop_stale_partitions(&mut by_topic, &[], &[("a", 300)], NOW);
        assert_eq!(dropped, vec![("a".to_string(), 0, u64::MAX)]);
        assert!(by_topic.is_empty());
    }
}

#[cfg(test)]
mod offsets_by_topic_tests {
    use super::offsets_by_topic;

    fn t(topic: &str, p: i32, o: i64) -> (String, i32, i64) { (topic.to_string(), p, o) }

    #[test]
    fn each_topic_gets_only_its_own_offsets() {
        // Three single-partition topics, all on partition 0.
        let got = offsets_by_topic(
            &[t("a", 0, 100), t("b", 0, 21_025_065_709), t("c", 0, 62_047_667)],
            &[(0, 100)],
            &["a", "b", "c"],
        );
        assert_eq!(got["a"], vec![(0, 100)]);
        assert_eq!(got["b"], vec![(0, 21_025_065_709)]);
        assert_eq!(got["c"], vec![(0, 62_047_667)]);
    }

    #[test]
    fn topics_not_in_config_are_ignored_and_missing_ones_absent() {
        let got = offsets_by_topic(&[t("a", 0, 1), t("gone", 0, 2)], &[], &["a", "new"]);
        assert_eq!(got.len(), 1);
        assert_eq!(got["a"], vec![(0, 1)]);
    }

    #[test]
    fn legacy_offsets_still_used_for_single_topic_jobs() {
        let got = offsets_by_topic(&[], &[(0, 5), (1, 6)], &["a"]);
        assert_eq!(got["a"], vec![(0, 5), (1, 6)]);
    }

    #[test]
    fn legacy_offsets_ignored_for_union_jobs() {
        assert!(offsets_by_topic(&[], &[(0, 11_791_987_749)], &["a", "b"]).is_empty());
    }

    #[test]
    fn duplicate_topic_is_not_restored() {
        let got = offsets_by_topic(&[t("a", 0, 1), t("b", 0, 2)], &[], &["a", "b", "a"]);
        assert!(!got.contains_key("a"));
        assert_eq!(got["b"], vec![(0, 2)]);
    }
}

#[cfg(test)]
mod watermark_unit_tests {
    use super::normalize_watermark_to_secs;

    #[test]
    fn milliseconds_are_converted() {
        // 2026-09-21T19:15:40.759Z as millis — the shape actually found in a live
        // boundary checkpoint written by this engine.
        assert_eq!(normalize_watermark_to_secs(1_789_912_540_759), 1_789_912_540);
    }

    #[test]
    fn seconds_pass_through() {
        assert_eq!(normalize_watermark_to_secs(1_789_912_540), 1_789_912_540);
    }

    #[test]
    fn unnormalised_millis_would_defeat_the_guard() {
        // Regression guard for the bug this helper exists to prevent: comparing a
        // millisecond watermark against a second-based `now` yields a negative
        // difference that clamps to 0 — "perfectly fresh" — so a stale checkpoint
        // would always be replayed and the guard would silently do nothing.
        let now_secs: i64 = 1_789_912_600;
        let wm_millis: i64 = 1_789_800_000_000; // ~31h stale in real terms
        assert_eq!((now_secs - wm_millis).max(0), 0, "raw comparison must look 'fresh'");
        let lag = now_secs - normalize_watermark_to_secs(wm_millis);
        assert!(lag > 100_000, "normalised comparison must expose the staleness, got {lag}");
    }
}

#[cfg(test)]
mod restart_merge_tests {
    use super::*;
    use crate::config::pipeline::AggregationSpec;
    use crate::engine::aggregator::AggPlan;
    use crate::engine::window::WindowAssigner;
    use crate::state::checkpoint::serialize_window_state_to_mfb;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::atomic::Ordering;

    fn batch(keys: &[&str], octets: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, true),
            Field::new("octets", DataType::Int64, true),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(Int64Array::from(octets.to_vec())),
            Arc::new(Int64Array::from(vec![1000i64; keys.len()])),
        ]).unwrap()
    }

    /// After a restart, a restored group must merge with new rows for the same
    /// key, and a group emitted early before the restart must stay emitted.
    #[test]
    fn restored_groups_merge_and_emitted_groups_stay_emitted() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(&["grp".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(60);

        // Before the restart: A and B accumulate, A is emitted early.
        let before = SharedWindowStore::new(90, 3, 1, 300);
        plan.accumulate_batch_shared(&batch(&["A", "B"], &[1, 10]), &[0], &[1], Some(2), &assigner, &before, 0);
        let windows = before.snapshot_windows();
        let state = &windows[0].1;
        let a_key = state.groups.iter().find(|e| e.key().compact_str().starts_with('A'))
            .map(|e| e.key().clone()).unwrap();
        state.take_groups(&[a_key]);

        let mfb = serialize_window_state_to_mfb(&windows, 1).unwrap();
        let emitted: Vec<EmittedWindow> = windows.iter()
            .map(|(wk, st)| EmittedWindow { start: wk.start, end: wk.end, keys: st.emitted_keys() })
            .collect();
        let emitted_json = serde_json::to_vec(&emitted).unwrap();

        // After the restart: restore both, then late rows for A and B arrive.
        let after = SharedWindowStore::new(90, 3, 1, 300);
        assert_eq!(restore_window_state_from_mfb(&mfb, &after).unwrap(), 1);
        assert_eq!(restore_emitted_from_json(&emitted_json, &after).unwrap(), 1);
        plan.accumulate_batch_shared(&batch(&["A", "B"], &[2, 20]), &[0], &[1], Some(2), &assigner, &after, 0);

        let windows = after.snapshot_windows();
        let state = &windows[0].1;
        assert_eq!(state.groups.len(), 1, "only B: restored B merged, A dropped as late");
        let b = state.groups.iter().next().unwrap();
        assert!(b.key().compact_str().starts_with('B'));
        assert_eq!(b.value().columns[0].sum, 30.0, "restored 10 + new 20");
        assert_eq!(state.late_drops.load(Ordering::Relaxed), 1);
    }

    /// Text Last/First, Mid and COUNT DISTINCT state survives a restart through
    /// the window-extras sidecar; without it they came back NULL / empty
    /// (CPENG-1281: NULL source_type on every restart).
    #[test]
    fn window_extras_round_trip() {
        use crate::state::checkpoint::collect_window_extras;
        let before = SharedWindowStore::new(90, 3, 2, 300);
        let w = before.get_or_create_window(WindowKey::new(0, 60)).unwrap();
        let mut acc = GroupAccumulator::new(2);
        acc.record_count = 3;
        acc.columns[0].sum = 42.0;
        acc.string_columns[0] = Some("smac".to_string());
        acc.columns[1].mid = 12.5;
        acc.columns[1].best_mid_distance = 7;
        acc.columns[1].distinct_values = Some(Box::new(["a".to_string(), "b".to_string()].into_iter().collect()));
        w.groups.insert(GroupKey::from_compact("T1".to_string()), acc);
        // A group with nothing the MFB can't hold is not written to the sidecar.
        w.groups.insert(GroupKey::from_compact("T2".to_string()), GroupAccumulator::new(2));

        let windows = before.snapshot_windows();
        let mfb = serialize_window_state_to_mfb(&windows, 1).unwrap();
        let extras = collect_window_extras(&windows);
        assert_eq!(extras.len(), 1, "only T1 has extra state");
        let json = serde_json::to_vec(&extras).unwrap();

        let after = SharedWindowStore::new(90, 3, 2, 300);
        assert_eq!(restore_window_state_from_mfb(&mfb, &after).unwrap(), 2);
        assert_eq!(restore_window_extras_from_json(&json, &after).unwrap(), 1);

        let windows = after.snapshot_windows();
        let g = windows[0].1.groups.get(&GroupKey::from_compact("T1".to_string())).unwrap();
        assert_eq!(g.columns[0].sum, 42.0, "numeric state from the MFB");
        assert_eq!(g.string_columns[0].as_deref(), Some("smac"), "text Last/First restored");
        assert_eq!(g.columns[1].mid, 12.5, "Mid restored");
        assert_eq!(g.columns[1].best_mid_distance, 7);
        assert_eq!(g.columns[1].distinct_values.as_ref().map(|d| d.len()), Some(2), "COUNT DISTINCT set restored");
    }

    fn batch_null_ndr(keys: &[&str], octets: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, true),
            Field::new("ndr", DataType::Utf8, true),
            Field::new("octets", DataType::Int64, true),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(StringArray::from(vec![None::<&str>; keys.len()])),
            Arc::new(Int64Array::from(octets.to_vec())),
            Arc::new(Int64Array::from(vec![1000i64; keys.len()])),
        ]).unwrap()
    }

    /// Same as above with a NULL group-by segment (bsid_ndr is often NULL):
    /// the emitted key and the restored group must still match live keys.
    #[test]
    fn null_group_segment_survives_restart() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(&["grp".to_string(), "ndr".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(60);

        let before = SharedWindowStore::new(90, 3, 1, 300);
        plan.accumulate_batch_shared(&batch_null_ndr(&["A", "B"], &[1, 10]), &[0, 1], &[2], Some(3), &assigner, &before, 0);
        let windows = before.snapshot_windows();
        let state = &windows[0].1;
        let a_key = state.groups.iter().find(|e| e.key().compact_str().starts_with('A'))
            .map(|e| e.key().clone()).unwrap();
        state.take_groups(&[a_key]);

        let mfb = serialize_window_state_to_mfb(&windows, 2).unwrap();
        let emitted: Vec<EmittedWindow> = windows.iter()
            .map(|(wk, st)| EmittedWindow { start: wk.start, end: wk.end, keys: st.emitted_keys() })
            .collect();
        let emitted_json = serde_json::to_vec(&emitted).unwrap();

        let after = SharedWindowStore::new(90, 3, 1, 300);
        assert_eq!(restore_window_state_from_mfb(&mfb, &after).unwrap(), 1);
        assert_eq!(restore_emitted_from_json(&emitted_json, &after).unwrap(), 1);
        plan.accumulate_batch_shared(&batch_null_ndr(&["A", "B"], &[2, 20]), &[0, 1], &[2], Some(3), &assigner, &after, 0);

        let windows = after.snapshot_windows();
        let state = &windows[0].1;
        let keys: Vec<String> = state.groups.iter().map(|e| format!("{:?}", e.key().compact_str())).collect();
        assert_eq!(state.groups.len(), 1, "only B expected, got {:?}", keys);
        let b = state.groups.iter().next().unwrap();
        assert!(b.key().compact_str().starts_with('B'));
        assert_eq!(b.value().columns[0].sum, 30.0, "restored 10 + new 20");
        assert_eq!(state.late_drops.load(Ordering::Relaxed), 1, "late row for emitted (A, NULL) must be dropped");
    }
}
