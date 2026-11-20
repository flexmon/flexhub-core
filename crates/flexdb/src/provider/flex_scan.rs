//! Shared utilities for FlexDB scan operations.
//!
//! Extracts common patterns from GFB, MFB, and H3F providers:
//! - Streaming file discovery (timestamp-prefix fast path, full listing slow path)
//! - Streaming file → ShardEntry conversion
//! - Schema projection
//! - PlanProperties construction
//! - Epoch pruning of ShardEntry lists

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::error::Result as DFResult;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{Partitioning, PlanProperties};
use datafusion::prelude::Expr;

/// Parse a TTL string like "1h", "24h", "30m", "7d", "3600s" into seconds.
pub fn parse_ttl(ttl: &str) -> Option<u64> {
    let ttl = ttl.trim();
    if ttl.is_empty() { return None; }
    let (num_str, unit) = ttl.split_at(ttl.len() - 1);
    let num: u64 = num_str.parse().ok()?;
    match unit {
        "d" => Some(num * 86400),
        "h" => Some(num * 3600),
        "m" => Some(num * 60),
        "s" => Some(num),
        _ => ttl.parse().ok(), // bare seconds
    }
}

use crate::catalog::manifest::ShardEntry;
use crate::storage::FlexStore;

use super::epoch_pruning::{self, EpochRange};


// ═══════════════════════════════════════════════════════════
// Streaming file discovery
// ═══════════════════════════════════════════════════════════

/// Discover streaming shard files and convert them to `ShardEntry` objects.
///
/// Three strategies (selected automatically):
/// 1. **Timestamp-prefix** (fastest): when epoch range + file prefix are known,
///    compute exact timestamps and list by narrow prefix.
/// 2. **Pre-supplied file list**: when `existing_files` is non-empty (test scenarios).
/// 3. **Full directory listing** (slowest): list all shard files (`file_extension`, from the
///    manifest pattern: `.shd3`, `.shd4`, `.shard`), filter by prefix.
///
/// Returns new `ShardEntry` objects for discovered files that aren't already in
/// `existing_shards`. Caller is responsible for merging with static manifest shards.
pub async fn discover_streaming_shards(
    store: &FlexStore,
    data_dir: &str,
    file_prefixes: &[String],
    existing_files: &[String],
    format_label: &str,
    file_extension: &str,
    start_timestamp: u64,
    epoch_interval: u64,
    epoch_range: Option<&EpochRange>,
    // Default scan window (seconds) when the query has no epoch filter. Sized from
    // the manifest retention TTL so dimension/lookup tables scan their full retained
    // history by default. None ⇒ the legacy 5-minute default.
    default_window_secs: Option<u64>,
    existing_shards: &[ShardEntry],
) -> DFResult<Vec<ShardEntry>> {
    // ─── Streaming shard resolution ───
    // Shard filenames are fully deterministic: {prefix}{unix_ts}.{ext}
    // Compute them directly from epoch math — zero GCS I/O.
    // The shard pipeline gracefully skips 404s for epochs not yet flushed.
    //
    // Multi-source union: `file_prefixes` may hold more than one prefix (each
    // possibly subfolder-qualified). All sources share ONE reconstruction grid
    // (`start_timestamp` + `epoch_interval`); we fan out filename construction
    // across every prefix and concatenate. This stays zero-I/O (still pure epoch
    // math, just N filenames per epoch instead of one).

    let files: Vec<String> = if !file_prefixes.is_empty() {
        // Determine the epoch range to scan (shared across all sources).
        let effective_range = if let Some(range) = epoch_range {
            range.clone()
        } else {
            // Default window = the retention TTL (falls back to 5 minutes), so a
            // bare query over a dimension/lookup table scans its whole retained
            // history — required for newest-per-key views to see every entity, not
            // just the last few minutes. Capped at 10_000 epochs to stay within the
            // forward filename cap below (a larger back-window would otherwise push
            // `capped_max` before NOW and drop the most recent epochs).
            let now_ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let win_secs = default_window_secs.unwrap_or(300);
            let time_based_epochs = if epoch_interval > 0 { win_secs / epoch_interval } else { 5 };
            let default_window_epochs = time_based_epochs.max(7).min(10_000);
            let now_epoch = if epoch_interval > 0 && now_ts >= start_timestamp {
                (now_ts - start_timestamp) / epoch_interval
            } else {
                0
            };
            EpochRange {
                min_epoch: now_epoch.saturating_sub(default_window_epochs),
                max_epoch: now_epoch,
            }
        };

        let capped_max = effective_range.max_epoch.min(effective_range.min_epoch + 10_000);
        let t0 = std::time::Instant::now();

        // ─── Deterministic filename construction (zero I/O) ───
        // FlexStream writes shards as: {prefix}{unix_ts}.{ext}
        // NOTE: The `prefix` here (derived from catalog) already includes the
        // trailing 'w' or suffix — and, for multi-source manifests, its subfolder.
        // We compute all candidate filenames directly from the epoch range for
        // every prefix. Missing files (not yet flushed, or belonging to whichever
        // feed is silent this window) are handled gracefully by the shard
        // pipeline's 404 skip logic (shard_pipeline.rs).
        let mut all_files: Vec<String> = Vec::new();
        for prefix in file_prefixes {
            let existing: Vec<String> = (effective_range.min_epoch..=capped_max)
                .map(|e| {
                    let ts = start_timestamp + e * epoch_interval;
                    format!("{}{}.{}", prefix, ts, file_extension)
                })
                .collect();
            if let Some(first) = existing.first() {
                tracing::info!(
                    "  {} source data_dir='{}', file_prefix='{}', {} filenames, first_file='{}'",
                    format_label, data_dir, prefix, existing.len(), first,
                );
            }
            all_files.extend(existing);
        }

        tracing::info!(
            "{} deterministic shard resolution: {} filenames across {} source(s) computed in {}μs (epoch range [{}, {}]{})",
            format_label, all_files.len(), file_prefixes.len(), t0.elapsed().as_micros(),
            effective_range.min_epoch, effective_range.max_epoch,
            if epoch_range.is_none() { " [default window]" } else { "" },
        );
        all_files
    } else if !existing_files.is_empty() {
        existing_files.to_vec()
    } else {
        tracing::warn!(
            "Streaming {}: no file_prefix — cannot resolve shard filenames",
            format_label,
        );
        return Ok(Vec::new());
    };

    // ─── Convert files → ShardEntry (skip duplicates) ───
    let mut new_shards = Vec::new();
    for f in files {
        if existing_shards.iter().any(|s| s.file == f) {
            continue;
        }

        let file_ts = epoch_pruning::extract_timestamp_from_streaming_file(&f).unwrap_or(0);
        let shard_epoch = if epoch_interval > 0 && file_ts >= start_timestamp {
            (file_ts - start_timestamp) / epoch_interval
        } else {
            0
        };

        new_shards.push(ShardEntry {
            file: f,
            epochs: [shard_epoch, shard_epoch],
            epoch_count: 1,
            byte_size: 0,
            row_offset: 0,
        });
    }

    Ok(new_shards)
}


/// Discover a streaming manifest's live files as `ShardEntry` objects, any format.
///
/// Wraps [`discover_streaming_shards`] with the manifest's timing contract:
/// files hold `live.shardEpochs` epochs (default 1) of `effective_epoch_interval()`
/// seconds each. Discovery works on the epoch grid, so with multi-epoch files
/// its range is widened back by one file (a query starting mid-file still needs
/// the file that covers it) and the candidates go through [`multi_epoch_shards`].
pub async fn discover_live_shards(
    manifest: &crate::catalog::manifest::FlexManifest,
    store: &FlexStore,
    data_dir: &str,
    file_prefixes: &[String],
    existing_files: &[String],
    format_label: &str,
    filters: &[Expr],
    existing_shards: &[ShardEntry],
) -> DFResult<Vec<ShardEntry>> {
    let start_timestamp = manifest.start_timestamp.unwrap_or(0);
    let epoch_interval = manifest.effective_epoch_interval();
    let epoch_range = epoch_pruning::extract_epoch_range(filters, start_timestamp, epoch_interval);
    // Derive extension from the first live pattern (multi-source aware; all
    // sources share one extension).
    let file_extension = manifest.live.as_ref()
        .and_then(|l| l.first_pattern())
        .and_then(|p| p.rsplit('.').next().map(|s| s.to_string()))
        .unwrap_or_else(|| "shd3".to_string());
    // Default (no-filter) scan window = the LIVE retention TTL, so
    // lookup/dimension tables scan their full retained live history. The live
    // TTL (not merged): shards are resolved by the live filename pattern, so a
    // merged-sized window would just generate 404s for shards it can't read.
    let default_window_secs = manifest.live.as_ref()
        .and_then(|l| l.ttl.as_deref())
        .and_then(parse_ttl);

    let shard_epochs = manifest.live_shard_epochs();
    let discover_range = epoch_range.as_ref().map(|r| EpochRange {
        min_epoch: r.min_epoch.saturating_sub(shard_epochs - 1),
        max_epoch: r.max_epoch,
    });

    let new_shards = discover_streaming_shards(
        store, data_dir, file_prefixes, existing_files, format_label, &file_extension,
        start_timestamp, epoch_interval,
        discover_range.as_ref(), default_window_secs, existing_shards,
    ).await?;
    Ok(if shard_epochs > 1 {
        multi_epoch_shards(new_shards, start_timestamp, epoch_interval, shard_epochs, manifest.live_shard_interval())
    } else {
        new_shards
    })
}

/// Turn per-epoch streaming candidates into multi-epoch shard entries.
///
/// Discovery emits one candidate per epoch on the `epoch_interval` grid, each
/// covering a single epoch. A writer producing `shard_epochs` epochs per file
/// only writes the candidates on the shard grid (file timestamp divisible by the
/// shard interval); keep those, and mark each as covering its `shard_epochs`
/// epochs so the reader emits one batch per epoch with the right `_epoch`.
pub fn multi_epoch_shards(
    shards: Vec<ShardEntry>,
    start_timestamp: u64,
    epoch_interval: u64,
    shard_epochs: u64,
    shard_interval: u64,
) -> Vec<ShardEntry> {
    let interval = shard_interval.max(1);
    shards
        .into_iter()
        .filter(|s| (start_timestamp + s.epochs[0] * epoch_interval) % interval == 0)
        .map(|mut s| {
            s.epochs = [s.epochs[0], s.epochs[0] + shard_epochs - 1];
            s.epoch_count = shard_epochs;
            s
        })
        .collect()
}

/// Entities in one file of `epoch_count` epochs, from its loaded columns.
///
/// Columns hold `epoch_count × N` rows (epoch-major), or `N` for a per-entity
/// column; a column missing from the file loads empty. The longest column over
/// `epoch_count` is `N` either way.
pub fn shard_entity_count(
    lens: impl IntoIterator<Item = usize>,
    epoch_count: usize,
) -> usize {
    lens.into_iter().max().unwrap_or(0) / epoch_count.max(1)
}


// ═══════════════════════════════════════════════════════════
// Schema projection & PlanProperties
// ═══════════════════════════════════════════════════════════

/// Project the schema by the given column indices, or return the full schema.
pub fn project_schema(
    schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
) -> DFResult<SchemaRef> {
    if let Some(proj) = projection {
        Ok(Arc::new(schema.project(proj).map_err(|e| {
            datafusion::error::DataFusionError::ArrowError(e, None)
        })?))
    } else {
        Ok(schema.clone())
    }
}

/// Build standard PlanProperties for a single-partition, incremental, bounded scan.
pub fn scan_plan_properties(schema: SchemaRef) -> PlanProperties {
    PlanProperties::new(
        EquivalenceProperties::new(schema),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}


// ═══════════════════════════════════════════════════════════
// Epoch pruning helpers
// ═══════════════════════════════════════════════════════════

/// Extract epoch range from filters, then prune shards. Returns the pruned list.
/// Logs the pruning result with the given format label.
pub fn prune_shards_with_filters(
    shards: Vec<ShardEntry>,
    filters: &[Expr],
    start_timestamp: u64,
    epoch_interval: u64,
    format_label: &str,
    is_streaming: bool,
) -> Vec<ShardEntry> {
    let epoch_range = epoch_pruning::extract_epoch_range(filters, start_timestamp, epoch_interval);

    if let Some(ref range) = epoch_range {
        let pruned = epoch_pruning::prune_shards(&shards, range);
        tracing::info!(
            "{} shard pruning: {}/{} shards match epoch range [{}, {}]",
            format_label, pruned.len(), shards.len(), range.min_epoch, range.max_epoch
        );
        pruned
    } else {
        if is_streaming {
            tracing::info!("Streaming {}: no epoch filter, scanning all {} files", format_label, shards.len());
        }
        shards
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::epoch_pruning::EpochRange;
    use crate::storage::FlexStore;

    #[test]
    fn test_parse_ttl_units() {
        assert_eq!(parse_ttl("1h"), Some(3600));
        assert_eq!(parse_ttl("30m"), Some(1800));
        assert_eq!(parse_ttl("7d"), Some(7 * 86400));
        assert_eq!(parse_ttl("3600s"), Some(3600));
        assert_eq!(parse_ttl(""), None);
    }

    // Multi-source union: two subfolder-qualified prefixes must fan out over the
    // SAME reconstruction grid, producing one filename per (prefix, epoch). When an
    // epoch_range is supplied the resolution is pure epoch math — the store is never
    // touched, so a local FlexStore suffices and no GCS I/O happens (zero-I/O invariant).
    #[tokio::test]
    async fn test_discover_multi_prefix_fans_out_subfolder_qualified() {
        let store = FlexStore::from_uri("/tmp").unwrap();
        let start_ts = 1_700_000_000u64;
        let interval = 60u64;
        let prefixes = vec!["src-a/level1-w".to_string(), "src-b/level1-w".to_string()];
        let range = EpochRange { min_epoch: 0, max_epoch: 2 };

        let shards = discover_streaming_shards(
            &store, "parent", &prefixes, &[], "MFB", "shd3",
            start_ts, interval, Some(&range), None, &[],
        ).await.unwrap();

        // 2 prefixes × 3 epochs (0,1,2) = 6 reconstructed shard entries.
        assert_eq!(shards.len(), 6, "two sources over 3 epochs → 6 filenames");

        let files: Vec<&str> = shards.iter().map(|s| s.file.as_str()).collect();
        // Epoch 0 → ts = start_ts; both sources present.
        assert!(files.contains(&"src-a/level1-w1700000000.shd3"), "got {:?}", files);
        assert!(files.contains(&"src-b/level1-w1700000000.shd3"), "got {:?}", files);
        // Epoch 2 → ts = start_ts + 120; both sources present.
        assert!(files.contains(&"src-a/level1-w1700000120.shd3"), "got {:?}", files);
        assert!(files.contains(&"src-b/level1-w1700000120.shd3"), "got {:?}", files);

        // Every reconstructed file is subfolder-qualified against the parent data_dir.
        assert!(
            files.iter().all(|f| f.starts_with("src-a/") || f.starts_with("src-b/")),
            "all files should be subfolder-qualified: {:?}", files
        );
    }

    // Regression: a single prefix reconstructs exactly as before the union feature —
    // one filename per epoch, no subfolder unless the prefix carries one.
    #[tokio::test]
    async fn test_discover_single_prefix_unchanged() {
        let store = FlexStore::from_uri("/tmp").unwrap();
        let start_ts = 1_700_000_000u64;
        let interval = 60u64;
        let prefixes = vec!["solo-w".to_string()];
        let range = EpochRange { min_epoch: 0, max_epoch: 1 };

        let shards = discover_streaming_shards(
            &store, "", &prefixes, &[], "MFB", "shd3",
            start_ts, interval, Some(&range), None, &[],
        ).await.unwrap();

        assert_eq!(shards.len(), 2, "one source over 2 epochs → 2 filenames");
        let files: Vec<&str> = shards.iter().map(|s| s.file.as_str()).collect();
        assert!(files.contains(&"solo-w1700000000.shd3"), "got {:?}", files);
        assert!(files.contains(&"solo-w1700000060.shd3"), "got {:?}", files);
    }

    // No prefixes and no pre-supplied files → nothing resolved; no panic, no I/O.
    #[tokio::test]
    async fn test_discover_no_prefix_returns_empty() {
        let store = FlexStore::from_uri("/tmp").unwrap();
        let range = EpochRange { min_epoch: 0, max_epoch: 5 };
        let shards = discover_streaming_shards(
            &store, "", &[], &[], "MFB", "shd3",
            1_700_000_000, 60, Some(&range), None, &[],
        ).await.unwrap();
        assert!(shards.is_empty());
    }

    fn candidate(epoch: u64) -> ShardEntry {
        ShardEntry { file: format!("geo-w{}.shd3", epoch), epochs: [epoch, epoch], epoch_count: 1, byte_size: 0, row_offset: 0 }
    }

    /// 60 s files of six 10 s epochs: of the per-epoch candidates, only the
    /// shard-aligned ones are files, and each covers six epochs.
    #[test]
    fn multi_epoch_shards_keeps_aligned_files_with_full_epoch_span() {
        let start = 0u64;
        // Epochs 179081022..=179081035 on a 10 s grid → timestamps 1790810220..=1790810350.
        let candidates: Vec<ShardEntry> = (179_081_022..=179_081_035).map(candidate).collect();
        let shards = multi_epoch_shards(candidates, start, 10, 6, 60);
        let spans: Vec<[u64; 2]> = shards.iter().map(|s| s.epochs).collect();
        assert_eq!(spans, vec![[179_081_022, 179_081_027], [179_081_028, 179_081_033], [179_081_034, 179_081_039]]);
        assert!(shards.iter().all(|s| s.epoch_count == 6));
    }

    #[test]
    fn multi_epoch_shards_single_file() {
        let shards = multi_epoch_shards((179_081_022..=179_081_027).map(candidate).collect(), 0, 10, 6, 60);
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0].epochs, [179_081_022, 179_081_027]);
    }

    #[test]
    fn shard_entity_count_uses_longest_column() {
        // 6 epochs × 4 entities; a column missing from the file loads empty.
        assert_eq!(shard_entity_count([24, 0, 24], 6), 4);
        assert_eq!(shard_entity_count([24], 1), 24);
        assert_eq!(shard_entity_count([], 6), 0);
    }

    fn live_manifest(format: &str, live: &str) -> crate::catalog::manifest::FlexManifest {
        serde_json::from_str(&format!(r#"{{"format": "{}", "live": {}}}"#, format, live)).unwrap()
    }

    /// Every format's streaming discovery expands `shardEpochs`: the files on
    /// the 60 s grid each cover six 10 s epochs.
    #[tokio::test]
    async fn discover_live_shards_expands_multi_epoch_files_for_every_format() {
        let store = FlexStore::from_uri("/tmp").unwrap();
        let files: Vec<String> = (0..12).map(|i| format!("t-w{}.shd4", 1_791_663_300 + i * 10)).collect();
        for format in ["gfb-streaming", "mfb-streaming", "h3flex-streaming", "dgflex-streaming"] {
            let m = live_manifest(format, r#"{"epochInterval": 10, "shardEpochs": 6, "shardInterval": 60, "filePattern": "t-w{window_start}.shd4"}"#);
            let shards = discover_live_shards(&m, &store, "", &[], &files, format, &[], &[]).await.unwrap();
            let got: Vec<(&str, [u64; 2], u64)> = shards.iter().map(|s| (s.file.as_str(), s.epochs, s.epoch_count)).collect();
            assert_eq!(got, vec![
                ("t-w1791663300.shd4", [179_166_330, 179_166_335], 6),
                ("t-w1791663360.shd4", [179_166_336, 179_166_341], 6),
            ], "{}", format);
        }
    }

    /// Legacy manifest (`shardEpochs` without `shardInterval`): `epochInterval`
    /// is the file length, so the same files get the same epochs.
    #[tokio::test]
    async fn discover_live_shards_legacy_epoch_interval_is_file_length() {
        let store = FlexStore::from_uri("/tmp").unwrap();
        let files: Vec<String> = (0..12).map(|i| format!("t-w{}.shd4", 1_791_663_300 + i * 10)).collect();
        let m = live_manifest("mfb-streaming", r#"{"epochInterval": 60, "shardEpochs": 6}"#);
        let shards = discover_live_shards(&m, &store, "", &[], &files, "MFB", &[], &[]).await.unwrap();
        let spans: Vec<[u64; 2]> = shards.iter().map(|s| s.epochs).collect();
        assert_eq!(spans, vec![[179_166_330, 179_166_335], [179_166_336, 179_166_341]]);
    }

    /// Without `shardEpochs`, one file per epoch, exactly as before.
    #[tokio::test]
    async fn discover_live_shards_single_epoch_unchanged() {
        let store = FlexStore::from_uri("/tmp").unwrap();
        let files = vec!["t-w1700000000.shd3".to_string(), "t-w1700000060.shd3".to_string()];
        let m = live_manifest("mfb-streaming", r#"{"epochInterval": 60}"#);
        let shards = discover_live_shards(&m, &store, "", &[], &files, "MFB", &[], &[]).await.unwrap();
        let got: Vec<([u64; 2], u64)> = shards.iter().map(|s| (s.epochs, s.epoch_count)).collect();
        assert_eq!(got, vec![([28_333_333, 28_333_333], 1), ([28_333_334, 28_333_334], 1)]);
    }
}
