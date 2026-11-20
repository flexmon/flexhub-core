//! Epoch-based shard pruning for time-partition-aware queries.
//!
//! Extracts `_epoch`, `_epoch_start`, and `_epoch_end` filter bounds from
//! DataFusion expressions and prunes shards whose epoch ranges don't overlap
//! the requested range.

use datafusion::prelude::Expr;
use datafusion::logical_expr::Operator;
use datafusion::common::ScalarValue;

use crate::catalog::manifest::ShardEntry;

/// Extracted epoch range from query filters.
#[derive(Debug, Clone)]
pub struct EpochRange {
    pub min_epoch: u64,
    pub max_epoch: u64,
}

/// Extract epoch range bounds from DataFusion filter expressions.
///
/// Recognises these patterns:
///   - `_epoch >= X` / `_epoch BETWEEN X AND Y`
///   - `_epoch_start >= T` (converts timestamp → epoch index)
///   - `_epoch_end <= T`   (converts timestamp → epoch index)
pub fn extract_epoch_range(
    filters: &[Expr],
    start_timestamp: u64,
    epoch_interval: u64,
) -> Option<EpochRange> {
    let mut min_epoch: Option<u64> = None;
    let mut max_epoch: Option<u64> = None;

    for expr in filters {
        extract_bounds_recursive(expr, &mut min_epoch, &mut max_epoch, start_timestamp, epoch_interval);
    }

    if min_epoch.is_some() || max_epoch.is_some() {
        Some(EpochRange {
            min_epoch: min_epoch.unwrap_or(0),
            max_epoch: max_epoch.unwrap_or(u64::MAX),
        })
    } else {
        None
    }
}

fn extract_bounds_recursive(
    expr: &Expr,
    min_epoch: &mut Option<u64>,
    max_epoch: &mut Option<u64>,
    start_timestamp: u64,
    epoch_interval: u64,
) {
    match expr {
        // AND: recurse into both sides
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            extract_bounds_recursive(&binary.left, min_epoch, max_epoch, start_timestamp, epoch_interval);
            extract_bounds_recursive(&binary.right, min_epoch, max_epoch, start_timestamp, epoch_interval);
        }

        // ── _epoch filters (direct epoch index) ──

        // _epoch >= X or _epoch > X
        Expr::BinaryExpr(binary)
            if (binary.op == Operator::GtEq || binary.op == Operator::Gt)
                && is_col(&binary.left, "_epoch") =>
        {
            if let Some(val) = scalar_to_u64(&binary.right) {
                let bound = if binary.op == Operator::Gt { val + 1 } else { val };
                *min_epoch = Some(min_epoch.map_or(bound, |cur| cur.max(bound)));
            }
        }

        // X <= _epoch or X < _epoch  (reversed operands)
        Expr::BinaryExpr(binary)
            if (binary.op == Operator::LtEq || binary.op == Operator::Lt)
                && is_col(&binary.right, "_epoch") =>
        {
            if let Some(val) = scalar_to_u64(&binary.left) {
                let bound = if binary.op == Operator::Lt { val + 1 } else { val };
                *min_epoch = Some(min_epoch.map_or(bound, |cur| cur.max(bound)));
            }
        }

        // _epoch <= Y or _epoch < Y
        Expr::BinaryExpr(binary)
            if (binary.op == Operator::LtEq || binary.op == Operator::Lt)
                && is_col(&binary.left, "_epoch") =>
        {
            if let Some(val) = scalar_to_u64(&binary.right) {
                let bound = if binary.op == Operator::Lt { val.saturating_sub(1) } else { val };
                *max_epoch = Some(max_epoch.map_or(bound, |cur| cur.min(bound)));
            }
        }

        // Y >= _epoch or Y > _epoch  (reversed operands)
        Expr::BinaryExpr(binary)
            if (binary.op == Operator::GtEq || binary.op == Operator::Gt)
                && is_col(&binary.right, "_epoch") =>
        {
            if let Some(val) = scalar_to_u64(&binary.left) {
                let bound = if binary.op == Operator::Gt { val.saturating_sub(1) } else { val };
                *max_epoch = Some(max_epoch.map_or(bound, |cur| cur.min(bound)));
            }
        }

        // _epoch = X  (exact match)
        Expr::BinaryExpr(binary)
            if binary.op == Operator::Eq && is_col(&binary.left, "_epoch") =>
        {
            if let Some(val) = scalar_to_u64(&binary.right) {
                *min_epoch = Some(min_epoch.map_or(val, |cur| cur.max(val)));
                *max_epoch = Some(max_epoch.map_or(val, |cur| cur.min(val)));
            }
        }

        // BETWEEN on _epoch
        Expr::Between(between) if is_col(&between.expr, "_epoch") && !between.negated => {
            if let Some(lo) = scalar_to_u64(&between.low) {
                *min_epoch = Some(min_epoch.map_or(lo, |cur| cur.max(lo)));
            }
            if let Some(hi) = scalar_to_u64(&between.high) {
                *max_epoch = Some(max_epoch.map_or(hi, |cur| cur.min(hi)));
            }
        }

        // ── _epoch_start filters (timestamp → epoch index) ──
        // _epoch_start >= T  →  min_epoch = (T - start_timestamp) / epoch_interval
        Expr::BinaryExpr(binary)
            if (binary.op == Operator::GtEq || binary.op == Operator::Gt)
                && is_col(&binary.left, "_epoch_start") =>
        {
            if let Some(ts) = scalar_to_u64(&binary.right) {
                if ts >= start_timestamp && epoch_interval > 0 {
                    let epoch = (ts - start_timestamp) / epoch_interval;
                    let bound = if binary.op == Operator::Gt { epoch + 1 } else { epoch };
                    *min_epoch = Some(min_epoch.map_or(bound, |cur| cur.max(bound)));
                }
            }
        }

        // _epoch_start = T
        Expr::BinaryExpr(binary)
            if binary.op == Operator::Eq && is_col(&binary.left, "_epoch_start") =>
        {
            if let Some(ts) = scalar_to_u64(&binary.right) {
                if ts >= start_timestamp && epoch_interval > 0 {
                    let epoch = (ts - start_timestamp) / epoch_interval;
                    *min_epoch = Some(min_epoch.map_or(epoch, |cur| cur.max(epoch)));
                    *max_epoch = Some(max_epoch.map_or(epoch, |cur| cur.min(epoch)));
                }
            }
        }

        // ── _epoch_end filters (timestamp → epoch index) ──
        // _epoch_end <= T  →  max_epoch = (T - start_timestamp) / epoch_interval - 1
        Expr::BinaryExpr(binary)
            if (binary.op == Operator::LtEq || binary.op == Operator::Lt)
                && is_col(&binary.left, "_epoch_end") =>
        {
            if let Some(ts) = scalar_to_u64(&binary.right) {
                if ts > start_timestamp && epoch_interval > 0 {
                    // _epoch_end = start_ts + (epoch+1) * interval
                    // So epoch = (ts - start_ts) / interval - 1
                    let epoch = if binary.op == Operator::Lt {
                        (ts - start_timestamp) / epoch_interval
                    } else {
                        (ts - start_timestamp) / epoch_interval
                    };
                    let bound = epoch.saturating_sub(1);
                    *max_epoch = Some(max_epoch.map_or(bound, |cur| cur.min(bound)));
                }
            }
        }

        _ => {}
    }
}

/// Check if an expression is a column reference to the given name.
fn is_col(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Column(col) if col.name() == name)
}

/// Try to extract a u64 value from a scalar literal expression.
/// Handles integer, float, and Timestamp(Second) values (from date string casts).
fn scalar_to_u64(expr: &Expr) -> Option<u64> {
    match expr {
        Expr::Literal(scalar) => match scalar {
            ScalarValue::UInt32(Some(v)) => Some(*v as u64),
            ScalarValue::UInt64(Some(v)) => Some(*v),
            ScalarValue::Int32(Some(v)) if *v >= 0 => Some(*v as u64),
            ScalarValue::Int64(Some(v)) if *v >= 0 => Some(*v as u64),
            ScalarValue::Float64(Some(v)) if *v >= 0.0 => Some(*v as u64),
            ScalarValue::TimestampSecond(Some(v), _) if *v >= 0 => Some(*v as u64),
            ScalarValue::TimestampMillisecond(Some(v), _) if *v >= 0 => Some((*v / 1000) as u64),
            ScalarValue::TimestampMicrosecond(Some(v), _) if *v >= 0 => Some((*v / 1_000_000) as u64),
            ScalarValue::TimestampNanosecond(Some(v), _) if *v >= 0 => Some((*v / 1_000_000_000) as u64),
            _ => None,
        },
        // Handle CAST('2026-03-08 00:00:00' AS TIMESTAMP) expressions
        Expr::Cast(cast) => scalar_to_u64(&cast.expr),
        _ => None,
    }
}

/// Prune shards to only those whose epoch range overlaps [min_epoch, max_epoch].
pub fn prune_shards(shards: &[ShardEntry], range: &EpochRange) -> Vec<ShardEntry> {
    shards
        .iter()
        .filter(|s| s.epochs[0] <= range.max_epoch && s.epochs[1] >= range.min_epoch)
        .cloned()
        .collect()
}

/// Prune streaming MFB files based on epoch range.
///
/// Streaming files embed timestamps in filenames:
///   - `*-wXXXXXXXXXX-*.mfb.gz`  (unix timestamp with `w` prefix)
///   - `*-YYYY-MM-DD-HH-mm-*.mfb.gz` (human-readable date)
///
/// Converts file timestamps to epoch indices and filters to matching range.
pub fn prune_streaming_files(
    files: &[String],
    range: &EpochRange,
    start_timestamp: u64,
    epoch_interval: u64,
) -> Vec<String> {
    if epoch_interval == 0 {
        return files.to_vec();
    }

    files
        .iter()
        .filter(|f| {
            match extract_timestamp_from_filename(f) {
                Some(ts) => {
                    // Convert file timestamp to epoch index relative to dataset start
                    let file_epoch = if ts >= start_timestamp {
                        (ts - start_timestamp) / epoch_interval
                    } else {
                        0
                    };
                    // File covers a single epoch window
                    file_epoch >= range.min_epoch && file_epoch <= range.max_epoch
                }
                None => true, // Can't parse timestamp — include file (safe default)
            }
        })
        .cloned()
        .collect()
}

/// Generate candidate streaming shard filenames for a given epoch range.
///
/// Instead of listing all files in GCS and then pruning, this function
/// **computes** the expected filenames directly from the timestamp range.
/// FlexStream writes shards with deterministic filenames:
///   - Partitioned: `{prefix}p{part:04}-w{unix_ts}-s{shard:04}.{ext}`
///   - Merged:      `{prefix}w{unix_ts}-s{shard:04}.{ext}`
///
/// The caller should then probe these filenames with HEAD requests to verify
/// existence (much faster than listing thousands of objects).
///
/// # Arguments
/// - `file_prefix`: e.g. `"level2-ipfix-usage-metrics-us-"` (includes trailing `-`)
/// - `range`: epoch range extracted from SQL filters
/// - `start_timestamp`: dataset epoch 0 timestamp (unix seconds)
/// - `epoch_interval`: seconds per epoch (e.g., 60)
/// - `extension`: file extension (e.g., `"shard"`)
/// - `max_partitions`: max partition IDs to probe (0 = merged mode, no partition prefix)
/// - `max_shard_ids`: max shard IDs per epoch/partition to probe
pub fn generate_streaming_filenames(
    file_prefix: &str,
    range: &EpochRange,
    start_timestamp: u64,
    epoch_interval: u64,
    extension: &str,
    max_partitions: u32,
    max_shard_ids: u32,
) -> Vec<String> {
    if epoch_interval == 0 {
        return Vec::new();
    }

    let mut filenames = Vec::new();
    let min_epoch = range.min_epoch;
    let max_epoch = range.max_epoch.min(min_epoch + 10_000); // Safety cap

    for epoch in min_epoch..=max_epoch {
        let unix_ts = start_timestamp + epoch * epoch_interval;

        if max_partitions == 0 {
            // Merged mode: {prefix}w{unix_ts}-s{shard:04}.{ext}
            for s in 0..max_shard_ids {
                filenames.push(format!("{}w{}-s{:04}.{}", file_prefix, unix_ts, s, extension));
            }
        } else {
            // Partitioned mode: {prefix}p{:04}-w{unix_ts}-s{:04}.{ext}
            for p in 0..max_partitions {
                for s in 0..max_shard_ids {
                    filenames.push(format!(
                        "{}p{:04}-w{}-s{:04}.{}",
                        file_prefix, p, unix_ts, s, extension
                    ));
                }
            }
        }
    }

    filenames
}

/// Convert an epoch range back to absolute unix timestamp range.
///
/// Returns `(min_ts, max_ts)` — the absolute timestamps bounding the epoch range.
pub fn epoch_range_to_timestamps(
    range: &EpochRange,
    start_timestamp: u64,
    epoch_interval: u64,
) -> (u64, u64) {
    let min_ts = start_timestamp + range.min_epoch * epoch_interval;
    let max_ts = start_timestamp + range.max_epoch * epoch_interval + epoch_interval;
    (min_ts, max_ts)
}

/// Extract unix timestamp from a streaming MFB filename (public API).
pub fn extract_timestamp_from_streaming_file(filename: &str) -> Option<u64> {
    extract_timestamp_from_filename(filename)
}

/// Extract unix timestamp from a streaming MFB filename.
///
/// Handles two patterns:
///   1. `...-w1773421740-s0000.mfb.gz` → 1773421740
///   2. `...-2026-03-13-17-14-p0000.mfb.gz` → parsed to unix timestamp
fn extract_timestamp_from_filename(filename: &str) -> Option<u64> {
    let basename = filename.rsplit('/').next().unwrap_or(filename);

    // Pattern 1: Unix timestamp with 'w' prefix (e.g. "w1773421740" or "w1773421740.shard")
    for part in basename.split('-') {
        if part.starts_with('w') && part.len() >= 8 {
            // Strip any extension before parsing
            let ts_str = part[1..].split('.').next().unwrap_or(&part[1..]);
            if let Ok(ts) = ts_str.parse::<u64>() {
                if ts > 1_000_000_000 {
                    return Some(ts);
                }
            }
        }
    }

    // Pattern 2: YYYY-MM-DD-HH-mm in filename
    // Look for 4-digit year pattern
    let parts: Vec<&str> = basename.split('-').collect();
    for i in 0..parts.len().saturating_sub(4) {
        if parts[i].len() == 4 {
            if let (Ok(year), Ok(month), Ok(day), Ok(hour), Ok(minute)) = (
                parts[i].parse::<i32>(),
                parts.get(i + 1).unwrap_or(&"0").parse::<u32>(),
                parts.get(i + 2).unwrap_or(&"0").parse::<u32>(),
                parts.get(i + 3).unwrap_or(&"0").parse::<u32>(),
                parts.get(i + 4).unwrap_or(&"0").parse::<u32>(),
            ) {
                if (2020..2100).contains(&year) && (1..=12).contains(&month) && (1..=31).contains(&day) {
                    // Simple UTC timestamp calculation (no leap second handling needed)
                    let ts = datetime_to_unix(year, month, day, hour, minute);
                    if let Some(ts) = ts {
                        return Some(ts);
                    }
                }
            }
        }
    }

    None
}

/// Convert date components to Unix timestamp (UTC, no leap seconds).
fn datetime_to_unix(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> Option<u64> {
    // Days from Unix epoch (1970-01-01) to the given date
    let mut days: i64 = 0;
    for y in 1970..year {
        days += if is_leap(y) { 366 } else { 365 };
    }
    let month_days = [0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    for m in 1..month {
        days += month_days[m as usize] as i64;
        if m == 2 && is_leap(year) {
            days += 1;
        }
    }
    days += (day as i64) - 1;

    let secs = days * 86400 + (hour as i64) * 3600 + (minute as i64) * 60;
    if secs >= 0 { Some(secs as u64) } else { None }
}

fn is_leap(y: i32) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::*;

    // ─── Filename Timestamp Extraction ───

    #[test]
    fn test_epoch_pruning_extract_timestamp_w_prefix() {
        // FlexStream standard pattern: name-wTIMESTAMP-sSHARD.mfb.gz
        let ts = extract_timestamp_from_filename(
            "level2-ipfix-usage-metrics-us-w1773546480-s0705.mfb.gz",
        );
        assert_eq!(ts, Some(1773546480));
    }

    #[test]
    fn test_epoch_pruning_extract_timestamp_date_pattern() {
        // Legacy date pattern: name-YYYY-MM-DD-HH-mm-pSHARD.mfb.gz
        let ts = extract_timestamp_from_filename(
            "aircraft_tracks-2026-03-13-17-14-p0000.gfb.gz",
        );
        assert!(ts.is_some());
        let ts = ts.unwrap();
        // 2026-03-13 17:14 UTC = known value
        assert!(ts > 1_700_000_000, "Should be a recent timestamp: {}", ts);
    }

    #[test]
    fn test_epoch_pruning_extract_timestamp_unparseable() {
        // Garbage filename → None
        assert_eq!(extract_timestamp_from_filename("random_file.bin"), None);
        assert_eq!(extract_timestamp_from_filename("base.mfb.gz"), None);
    }

    // ─── Epoch Range Extraction from Filters ───

    #[test]
    fn test_epoch_pruning_extract_range_equality_filter() {
        // WHERE _epoch = 5
        let filter = col("_epoch").eq(lit(5u64));
        let range = extract_epoch_range(&[filter], 1000, 60);

        assert!(range.is_some());
        let r = range.unwrap();
        assert_eq!(r.min_epoch, 5);
        assert_eq!(r.max_epoch, 5);
    }

    #[test]
    fn test_epoch_pruning_extract_range_between_filter() {
        // WHERE _epoch BETWEEN 10 AND 20
        let filter = Expr::Between(datafusion::logical_expr::Between {
            expr: Box::new(col("_epoch")),
            negated: false,
            low: Box::new(lit(10u64)),
            high: Box::new(lit(20u64)),
        });
        let range = extract_epoch_range(&[filter], 0, 60);

        assert!(range.is_some());
        let r = range.unwrap();
        assert_eq!(r.min_epoch, 10);
        assert_eq!(r.max_epoch, 20);
    }

    #[test]
    fn test_epoch_pruning_extract_range_no_filter() {
        // No _epoch filter → None
        let filter = col("some_column").eq(lit("value"));
        let range = extract_epoch_range(&[filter], 0, 60);
        assert!(range.is_none());
    }

    // ─── Streaming File Pruning ───

    #[test]
    fn test_epoch_pruning_prune_streaming_files() {
        // Use realistic timestamps (>1B required by extract_timestamp_from_filename)
        let start_ts: u64 = 1773000000;
        let files = vec![
            format!("data-w{}-s0.mfb.gz", start_ts),          // epoch 0
            format!("data-w{}-s0.mfb.gz", start_ts + 60),     // epoch 1
            format!("data-w{}-s0.mfb.gz", start_ts + 120),    // epoch 2
            format!("data-w{}-s0.mfb.gz", start_ts + 180),    // epoch 3
            format!("data-w{}-s0.mfb.gz", start_ts + 240),    // epoch 4
        ];

        // Query epoch 1..2
        let range = EpochRange { min_epoch: 1, max_epoch: 2 };
        let pruned = prune_streaming_files(&files, &range, start_ts, 60);

        assert_eq!(pruned.len(), 2, "Should match epochs 1 and 2: {:?}", pruned);
        assert!(pruned[0].contains(&format!("w{}", start_ts + 60)));
        assert!(pruned[1].contains(&format!("w{}", start_ts + 120)));
    }

    // ─── Static Shard Pruning ───

    #[test]
    fn test_epoch_pruning_prune_shards() {
        let shards = vec![
            ShardEntry { file: "s0.gz".into(), epochs: [0, 9], epoch_count: 10, byte_size: 0, row_offset: 0 },
            ShardEntry { file: "s1.gz".into(), epochs: [10, 19], epoch_count: 10, byte_size: 0, row_offset: 0 },
            ShardEntry { file: "s2.gz".into(), epochs: [20, 29], epoch_count: 10, byte_size: 0, row_offset: 0 },
            ShardEntry { file: "s3.gz".into(), epochs: [30, 39], epoch_count: 10, byte_size: 0, row_offset: 0 },
        ];

        // Query epoch 15..25 → should match shard 1 (10-19) and shard 2 (20-29)
        let range = EpochRange { min_epoch: 15, max_epoch: 25 };
        let pruned = prune_shards(&shards, &range);

        assert_eq!(pruned.len(), 2, "Should match shards 1 and 2: {:?}", pruned);
        assert_eq!(pruned[0].file, "s1.gz");
        assert_eq!(pruned[1].file, "s2.gz");
    }

    // ─── Computed Filename Generation ───

    #[test]
    fn test_generate_streaming_filenames_merged() {
        // Merged mode (max_partitions=0): {prefix}w{ts}-s{shard}.{ext}
        let range = EpochRange { min_epoch: 0, max_epoch: 2 };
        let filenames = generate_streaming_filenames(
            "ipfix-", &range, 1774000000, 60, "shard", 0, 1,
        );
        assert_eq!(filenames.len(), 3);
        assert_eq!(filenames[0], "ipfix-w1774000000-s0000.shard");
        assert_eq!(filenames[1], "ipfix-w1774000060-s0000.shard");
        assert_eq!(filenames[2], "ipfix-w1774000120-s0000.shard");
    }

    #[test]
    fn test_generate_streaming_filenames_partitioned() {
        // Partitioned mode: {prefix}p{part}-w{ts}-s{shard}.{ext}
        let range = EpochRange { min_epoch: 0, max_epoch: 1 };
        let filenames = generate_streaming_filenames(
            "data-", &range, 1774000000, 60, "shard", 2, 1,
        );
        // 2 epochs × 2 partitions × 1 shard = 4 files
        assert_eq!(filenames.len(), 4);
        assert_eq!(filenames[0], "data-p0000-w1774000000-s0000.shard");
        assert_eq!(filenames[1], "data-p0001-w1774000000-s0000.shard");
        assert_eq!(filenames[2], "data-p0000-w1774000060-s0000.shard");
        assert_eq!(filenames[3], "data-p0001-w1774000060-s0000.shard");
    }

    #[test]
    fn test_generate_streaming_filenames_zero_interval() {
        let range = EpochRange { min_epoch: 0, max_epoch: 5 };
        let filenames = generate_streaming_filenames(
            "test-", &range, 0, 0, "shard", 1, 1,
        );
        assert!(filenames.is_empty(), "Zero interval should produce no filenames");
    }
}
