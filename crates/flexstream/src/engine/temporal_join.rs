//! Temporal (point-in-time) lookup table — parallel to `LookupTable` in `join.rs`.
//!
//! Maintains a per-key time-sorted history of records from a secondary Kafka source,
//! enabling point-in-time joins: for each main-stream row with a target_ts, find the
//! reference record whose record_ts is NEAREST to target_ts (smallest absolute gap),
//! bounded by `max_lag_secs`. Ties prefer at-or-before. With
//! [`TemporalMatchMode::AtOrBefore`] only the latest record at or before target_ts
//! is considered.
//!
//! Memory bound: each key keeps at most `max_history_secs` worth of history (entries
//! older than (newest_ts - max_history_secs) are pruned on every upsert).
//!
//! Concurrency: DashMap with per-key mutex over a sorted Vec<TemporalEntry>. The
//! secondary consumer is a single writer per key in practice (records for a given
//! macaddr arrive in order from one Kafka partition); probes are concurrent reads
//! across the entire main pipeline.

use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Instant;

use std::sync::Mutex;

use arrow::array::{
    Array, ArrayBuilder, ArrayRef, Float64Builder, Int32Builder, Int64Builder, StringArray,
    StringBuilder,
};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use dashmap::DashMap;
use tracing::debug;

use crate::config::pipeline::TemporalMatchMode;
use crate::engine::join::LookupValue;

// ─── Temporal Entry ───

/// A single historical record in the temporal lookup table — column values + the
/// timestamp at which they were valid.
#[derive(Debug, Clone)]
pub struct TemporalEntry {
    /// Column values (in the order of `select` config).
    pub values: Vec<LookupValue>,
    /// Event-time of this record, in seconds. Probes compare it against the row's
    /// target_ts according to the join's [`TemporalMatchMode`].
    pub record_ts: i64,
    /// Wall-clock time the entry was inserted (for staleness tracking only — pruning
    /// is by record_ts, not wall clock).
    pub updated_at: Instant,
}

// ─── Temporal Lookup Table ───

/// Thread-safe time-sorted lookup table.
///
/// Per-key history is stored in a `Mutex<Vec<TemporalEntry>>` sorted ascending by
/// `record_ts`. Each upsert appends and prunes; each probe binary-searches.
///
/// Tuning:
/// - `max_history_secs`: how far back history is retained per key. Set to at least
///   the expected upstream cadence + the longest main-pipeline event-time lag.
/// - `ttl_secs`: wall-clock TTL — keys with no recent upsert get fully evicted (the
///   whole history for that key is dropped). Prevents unbounded growth from churned
///   keys (e.g. terminals that disconnected).
pub struct TemporalLookupTable {
    /// Map from join key → time-sorted history.
    inner: Arc<DashMap<String, Mutex<Vec<TemporalEntry>>>>,
    /// Column names being tracked (in order).
    pub columns: Vec<String>,
    /// Default types supplied at construction time (Utf8 safe fallbacks).
    default_column_types: Vec<DataType>,
    /// Actual Arrow types set once by `set_column_types()` on the first secondary batch.
    actual_column_types: OnceLock<Vec<DataType>>,
    /// Per-key max history retention in seconds (pruning by record_ts).
    pub max_history_secs: i64,
    /// Wall-clock TTL for entire-key eviction (seconds).
    pub ttl_secs: u64,
}

impl TemporalLookupTable {
    /// Create a new temporal lookup table.
    pub fn new(
        columns: Vec<String>,
        column_types: Vec<DataType>,
        max_history_secs: i64,
        ttl_secs: u64,
    ) -> Self {
        Self {
            inner: Arc::new(DashMap::new()),
            columns,
            default_column_types: column_types,
            actual_column_types: OnceLock::new(),
            max_history_secs,
            ttl_secs,
        }
    }

    /// Update column types from actual Arrow schema.
    /// First call wins; later calls are lock-free no-ops.
    pub fn set_column_types(&self, types: Vec<DataType>) {
        let _ = self.actual_column_types.set(types);
    }

    /// Read the current column types (actual if set, else defaults).
    pub fn get_column_types(&self) -> Vec<DataType> {
        self.actual_column_types
            .get()
            .cloned()
            .unwrap_or_else(|| self.default_column_types.clone())
    }

    /// Upsert a record. Appends to the key's history and prunes entries older than
    /// (newest_ts - max_history_secs). If the entry's record_ts is older than what
    /// we'd retain, it's still inserted (probes may want it briefly) but will be
    /// pruned on the next upsert.
    pub fn upsert(&self, key: String, values: Vec<LookupValue>, record_ts: i64) {
        let now = Instant::now();
        let mut entry = self.inner.entry(key).or_insert_with(|| Mutex::new(Vec::with_capacity(8)));
        let mut history = entry.value_mut().lock().unwrap();

        // Insertion point — keep vec sorted ascending by record_ts.
        let pos = history.partition_point(|e| e.record_ts <= record_ts);
        history.insert(pos, TemporalEntry {
            values,
            record_ts,
            updated_at: now,
        });

        // Prune by record_ts (per-key bounded history).
        if let Some(newest) = history.last().map(|e| e.record_ts) {
            let cutoff = newest - self.max_history_secs;
            history.retain(|e| e.record_ts >= cutoff);
        }
    }

    /// Find the entry NEAREST to `target_ts` (by absolute gap) within
    /// `max_lag_secs`. Considers both at-or-before and at-or-after candidates and
    /// picks whichever is closer. Returns None if neither side has an entry within
    /// the lag window.
    ///
    /// Ties (equal absolute gap) prefer the at-or-before entry — slightly more
    /// causally faithful.
    pub fn probe_at(&self, key: &str, target_ts: i64, max_lag_secs: i64) -> Option<TemporalEntry> {
        let entry = self.inner.get(key)?;
        let history = entry.value().lock().unwrap();

        // Split point: first index with record_ts > target_ts.
        let split = history.partition_point(|e| e.record_ts <= target_ts);
        let before = if split > 0 { Some(&history[split - 1]) } else { None };
        let after  = if split < history.len() { Some(&history[split]) } else { None };

        let pick = match (before, after) {
            (Some(b), Some(a)) => {
                let b_gap = target_ts - b.record_ts;
                let a_gap = a.record_ts - target_ts;
                if a_gap < b_gap { a } else { b }
            }
            (Some(b), None) => b,
            (None, Some(a)) => a,
            (None, None)    => return None,
        };
        let gap = (target_ts - pick.record_ts).abs();
        if gap > max_lag_secs {
            return None;
        }
        Some(pick.clone())
    }

    /// Find the latest entry with `record_ts <= target_ts`, if it is within
    /// `max_lag_secs` of target_ts. Entries after target_ts are never returned, so a
    /// too-old before-entry gives None even when a later entry would be in range.
    ///
    /// Among entries sharing the same record_ts the last one upserted wins: `upsert`
    /// places a new entry after any existing ones with an equal timestamp.
    pub fn probe_at_or_before(&self, key: &str, target_ts: i64, max_lag_secs: i64) -> Option<TemporalEntry> {
        let entry = self.inner.get(key)?;
        let history = entry.value().lock().unwrap();

        let split = history.partition_point(|e| e.record_ts <= target_ts);
        let before = history.get(split.checked_sub(1)?)?;
        if target_ts - before.record_ts > max_lag_secs {
            return None;
        }
        Some(before.clone())
    }

    /// Like `probe_at`, but when the entries just before and just after `target_ts`
    /// are both within `max_lag_secs`, the one whose value at `value_idx` equals
    /// `want` wins even if it is farther away. If both or neither match, the nearer
    /// one wins (ties prefer at-or-before), same as `probe_at`. An out-of-range
    /// entry is never picked, matching or not.
    ///
    /// Returns the entry and whether the match overrode the nearer entry.
    pub fn probe_at_preferring(
        &self,
        key: &str,
        target_ts: i64,
        max_lag_secs: i64,
        value_idx: usize,
        want: &str,
    ) -> Option<(TemporalEntry, bool)> {
        let entry = self.inner.get(key)?;
        let history = entry.value().lock().unwrap();

        let split = history.partition_point(|e| e.record_ts <= target_ts);
        let in_range = |e: &&TemporalEntry| (target_ts - e.record_ts).abs() <= max_lag_secs;
        let before = split.checked_sub(1).map(|i| &history[i]).filter(in_range);
        let after = history.get(split).filter(in_range);
        let matches = |e: &TemporalEntry| {
            e.values.get(value_idx).map_or(false, |v| lookup_value_eq_str(v, want))
        };

        let (pick, overridden) = match (before, after) {
            (Some(b), Some(a)) => {
                let after_nearer = a.record_ts - target_ts < target_ts - b.record_ts;
                match (matches(b), matches(a)) {
                    (true, false) => (b, after_nearer),
                    (false, true) => (a, !after_nearer),
                    _ => (if after_nearer { a } else { b }, false),
                }
            }
            (Some(b), None) => (b, false),
            (None, Some(a)) => (a, false),
            (None, None) => return None,
        };
        Some((pick.clone(), overridden))
    }

    /// Number of distinct keys in the table.
    pub fn key_count(&self) -> usize {
        self.inner.len()
    }

    /// Total entries summed across all keys (debug / metrics).
    pub fn total_entries(&self) -> usize {
        self.inner.iter().map(|e| e.value().lock().unwrap().len()).sum()
    }

    /// Evict entire keys whose newest entry's wall-clock `updated_at` exceeds ttl.
    /// Returns the number of keys evicted.
    pub fn evict_stale(&self) -> usize {
        let ttl = std::time::Duration::from_secs(self.ttl_secs);
        let now = Instant::now();
        let before = self.inner.len();
        self.inner.retain(|_, history| {
            let h = history.lock().unwrap();
            h.last().map_or(false, |e| now.duration_since(e.updated_at) < ttl)
        });
        let evicted = before - self.inner.len();
        if evicted > 0 {
            debug!(evicted, remaining = self.inner.len(), "Temporal lookup evicted stale keys");
        }
        evicted
    }

    /// Get a shared reference to the inner DashMap for the secondary consumer task.
    pub fn shared(&self) -> Arc<DashMap<String, Mutex<Vec<TemporalEntry>>>> {
        Arc::clone(&self.inner)
    }

    /// Enrich a RecordBatch by point-in-time LEFT JOINing each row against the
    /// temporal table.
    ///
    /// For each row: probe key=batch[join_key_col_idx], target_ts=batch[target_ts_col_idx]
    /// within max_lag_secs — `probe_at` for [`TemporalMatchMode::Nearest`],
    /// `probe_at_or_before` for [`TemporalMatchMode::AtOrBefore`]. If a match is found,
    /// append the lookup column values; otherwise append NULLs (LEFT semantics).
    ///
    /// `prefer` = `Some((left_col_idx, value_idx))` switches to `probe_at_preferring`
    /// for rows whose left column is non-null; `None` keeps plain `probe_at`. It only
    /// applies to `Nearest` and is ignored for `AtOrBefore`, which has a single
    /// candidate (the stage factory rejects the combination).
    pub fn enrich(
        &self,
        batch: &RecordBatch,
        join_key_col_idx: usize,
        target_ts_col_idx: usize,
        max_lag_secs: i64,
        match_mode: TemporalMatchMode,
        prefer: Option<(usize, usize)>,
    ) -> Result<RecordBatch, arrow::error::ArrowError> {
        let n_rows = batch.num_rows();

        // Cast join key column to Utf8 — handles both Utf8 and Dictionary<*, Utf8>.
        let key_col = batch.column(join_key_col_idx);
        let key_col_utf8: ArrayRef = if key_col.data_type() == &DataType::Utf8 {
            key_col.clone()
        } else {
            arrow::compute::cast(key_col.as_ref(), &DataType::Utf8)?
        };
        let key_array = key_col_utf8
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                arrow::error::ArrowError::InvalidArgumentError(format!(
                    "TemporalJoin key column must be castable to Utf8, got {:?}",
                    key_col.data_type()
                ))
            })?;

        // Target ts column — must be Int64.
        let ts_col = batch.column(target_ts_col_idx);
        let ts_array = ts_col
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .ok_or_else(|| {
                arrow::error::ArrowError::InvalidArgumentError(format!(
                    "TemporalJoin target_ts column must be Int64, got {:?}",
                    ts_col.data_type()
                ))
            })?;

        // Auto-detect ts unit: if any value > 10B treat the whole column as MS (divide
        // by 1000 for comparison against record_ts which we store as the
        // secondary-source's record_ts unit — also assumed seconds-ish after the same
        // heuristic on the upsert side. We keep both target_ts and stored ts in the
        // same scale: divide values > 10B by 1000.
        let ts_divisor: i64 = (0..n_rows)
            .find(|&i| !ts_array.is_null(i))
            .map(|i| if ts_array.value(i) > 10_000_000_000 { 1000 } else { 1 })
            .unwrap_or(1);

        // prefer_match left column, cast to Utf8 like the join key.
        let prefer_col: Option<(ArrayRef, usize)> = match prefer {
            Some((left_idx, value_idx)) => {
                let col = batch.column(left_idx);
                let utf8 = if col.data_type() == &DataType::Utf8 {
                    col.clone()
                } else {
                    arrow::compute::cast(col.as_ref(), &DataType::Utf8)?
                };
                Some((utf8, value_idx))
            }
            None => None,
        };
        let prefer_array: Option<(&StringArray, usize)> = match &prefer_col {
            Some((arr, value_idx)) => Some((
                arr.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    arrow::error::ArrowError::InvalidArgumentError(
                        "TemporalJoin prefer_match column must be castable to Utf8".into(),
                    )
                })?,
                *value_idx,
            )),
            None => None,
        };

        let col_types = self.get_column_types();

        // Output builders for the lookup columns.
        let mut lookup_builders: Vec<Box<dyn ArrayBuilder>> = col_types
            .iter()
            .map(|dt| match dt {
                DataType::Utf8 => Box::new(StringBuilder::with_capacity(n_rows, n_rows * 16))
                    as Box<dyn ArrayBuilder>,
                DataType::Int32 => Box::new(Int32Builder::with_capacity(n_rows))
                    as Box<dyn ArrayBuilder>,
                DataType::Int64 => Box::new(Int64Builder::with_capacity(n_rows))
                    as Box<dyn ArrayBuilder>,
                DataType::Float64 => Box::new(Float64Builder::with_capacity(n_rows))
                    as Box<dyn ArrayBuilder>,
                _ => Box::new(StringBuilder::with_capacity(n_rows, n_rows * 16))
                    as Box<dyn ArrayBuilder>,
            })
            .collect();

        let mut hits = 0_u64;
        let mut out_of_window = 0_u64;
        let mut key_miss = 0_u64;
        let mut match_overrides = 0_u64;

        for row_idx in 0..n_rows {
            if key_array.is_null(row_idx) || ts_array.is_null(row_idx) {
                for (col_idx, dt) in col_types.iter().enumerate() {
                    append_null(&mut lookup_builders[col_idx], dt);
                }
                key_miss += 1;
                continue;
            }
            let key = key_array.value(row_idx);
            let target_ts = ts_array.value(row_idx) / ts_divisor;
            let probed = match (match_mode, prefer_array) {
                (TemporalMatchMode::AtOrBefore, _) => {
                    self.probe_at_or_before(key, target_ts, max_lag_secs)
                }
                (TemporalMatchMode::Nearest, Some((arr, value_idx))) if !arr.is_null(row_idx) => self
                    .probe_at_preferring(key, target_ts, max_lag_secs, value_idx, arr.value(row_idx))
                    .map(|(entry, overridden)| {
                        if overridden {
                            match_overrides += 1;
                        }
                        entry
                    }),
                _ => self.probe_at(key, target_ts, max_lag_secs),
            };
            match probed {
                Some(entry) => {
                    hits += 1;
                    for (col_idx, value) in entry.values.iter().enumerate() {
                        let dt = col_types.get(col_idx).cloned().unwrap_or(DataType::Utf8);
                        append_lookup_value(&mut lookup_builders[col_idx], &dt, value);
                    }
                }
                None => {
                    // Either no entry for the key, or all entries are outside the
                    // max_lag_secs window. LEFT semantics: append NULLs.
                    if self.inner.contains_key(key) {
                        out_of_window += 1;
                    } else {
                        key_miss += 1;
                    }
                    for (col_idx, dt) in col_types.iter().enumerate() {
                        append_null(&mut lookup_builders[col_idx], dt);
                    }
                }
            }
        }

        debug!(
            rows = n_rows,
            hits,
            out_of_window,
            key_miss,
            match_overrides,
            "TemporalJoin completed"
        );

        // Build the enriched batch: original columns + lookup columns.
        let mut schema_fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

        for (col_idx, col_name) in self.columns.iter().enumerate() {
            schema_fields.push(Field::new(
                col_name,
                col_types.get(col_idx).cloned().unwrap_or(DataType::Utf8),
                true,
            ));
            columns.push(lookup_builders[col_idx].finish());
        }

        let schema = Arc::new(arrow::datatypes::Schema::new(schema_fields));
        RecordBatch::try_new(schema, columns)
    }
}

// ─── Helpers ───

/// Compare a stored lookup value to the main row's value (already cast to Utf8).
/// Integers compare by their decimal string; other types never match.
fn lookup_value_eq_str(value: &LookupValue, want: &str) -> bool {
    match value {
        LookupValue::Utf8(s) => s == want,
        LookupValue::Int32(v) => want.parse::<i32>().map_or(false, |w| w == *v),
        LookupValue::Int64(v) => want.parse::<i64>().map_or(false, |w| w == *v),
        _ => false,
    }
}

fn append_null(builder: &mut Box<dyn ArrayBuilder>, dt: &DataType) {
    match dt {
        DataType::Utf8 => builder
            .as_any_mut()
            .downcast_mut::<StringBuilder>()
            .unwrap()
            .append_null(),
        DataType::Int32 => builder
            .as_any_mut()
            .downcast_mut::<Int32Builder>()
            .unwrap()
            .append_null(),
        DataType::Int64 => builder
            .as_any_mut()
            .downcast_mut::<Int64Builder>()
            .unwrap()
            .append_null(),
        DataType::Float64 => builder
            .as_any_mut()
            .downcast_mut::<Float64Builder>()
            .unwrap()
            .append_null(),
        _ => builder
            .as_any_mut()
            .downcast_mut::<StringBuilder>()
            .unwrap()
            .append_null(),
    }
}

fn append_lookup_value(
    builder: &mut Box<dyn ArrayBuilder>,
    dt: &DataType,
    value: &LookupValue,
) {
    match (dt, value) {
        (DataType::Utf8, LookupValue::Utf8(s)) => builder
            .as_any_mut()
            .downcast_mut::<StringBuilder>()
            .unwrap()
            .append_value(s),
        (DataType::Int32, LookupValue::Int32(v)) => builder
            .as_any_mut()
            .downcast_mut::<Int32Builder>()
            .unwrap()
            .append_value(*v),
        (DataType::Int64, LookupValue::Int64(v)) => builder
            .as_any_mut()
            .downcast_mut::<Int64Builder>()
            .unwrap()
            .append_value(*v),
        (DataType::Float64, LookupValue::Float64(v)) => builder
            .as_any_mut()
            .downcast_mut::<Float64Builder>()
            .unwrap()
            .append_value(*v),
        // BQ-style string-encoded numerics — parse on the fly.
        (DataType::Float64, LookupValue::Utf8(s)) => match s.parse::<f64>() {
            Ok(f) => builder
                .as_any_mut()
                .downcast_mut::<Float64Builder>()
                .unwrap()
                .append_value(f),
            Err(_) => append_null(builder, dt),
        },
        (DataType::Int64, LookupValue::Utf8(s)) => match s.parse::<i64>() {
            Ok(i) => builder
                .as_any_mut()
                .downcast_mut::<Int64Builder>()
                .unwrap()
                .append_value(i),
            Err(_) => append_null(builder, dt),
        },
        (DataType::Int32, LookupValue::Utf8(s)) => match s.parse::<i32>() {
            Ok(i) => builder
                .as_any_mut()
                .downcast_mut::<Int32Builder>()
                .unwrap()
                .append_value(i),
            Err(_) => append_null(builder, dt),
        },
        _ => append_null(builder, dt),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_upsert_keeps_sorted_history() {
        let t = TemporalLookupTable::new(
            vec!["c1".into()],
            vec![DataType::Utf8],
            900,  // 15 min history
            3600, // 1h ttl
        );
        t.upsert("k".into(), vec![LookupValue::Utf8("v3".into())], 300);
        t.upsert("k".into(), vec![LookupValue::Utf8("v1".into())], 100);
        t.upsert("k".into(), vec![LookupValue::Utf8("v2".into())], 200);

        // Probe 250, 50s from both v2 (200) and v3 (300) → tie goes to the earlier v2
        let r = t.probe_at("k", 250, 200).unwrap();
        assert_eq!(r.record_ts, 200);
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v2"));
    }

    #[test]
    fn test_probe_nearest_picks_after_when_closer() {
        let t = TemporalLookupTable::new(
            vec!["c1".into()],
            vec![DataType::Utf8],
            900,
            3600,
        );
        t.upsert("k".into(), vec![LookupValue::Utf8("v1".into())], 100);
        t.upsert("k".into(), vec![LookupValue::Utf8("v2".into())], 200);

        // 190 is 90s past v1 (100) and 10s before v2 (200) → pick v2
        let r = t.probe_at("k", 190, 1000).unwrap();
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v2"));

        // Tie at midpoint (150 is 50s both ways) → prefer at-or-before (v1)
        let r = t.probe_at("k", 150, 1000).unwrap();
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v1"));
    }

    #[test]
    fn test_probe_no_match() {
        let t = TemporalLookupTable::new(
            vec!["c1".into()],
            vec![DataType::Utf8],
            900,
            3600,
        );
        t.upsert("k".into(), vec![LookupValue::Utf8("v1".into())], 100);

        // target_ts < earliest entry but within lag → picks v1 (nearest, gap 50, ≤1000)
        assert!(t.probe_at("k", 50, 1000).is_some());
        // target_ts < earliest entry AND outside lag → None
        assert!(t.probe_at("k", 50, 10).is_none());
        // far out of lag window in either direction → None
        assert!(t.probe_at("k", 5000, 100).is_none());
    }

    /// Table with one Utf8 "bsid" column: entries at 100 (bsid "A") and 200 (bsid "B").
    fn bsid_table() -> TemporalLookupTable {
        let t = TemporalLookupTable::new(vec!["bsid".into()], vec![DataType::Utf8], 900, 3600);
        t.upsert("k".into(), vec![LookupValue::Utf8("A".into())], 100);
        t.upsert("k".into(), vec![LookupValue::Utf8("B".into())], 200);
        t
    }

    fn bsid_of(e: &TemporalEntry) -> &str {
        match &e.values[0] { LookupValue::Utf8(s) => s, _ => panic!("not utf8") }
    }

    #[test]
    fn test_prefer_match_before_wins_over_nearer_after() {
        let t = bsid_table();
        // 190: after (B) is nearer, but before (A) matches → A, and it overrode.
        let (e, overridden) = t.probe_at_preferring("k", 190, 300, 0, "A").unwrap();
        assert_eq!(bsid_of(&e), "A");
        assert!(overridden);
    }

    #[test]
    fn test_prefer_match_after_wins_over_nearer_before() {
        let t = bsid_table();
        // 110: before (A) is nearer, but after (B) matches → B.
        let (e, overridden) = t.probe_at_preferring("k", 110, 300, 0, "B").unwrap();
        assert_eq!(bsid_of(&e), "B");
        assert!(overridden);
    }

    #[test]
    fn test_prefer_match_nearer_already_matches_is_not_override() {
        let t = bsid_table();
        let (e, overridden) = t.probe_at_preferring("k", 190, 300, 0, "B").unwrap();
        assert_eq!(bsid_of(&e), "B");
        assert!(!overridden);
    }

    #[test]
    fn test_prefer_match_neither_or_both_match_falls_back_to_nearest() {
        let t = bsid_table();
        // Neither matches "C" → nearest, same as probe_at.
        for ts in [110, 150, 190] {
            let (e, overridden) = t.probe_at_preferring("k", ts, 300, 0, "C").unwrap();
            assert_eq!(e.record_ts, t.probe_at("k", ts, 300).unwrap().record_ts);
            assert!(!overridden);
        }
        // Both match → nearest.
        let t2 = TemporalLookupTable::new(vec!["bsid".into()], vec![DataType::Utf8], 900, 3600);
        t2.upsert("k".into(), vec![LookupValue::Utf8("A".into())], 100);
        t2.upsert("k".into(), vec![LookupValue::Utf8("A".into())], 200);
        let (e, _) = t2.probe_at_preferring("k", 190, 300, 0, "A").unwrap();
        assert_eq!(e.record_ts, 200);
    }

    #[test]
    fn test_prefer_match_out_of_range_match_is_ignored() {
        let t = bsid_table();
        // 290 with lag 50: before (A, gap 190) is out of range, after (B, gap 90)
        // too → None. With lag 100: only B is in range → B even though A matches.
        assert!(t.probe_at_preferring("k", 290, 50, 0, "A").is_none());
        let (e, overridden) = t.probe_at_preferring("k", 290, 100, 0, "A").unwrap();
        assert_eq!(bsid_of(&e), "B");
        assert!(!overridden);
    }

    #[test]
    fn test_prefer_match_integer_lookup_value() {
        let t = TemporalLookupTable::new(vec!["id".into()], vec![DataType::Int64], 900, 3600);
        t.upsert("k".into(), vec![LookupValue::Int64(7)], 100);
        t.upsert("k".into(), vec![LookupValue::Int64(8)], 200);
        let (e, _) = t.probe_at_preferring("k", 190, 300, 0, "7").unwrap();
        assert_eq!(e.record_ts, 100);
    }

    #[test]
    fn test_enrich_without_prefer_is_unchanged() {
        use arrow::array::{Int64Array, StringArray as SA};
        use arrow::datatypes::Schema;
        let t = bsid_table();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("macaddr", DataType::Utf8, true),
                Field::new("ts", DataType::Int64, true),
                Field::new("row_bsid", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(SA::from(vec![Some("k"), Some("k"), Some("k")])),
                Arc::new(Int64Array::from(vec![190, 190, 110])),
                Arc::new(SA::from(vec![Some("A"), None, Some("B")])),
            ],
        ).unwrap();

        let get = |b: &RecordBatch| -> Vec<String> {
            let c = b.column(3).as_any().downcast_ref::<SA>().unwrap();
            (0..c.len()).map(|i| c.value(i).to_string()).collect()
        };
        // Off: nearest everywhere.
        assert_eq!(get(&t.enrich(&batch, 0, 1, 300, TemporalMatchMode::Nearest, None).unwrap()), ["B", "B", "A"]);
        // On: row 0 prefers A, row 1 (null bsid) falls back to nearest, row 2 prefers B.
        assert_eq!(get(&t.enrich(&batch, 0, 1, 300, TemporalMatchMode::Nearest, Some((2, 0))).unwrap()), ["A", "B", "B"]);
    }

    #[test]
    fn test_at_or_before_ignores_nearer_after_entry() {
        let t = bsid_table();
        // 190: B (200) is 10s away, A (100) is 90s away → A.
        let r = t.probe_at_or_before("k", 190, 300).unwrap();
        assert_eq!(bsid_of(&r), "A");
        // Nearest picks B for the same probe.
        assert_eq!(bsid_of(&t.probe_at("k", 190, 300).unwrap()), "B");
    }

    #[test]
    fn test_at_or_before_honours_max_lag() {
        let t = bsid_table();
        // 190 with lag 50: A is 90s old → None, even though B is 10s ahead.
        assert!(t.probe_at_or_before("k", 190, 50).is_none());
        assert!(t.probe_at("k", 190, 50).is_some());
        // Exactly max_lag old still matches.
        assert_eq!(bsid_of(&t.probe_at_or_before("k", 190, 90).unwrap()), "A");
    }

    #[test]
    fn test_at_or_before_equal_ts_matches() {
        let t = bsid_table();
        assert_eq!(bsid_of(&t.probe_at_or_before("k", 200, 0).unwrap()), "B");
        assert_eq!(bsid_of(&t.probe_at_or_before("k", 100, 0).unwrap()), "A");
    }

    #[test]
    fn test_at_or_before_none_when_only_after_entry() {
        let t = bsid_table();
        assert!(t.probe_at_or_before("k", 99, 1000).is_none());
        assert!(t.probe_at_or_before("missing", 150, 1000).is_none());
    }

    #[test]
    fn test_at_or_before_out_of_order_inserts() {
        let t = TemporalLookupTable::new(vec!["c1".into()], vec![DataType::Utf8], 900, 3600);
        t.upsert("k".into(), vec![LookupValue::Utf8("v3".into())], 300);
        t.upsert("k".into(), vec![LookupValue::Utf8("v1".into())], 100);
        t.upsert("k".into(), vec![LookupValue::Utf8("v2".into())], 200);
        let r = t.probe_at_or_before("k", 299, 1000).unwrap();
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v2"));

        // Duplicate timestamps: the last one upserted wins.
        t.upsert("k".into(), vec![LookupValue::Utf8("v2b".into())], 200);
        let r = t.probe_at_or_before("k", 250, 1000).unwrap();
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v2b"));
    }

    #[test]
    fn test_enrich_at_or_before() {
        use arrow::array::{Int64Array, StringArray as SA};
        use arrow::datatypes::Schema;
        let t = TemporalLookupTable::new(vec!["bsid".into()], vec![DataType::Utf8], 900, 3600);
        t.upsert("k".into(), vec![LookupValue::Utf8("A".into())], 1_700_000_100);
        t.upsert("k".into(), vec![LookupValue::Utf8("B".into())], 1_700_000_200);
        // Target timestamps in ms; enrich normalises them to s.
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("macaddr", DataType::Utf8, true),
                Field::new("ts", DataType::Int64, true),
            ])),
            vec![
                Arc::new(SA::from(vec![Some("k"), Some("k"), Some("k"), Some("k")])),
                Arc::new(Int64Array::from(vec![
                    1_700_000_190_000,
                    1_700_000_200_000,
                    1_700_000_050_000,
                    1_700_000_400_000,
                ])),
            ],
        ).unwrap();

        let get = |b: &RecordBatch| -> Vec<Option<String>> {
            let c = b.column(2).as_any().downcast_ref::<SA>().unwrap();
            (0..c.len()).map(|i| (!c.is_null(i)).then(|| c.value(i).to_string())).collect()
        };
        let s = |v: &str| Some(v.to_string());
        // 190: A is 90s old (B is nearer but after). 200: B, equal ts. 50: only an
        // after entry. 400: B is 200s old, beyond the 150s lag.
        assert_eq!(
            get(&t.enrich(&batch, 0, 1, 150, TemporalMatchMode::AtOrBefore, None).unwrap()),
            [s("A"), s("B"), None, None]
        );
        // Nearest on the same batch picks B at 190 and A at 50.
        assert_eq!(
            get(&t.enrich(&batch, 0, 1, 150, TemporalMatchMode::Nearest, None).unwrap()),
            [s("B"), s("B"), s("A"), None]
        );
    }

    #[test]
    fn test_max_history_pruning() {
        let t = TemporalLookupTable::new(
            vec!["c1".into()],
            vec![DataType::Utf8],
            100, // only keep 100s of history
            3600,
        );
        t.upsert("k".into(), vec![LookupValue::Utf8("v1".into())], 100);
        t.upsert("k".into(), vec![LookupValue::Utf8("v2".into())], 150);
        t.upsert("k".into(), vec![LookupValue::Utf8("v3".into())], 300);
        // newest=300, cutoff=200; entries at 100 and 150 should be pruned.

        // With a tight lag (10s), probing at 150 misses — v3 is 150s away, v1/v2 are gone.
        assert!(t.probe_at("k", 150, 10).is_none());
        // With a wide lag (1000s), probing at 150 returns v3 (nearest surviving entry),
        // NOT v2 — confirming v2 was pruned.
        let r = t.probe_at("k", 150, 1000).unwrap();
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v3"), "v2 should be pruned; v3 is the nearest remaining entry");
        // Probing at 300 should hit v3
        let r = t.probe_at("k", 300, 0).unwrap();
        assert!(matches!(&r.values[0], LookupValue::Utf8(s) if s == "v3"));
    }
}
