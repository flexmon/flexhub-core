//! High-performance streaming GROUP BY aggregation engine for Level 2 processing.
//!
//! Optimized for 600M+ records/minute with:
//!   1. Zero-allocation key hashing — ahash directly on Arrow column byte slices
//!   2. Compact group keys — single concatenated String (1 alloc) instead of Vec<String> (14 allocs)
//!   3. SmallVec accumulators — stack-allocated for ≤8 agg columns (zero heap)
//!   4. Batch-oriented column processing — processes entire Arrow batches at once
//!   5. Memory budget tracking — estimated memory with backpressure support
//! 
//! At low cardinality (~thousands of groups), each accumulation is a hash probe
//! + 6-8 floating point additions. No sorting, no RocksDB, no serialization.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

// hashbrown provides stable raw_entry_mut for zero-allocation group key lookup
use hashbrown::HashMap as HBHashMap;

use ahash::AHasher;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use smallvec::SmallVec;

use tracing::warn;

use crate::config::pipeline::AggregationSpec;

/// Pre-downcast timestamp column accessor — reads directly from Arrow arrays
/// without copying into a Vec. Resolves type once per batch (Fix 2).
enum TimestampAccessor<'a> {
    None,
    TsMillis(&'a TimestampMillisecondArray, i64),
    TsMicros(&'a TimestampMicrosecondArray, i64),
    TsNanos(&'a TimestampNanosecondArray, i64),
    TsSecs(#[allow(dead_code)] &'a TimestampSecondArray, #[allow(dead_code)] i64),
    I64(&'a Int64Array, i64),
}

impl<'a> TimestampAccessor<'a> {
    /// Resolve the timestamp column type ONCE per batch.
    fn resolve(col: &'a Option<ArrayRef>) -> Self {
        let col = match col {
            Some(c) => c,
            None => return TimestampAccessor::None,
        };
        let arr = col.as_ref();
        if let Some(ts) = arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
            return TimestampAccessor::TsMillis(ts, 1000);
        }
        if let Some(ts) = arr.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            return TimestampAccessor::TsMicros(ts, 1_000_000);
        }
        if let Some(ts) = arr.as_any().downcast_ref::<TimestampNanosecondArray>() {
            return TimestampAccessor::TsNanos(ts, 1_000_000_000);
        }
        if let Some(ts) = arr.as_any().downcast_ref::<TimestampSecondArray>() {
            return TimestampAccessor::TsSecs(ts, 1);
        }
        if let Some(i64_arr) = arr.as_any().downcast_ref::<Int64Array>() {
            // Auto-detect: if first non-null value > 10B, it's millis
            let divisor = (0..i64_arr.len())
                .filter(|&i| !i64_arr.is_null(i))
                .find(|&i| i64_arr.value(i) > 0)
                .map(|i| if i64_arr.value(i) > 10_000_000_000 { 1000 } else { 1 })
                .unwrap_or(1);
            return TimestampAccessor::I64(i64_arr, divisor);
        }
        warn!(data_type = ?col.data_type(), "Unsupported timestamp column type — watermark disabled");
        TimestampAccessor::None
    }

    /// Get the event timestamp for a row — zero-copy, no Vec indirection.
    #[inline(always)]
    fn event_ts(&self, row: usize) -> i64 {
        match self {
            TimestampAccessor::None => 0,
            TimestampAccessor::TsMillis(arr, div) => {
                if arr.is_null(row) { 0 } else { arr.value(row) / div }
            }
            TimestampAccessor::TsMicros(arr, div) => {
                if arr.is_null(row) { 0 } else { arr.value(row) / div }
            }
            TimestampAccessor::TsNanos(arr, div) => {
                if arr.is_null(row) { 0 } else { arr.value(row) / div }
            }
            TimestampAccessor::TsSecs(arr, _) => {
                if arr.is_null(row) { 0 } else { arr.value(row) }
            }
            TimestampAccessor::I64(arr, div) => {
                if arr.is_null(row) { 0 } else { arr.value(row) / div }
            }
        }
    }
}

// ─── Aggregate Function Types ───

/// Supported aggregate functions.
#[derive(Debug, Clone)]
pub enum AggFunction {
    Sum,
    Count,
    Min,
    Max,
    Avg,
    First,
    Last,
    /// Mid: value from the row whose event_ts is closest to the window center.
    /// Falls back to First-arrival semantics for equidistant rows.
    Mid,
    /// COUNT DISTINCT — cardinality of distinct non-null string values.
    /// Backed by a per-group HashSet<String>. Null values are skipped (they
    /// don't count toward distinct cardinality), so upstream pipelines can
    /// exclude rows by nulling out the CountDistinct column.
    CountDistinct,
    /// Expression evaluated on the accumulated SUM value.
    /// The expression string uses `SUM` as a placeholder for the accumulated sum.
    Expr {
        expr: String,
        /// Pre-parsed multiplier and divisor for simple `SUM * a / b` patterns.
        multiplier: f64,
        divisor: f64,
    },
    /// Weighted average: result = SUM(value * weight) / SUM(value).
    /// Used for traffic-weighted averages (e.g., average weight per byte).
    WeightedAvg {
        /// Name of the weight column (resolved to index at plan compilation).
        weight_column: String,
    },
}

impl AggFunction {
    /// Parse from YAML config spec.
    pub fn from_spec(spec: &AggregationSpec) -> Self {
        match spec.function.to_lowercase().as_str() {
            "sum" => AggFunction::Sum,
            "count" => AggFunction::Count,
            "min" => AggFunction::Min,
            "max" => AggFunction::Max,
            "avg" => AggFunction::Avg,
            "first" => AggFunction::First,
            "last" => AggFunction::Last,
            "mid" => AggFunction::Mid,
            "count_distinct" => AggFunction::CountDistinct,
            "expr" => {
                let expr_str = spec.expr.as_deref().unwrap_or("SUM");
                let (mult, div) = parse_sum_expr(expr_str);
                AggFunction::Expr {
                    expr: expr_str.to_string(),
                    multiplier: mult,
                    divisor: div,
                }
            }
            "weighted_avg" => {
                let weight_col = spec.weight_column.clone()
                    .unwrap_or_else(|| {
                        warn!("weighted_avg missing weight_column, defaulting to source column");
                        spec.column.clone()
                    });
                AggFunction::WeightedAvg { weight_column: weight_col }
            }
            other => {
                warn!(function = other, "Unknown aggregate function, defaulting to Sum");
                AggFunction::Sum
            }
        }
    }

    /// Does this function need a weight column?
    pub fn weight_column_name(&self) -> Option<&str> {
        match self {
            AggFunction::WeightedAvg { weight_column } => Some(weight_column.as_str()),
            _ => None,
        }
    }
}

/// Parse expressions like "SUM * 8.0 / (1000 * 60)" into (multiplier, divisor).
/// Returns (1.0, 1.0) if parsing fails — falls back to raw SUM.
fn parse_sum_expr(expr: &str) -> (f64, f64) {
    let expr = expr.trim();
    if !expr.starts_with("SUM") {
        return (1.0, 1.0);
    }

    let rest = expr.trim_start_matches("SUM").trim();
    if rest.is_empty() {
        return (1.0, 1.0);
    }

    let mut multiplier = 1.0_f64;
    let mut divisor = 1.0_f64;

    let parts: Vec<&str> = rest.splitn(2, '/').collect();

    if let Some(mult_part) = parts.first() {
        let mult_str = mult_part.trim().trim_start_matches('*').trim();
        if let Ok(v) = mult_str.parse::<f64>() {
            multiplier = v;
        }
    }

    if parts.len() > 1 {
        if let Some(div_part) = parts.get(1) {
            let div_str = div_part.trim()
                .trim_start_matches('(')
                .trim_end_matches(')');
            if div_str.contains('*') {
                let factors: Vec<&str> = div_str.split('*').collect();
                let mut product = 1.0_f64;
                for factor in factors {
                    if let Ok(v) = factor.trim().parse::<f64>() {
                        product *= v;
                    }
                }
                divisor = product;
            } else if let Ok(v) = div_str.trim().parse::<f64>() {
                divisor = v;
            }
        }
    }

    (multiplier, divisor)
}

// ─── Per-Column Accumulator (compact, cache-friendly) ───

/// Accumulator for a single aggregated column.
///
/// Primitive fields stay inline; the optional CountDistinct HashSet is boxed
/// and lazy-allocated (None until the first non-null string lands). Dropping
/// `Copy` is intentional — the boxed HashSet forces `Clone`-only semantics.
#[derive(Debug, Clone)]
pub struct ColumnAccumulator {
    pub sum: f64,
    pub count: u64,
    pub min: f64,
    pub max: f64,
    pub first: f64,
    pub last: f64,
    pub has_first: bool,
    /// Tracks SUM(value * weight) for weighted_avg.
    pub weighted_sum: f64,
    /// Tracks SUM(weight) for weighted_avg denominator.
    pub weight_sum: f64,
    /// Mid: value from the row whose event_ts is closest to the window center.
    /// Only updated by `accumulate_with_event_ts`; plain `accumulate` leaves it
    /// untouched (zero cost for pipelines without Mid).
    pub mid: f64,
    /// Smallest |event_ts - window_center| observed so far for this group.
    /// i64::MAX initially. Lower distance wins the Mid slot.
    pub best_mid_distance: i64,
    /// COUNT DISTINCT state — None for non-CountDistinct columns (zero cost).
    /// Boxed so the inline ColumnAccumulator stays compact for the common path;
    /// only paid on first insert per column per group.
    pub distinct_values: Option<Box<std::collections::HashSet<String>>>,
}

impl Default for ColumnAccumulator {
    fn default() -> Self {
        Self {
            sum: 0.0,
            count: 0,
            min: f64::MAX,
            max: f64::MIN,
            first: 0.0,
            last: 0.0,
            has_first: false,
            weighted_sum: 0.0,
            weight_sum: 0.0,
            mid: 0.0,
            best_mid_distance: i64::MAX,
            distinct_values: None,
        }
    }
}

impl ColumnAccumulator {
    /// Accumulate a new value. NaN inputs are skipped entirely — no field is
    /// touched. Gives SQL-style null semantics: callers signal null by passing
    /// `f64::NAN`, and the row contributes nothing to Sum/Count/Min/Max/Avg/
    /// First/Last for that column.
    #[inline(always)]
    pub fn accumulate(&mut self, value: f64) {
        if value.is_nan() { return; }
        self.sum += value;
        self.count += 1;
        if value < self.min { self.min = value; }
        if value > self.max { self.max = value; }
        if !self.has_first { self.first = value; self.has_first = true; }
        self.last = value;
    }

    /// Accumulate a value AND track Mid (value at the row closest to window
    /// center). Strict `<` on distance — ties go to the first row that hit
    /// the minimum distance, matching First semantics for equidistant rows.
    #[inline(always)]
    pub fn accumulate_with_event_ts(&mut self, value: f64, event_ts: i64, target_ts: i64) {
        if value.is_nan() { return; }
        self.accumulate(value);
        let dist = (event_ts - target_ts).abs();
        if dist < self.best_mid_distance {
            self.best_mid_distance = dist;
            self.mid = value;
        }
    }

    /// Accumulate with a weight value for weighted_avg.
    /// Tracks SUM(value), SUM(value * weight), and SUM(weight).
    #[inline(always)]
    pub fn accumulate_weighted(&mut self, value: f64, weight: f64) {
        if value.is_nan() { return; }
        self.accumulate(value);
        self.weighted_sum += value * weight;
        self.weight_sum += weight;
    }

    /// Weighted accumulate + Mid tracking in one call.
    #[inline(always)]
    pub fn accumulate_weighted_with_event_ts(
        &mut self, value: f64, weight: f64, event_ts: i64, target_ts: i64,
    ) {
        if value.is_nan() { return; }
        self.accumulate_weighted(value, weight);
        let dist = (event_ts - target_ts).abs();
        if dist < self.best_mid_distance {
            self.best_mid_distance = dist;
            self.mid = value;
        }
    }

    /// COUNT DISTINCT — record a string value into the per-group HashSet,
    /// allocating it on first use. Null/None values are skipped — they don't
    /// count toward distinct cardinality, which lets upstream pipelines
    /// exclude rows from the count by passing None.
    #[inline]
    pub fn accumulate_distinct(&mut self, value: Option<&str>) {
        if let Some(s) = value {
            self.distinct_values
                .get_or_insert_with(|| Box::new(std::collections::HashSet::new()))
                .insert(s.to_string());
        }
    }

    /// Get the result for a given aggregate function.
    #[inline]
    pub fn result(&self, func: &AggFunction) -> f64 {
        match func {
            AggFunction::Sum => self.sum,
            AggFunction::Count => self.count as f64,
            AggFunction::Min => if self.count > 0 { self.min } else { 0.0 },
            AggFunction::Max => if self.count > 0 { self.max } else { 0.0 },
            AggFunction::Avg => if self.count > 0 { self.sum / self.count as f64 } else { 0.0 },
            AggFunction::First => self.first,
            AggFunction::Last => self.last,
            AggFunction::Mid => self.mid,
            AggFunction::CountDistinct => {
                // Cardinality of the per-group distinct set (0 if never populated).
                self.distinct_values.as_ref().map(|s| s.len() as f64).unwrap_or(0.0)
            }
            AggFunction::Expr { multiplier, divisor, .. } => {
                if *divisor != 0.0 {
                    self.sum * multiplier / divisor
                } else {
                    0.0
                }
            }
            AggFunction::WeightedAvg { .. } => {
                // Result = SUM(value * weight) / SUM(weight)
                if self.weight_sum != 0.0 {
                    self.weighted_sum / self.weight_sum
                } else {
                    0.0
                }
            }
        }
    }
}

// ─── Compact Group Key ───

/// Marker for a NULL group-by segment in the compact key format.
/// Segment == `\x01` → original value was Arrow null.
/// Empty segment (two consecutive `\x00`) → original value was `""`.
pub(crate) const NULL_MARKER: &str = "\x01";

/// High-performance group key using ahash for zero-allocation hashing.
///
/// **On the hot path** (per-record accumulation), we only compute a `u64` hash
/// directly from the Arrow column byte slices — zero String allocations.
///
/// The `compact` field stores a single concatenated string (1 alloc on first
/// encounter per group, amortized over millions of records with the same key).
#[derive(Debug, Clone)]
pub struct GroupKey {
    /// Pre-computed ahash of the concatenated group values.
    hash: u64,
    /// Single concatenated string: "val1\x00val2\x00val3\x00..."
    /// Only allocated once per unique group. Empty strings use zero-length segments.
    compact: String,
}

impl PartialEq for GroupKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash && self.compact == other.compact
    }
}

impl Eq for GroupKey {}

impl Hash for GroupKey {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Feed the pre-computed ahash into the HashMap's hasher.
        // When using AHashMap, this is essentially a no-op passthrough.
        state.write_u64(self.hash);
    }
}

impl GroupKey {
    /// Construct from pre-hashed values (used by batch processing path).
    #[inline]
    pub fn from_hash_and_compact(hash: u64, compact: String) -> Self {
        Self { hash, compact }
    }

    /// Construct from Vec<String> (compatibility path for tests).
    pub fn new(values: Vec<String>) -> Self {
        let compact = values.join("\x00");
        let hash = Self::hash_compact(&compact);
        Self { hash, compact }
    }

    /// Hash a compact key string using ahash.
    #[inline]
    fn hash_compact(compact: &str) -> u64 {
        use std::hash::Hasher as _;
        let mut hasher = AHasher::default();
        hasher.write(compact.as_bytes());
        hasher.finish()
    }

    /// Split the compact key back into individual values for serialization.
    #[inline]
    pub fn split_values(&self) -> impl Iterator<Item = &str> {
        self.compact.split('\x00')
    }

    /// Access the raw compact key string (for checkpoint serialization).
    #[inline]
    pub fn compact_str(&self) -> &str {
        &self.compact
    }

    /// Reconstruct from a compact string (for checkpoint restoration).
    /// Re-computes the ahash from the compact string.
    pub fn from_compact(compact: String) -> Self {
        let hash = Self::hash_compact(&compact);
        Self { hash, compact }
    }

    /// Construct from nullable values. `None` → NULL_MARKER, `Some(s)` → `s`.
    /// For test use and nullable-aware callers only.
    pub fn new_with_nulls(values: Vec<Option<String>>) -> Self {
        let segments: Vec<&str> = values.iter().map(|v| match v {
            None => NULL_MARKER,
            Some(s) => s.as_str(),
        }).collect();
        let compact = segments.join("\x00");
        let hash = Self::hash_compact(&compact);
        Self { hash, compact }
    }

    /// Split compact key into nullable segments.
    /// Returns `None` for NULL_MARKER segments, `Some(val)` for everything else (including `""`).
    #[inline]
    pub fn split_values_nullable(&self) -> impl Iterator<Item = Option<&str>> {
        self.compact.split('\x00').map(|seg| {
            if seg == NULL_MARKER { None } else { Some(seg) }
        })
    }
}

// ─── SmallVec Accumulator Array ───

/// Stack-allocated accumulator array for ≤8 aggregation columns.
/// At 8 columns × 56 bytes = 448 bytes — fits entirely on the stack.
/// For >8 columns, SmallVec spills to heap (rare for real workloads).
pub type AccArray = SmallVec<[ColumnAccumulator; 8]>;

// ─── Group Accumulator ───

/// Per-group state holding accumulators for all aggregated columns.
/// Uses SmallVec to avoid heap allocation for ≤8 agg columns.
#[derive(Debug, Clone)]
pub struct GroupAccumulator {
    /// SmallVec of accumulators — stack-allocated for typical workloads (≤8 aggs).
    pub columns: AccArray,
    /// Number of records accumulated into this group.
    pub record_count: u64,
    /// String values for Last/First aggregations on Utf8 source columns.
    /// Length matches columns.len(). None for non-string or non-Last/First aggs.
    pub string_columns: Vec<Option<String>>,
}

impl GroupAccumulator {
    /// Create a new accumulator with `n_aggs` columns.
    #[inline]
    pub fn new(n_aggs: usize) -> Self {
        let mut accs = AccArray::new();
        for _ in 0..n_aggs {
            accs.push(ColumnAccumulator::default());
        }
        Self {
            columns: accs,
            record_count: 0,
            string_columns: vec![None; n_aggs],
        }
    }

    /// Accumulate values for all aggregation columns.
    /// If `weights` is provided, weighted columns will use `accumulate_weighted`.
    #[inline(always)]
    pub fn accumulate(&mut self, values: &[f64], weights: Option<&[f64]>) {
        debug_assert_eq!(values.len(), self.columns.len());
        self.record_count += 1;
        match weights {
            Some(w) => {
                for (i, (acc, val)) in self.columns.iter_mut().zip(values.iter()).enumerate() {
                    let weight = w[i];
                    if weight.is_finite() && weight != 0.0 {
                        acc.accumulate_weighted(*val, weight);
                    } else {
                        acc.accumulate(*val);
                    }
                }
            }
            None => {
                for (acc, val) in self.columns.iter_mut().zip(values.iter()) {
                    acc.accumulate(*val);
                }
            }
        }
    }

    /// Accumulate values AND track Mid for every column. Called only when the
    /// agg plan contains at least one Mid column — for non-Mid columns the
    /// extra event_ts comparison is a few ns of dead work, which is fine
    /// because Mid is opt-in and rare.
    #[inline(always)]
    pub fn accumulate_with_event_ts(
        &mut self,
        values: &[f64],
        weights: Option<&[f64]>,
        event_ts: i64,
        target_ts: i64,
    ) {
        debug_assert_eq!(values.len(), self.columns.len());
        self.record_count += 1;
        match weights {
            Some(w) => {
                for (i, (acc, val)) in self.columns.iter_mut().zip(values.iter()).enumerate() {
                    let weight = w[i];
                    if weight.is_finite() && weight != 0.0 {
                        acc.accumulate_weighted_with_event_ts(*val, weight, event_ts, target_ts);
                    } else {
                        acc.accumulate_with_event_ts(*val, event_ts, target_ts);
                    }
                }
            }
            None => {
                for (acc, val) in self.columns.iter_mut().zip(values.iter()) {
                    acc.accumulate_with_event_ts(*val, event_ts, target_ts);
                }
            }
        }
    }

    /// Feed string values into CountDistinct columns marked by `is_distinct[i]`.
    /// Nulls skip the insert (they don't count toward distinct cardinality).
    /// Caller-precomputed mask avoids per-row AggFunction matching in the hot loop.
    #[inline]
    pub fn update_distinct(&mut self, string_values: &[Option<&str>], is_distinct: &[bool]) {
        for (i, &is_cd) in is_distinct.iter().enumerate() {
            if is_cd {
                self.columns[i].accumulate_distinct(string_values[i]);
            }
        }
    }

    /// Update string values for Last/First aggregations on Utf8 columns.
    /// `string_values` must have the same length as `columns`.
    #[inline]
    pub fn update_strings(&mut self, string_values: &[Option<&str>]) {
        for (i, sv) in string_values.iter().enumerate() {
            if let Some(s) = sv {
                self.string_columns[i] = Some(s.to_string());
            }
        }
    }

    /// Estimated heap bytes (for memory budget tracking).
    #[inline]
    pub fn estimated_bytes(&self) -> usize {
        if self.columns.spilled() {
            // Heap-allocated: SmallVec header + data
            std::mem::size_of::<Self>() + self.columns.len() * std::mem::size_of::<ColumnAccumulator>()
        } else {
            // Stack-only: just the struct size
            std::mem::size_of::<Self>()
        }
    }
}

// ─── Window Aggregation State ───

/// Aggregation state for a single window — maps group keys to accumulators.
/// Uses hashbrown::HashMap with pre-hashed GroupKeys for maximum throughput
/// and zero-allocation group key lookup via raw_entry_mut.
pub struct WindowAggState {
    /// Groups within this window — hashbrown HashMap for stable raw_entry_mut.
    pub groups: HBHashMap<GroupKey, GroupAccumulator>,
    /// Number of configured aggregation functions.
    n_aggs: usize,
    /// Total records accumulated across all groups.
    pub total_records: u64,
    /// Estimated memory usage in bytes (for budget tracking).
    estimated_bytes: usize,
}

impl WindowAggState {
    pub fn new(n_aggs: usize) -> Self {
        Self {
            groups: HBHashMap::with_capacity(4096), // pre-allocate for low-cardinality
            n_aggs,
            total_records: 0,
            estimated_bytes: 0,
        }
    }

    /// Accumulate a record into the appropriate group.
    /// GroupKey MUST be pre-hashed (use `GroupKey::from_hash_and_compact`).
    #[inline]
    pub fn accumulate(&mut self, key: GroupKey, agg_values: &[f64], weights: Option<&[f64]>) {
        self.total_records += 1;
        let n = self.n_aggs;
        let acc = self.groups
            .entry(key)
            .or_insert_with(|| {
                let ga = GroupAccumulator::new(n);
                // Track memory on new group creation only
                self.estimated_bytes += ga.estimated_bytes() + 80; // 80 bytes key overhead estimate
                ga
            });
        acc.accumulate(agg_values, weights);
    }

    /// Accumulate using a pre-computed hash — only clones compact_buf for NEW groups.
    /// This eliminates the `compact_buf.clone()` per row that the `accumulate()` path
    /// requires (Fix 1: ~100K fewer String allocations per batch cycle).
    ///
    /// Uses hashbrown's stable `raw_entry_mut` to probe with hash + borrowed &str,
    /// then only allocate an owned String for genuinely new groups.
    #[inline]
    pub fn accumulate_with_hash(
        &mut self,
        key_hash: u64,
        compact_buf: &str,
        agg_values: &[f64],
        weights: Option<&[f64]>,
    ) {
        self.total_records += 1;
        let n = self.n_aggs;

        // raw_entry_mut: probe with pre-computed hash + borrowed &str comparator.
        // Only allocates owned String for genuinely new groups (~0.1% of rows).
        let acc = self.groups
            .raw_entry_mut()
            .from_hash(key_hash, |existing| {
                existing.hash == key_hash && existing.compact == compact_buf
            })
            .or_insert_with(|| {
                let ga = GroupAccumulator::new(n);
                self.estimated_bytes += ga.estimated_bytes() + 80;
                (GroupKey::from_hash_and_compact(key_hash, compact_buf.to_string()), ga)
            })
            .1;
        acc.accumulate(agg_values, weights);
    }

    /// Number of distinct groups in this window.
    #[inline]
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Estimated memory usage in bytes.
    #[inline]
    pub fn estimated_memory_bytes(&self) -> usize {
        self.estimated_bytes
    }
}

impl crate::engine::window::MemoryEstimate for WindowAggState {
    fn estimated_memory_bytes(&self) -> usize {
        self.estimated_bytes
    }
}

// ─── Shared (Concurrent) Window Aggregation State ───

/// Thread-safe aggregation state for a single window — uses `DashMap` for
/// concurrent writes from multiple partition tasks.
///
/// This is the concurrent counterpart of `WindowAggState`. All partition
/// tasks accumulate into the same `SharedWindowAggState`, guaranteeing that
/// identical group keys are merged globally (Flink-style `keyBy` semantics).
pub struct SharedWindowAggState {
    /// Concurrent groups — DashMap shards minimize contention under AHash distribution.
    pub groups: dashmap::DashMap<GroupKey, GroupAccumulator>,
    /// Number of configured aggregation functions.
    n_aggs: usize,
    /// Total records accumulated across all groups (atomically updated).
    pub total_records: std::sync::atomic::AtomicU64,
    /// Groups already emitted early by per-key closing. A later row for one of
    /// these is late and dropped, so the group is never emitted twice.
    emitted: dashmap::DashSet<GroupKey>,
    /// Rows dropped because their group was already emitted early.
    pub late_drops: std::sync::atomic::AtomicU64,
}

impl SharedWindowAggState {
    pub fn new(n_aggs: usize) -> Self {
        Self {
            groups: dashmap::DashMap::with_capacity(4096),
            n_aggs,
            total_records: std::sync::atomic::AtomicU64::new(0),
            emitted: dashmap::DashSet::new(),
            late_drops: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Get the group's accumulator, creating it if needed. Returns `None` if
    /// the group was already emitted early (late row, counted and dropped).
    ///
    /// The emitted check runs while holding the `groups` shard lock, and
    /// `take_groups` marks a group emitted under the same lock, so a row can
    /// never slip into a group between its removal and its marking.
    #[inline]
    fn group_entry(&self, key: GroupKey) -> Option<dashmap::mapref::one::RefMut<'_, GroupKey, GroupAccumulator>> {
        match self.groups.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(e) => Some(e.into_ref()),
            dashmap::mapref::entry::Entry::Vacant(v) => {
                if !self.emitted.is_empty() && self.emitted.contains(v.key()) {
                    self.late_drops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return None;
                }
                Some(v.insert(GroupAccumulator::new(self.n_aggs)))
            }
        }
    }

    /// Remove the given groups for early emission and mark them emitted.
    pub fn take_groups(&self, keys: &[GroupKey]) -> HashMap<GroupKey, GroupAccumulator> {
        let mut out = HashMap::with_capacity(keys.len());
        for key in keys {
            let removed = self.groups.remove_if(key, |k, _| {
                self.emitted.insert(k.clone());
                true
            });
            if let Some((k, v)) = removed {
                out.insert(k, v);
            }
        }
        out
    }

    /// Number of groups emitted early from this window.
    pub fn emitted_count(&self) -> usize {
        self.emitted.len()
    }

    /// Compact keys of the groups emitted early, for the shutdown checkpoint.
    /// Empty unless the job uses per-key closing (key_watermark).
    pub fn emitted_keys(&self) -> Vec<String> {
        self.emitted.iter().map(|k| k.compact_str().to_string()).collect()
    }

    /// Mark groups as already emitted (checkpoint restore). Later rows for
    /// them are dropped as late, exactly as before the restart.
    pub fn mark_emitted(&self, compact_keys: impl IntoIterator<Item = String>) {
        for c in compact_keys {
            self.emitted.insert(GroupKey::from_compact(c));
        }
    }

    /// Accumulate a record into the appropriate group (thread-safe).
    #[inline]
    pub fn accumulate(&self, key: GroupKey, agg_values: &[f64], weights: Option<&[f64]>) {
        self.total_records.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(mut entry) = self.group_entry(key) {
            entry.accumulate(agg_values, weights);
        }
    }

    /// Accumulate with string values for Last/First on Utf8 columns.
    #[inline]
    pub fn accumulate_with_strings(&self, key: GroupKey, agg_values: &[f64], weights: Option<&[f64]>, string_values: &[Option<&str>]) {
        self.total_records.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(mut entry) = self.group_entry(key) else { return };
        entry.accumulate(agg_values, weights);
        entry.update_strings(string_values);
    }

    /// Full-featured accumulate — handles Mid + CountDistinct + First/Last strings
    /// in one shared-store entry lookup. Gated on `has_mid || has_count_distinct
    /// || has_string_aggs` by the caller; the fast `accumulate` path stays
    /// untouched for pipelines that use only Sum/Min/Max/Avg/Count.
    ///
    /// - When `mid_ts` is `Some((event_ts, target_ts))`, every column's Mid
    ///   slot is updated. When None, plain accumulate is used.
    /// - When `is_distinct` is Some, CountDistinct columns marked in the mask
    ///   receive the corresponding entry from `string_values`.
    /// - `string_values` always drives First/Last for Utf8 source columns
    ///   (via `update_strings`), matching the existing has_string_aggs path.
    #[inline]
    pub fn accumulate_extended(
        &self,
        key: GroupKey,
        agg_values: &[f64],
        weights: Option<&[f64]>,
        string_values: &[Option<&str>],
        is_distinct: Option<&[bool]>,
        mid_ts: Option<(i64, i64)>,
    ) {
        self.total_records.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(mut entry) = self.group_entry(key) else { return };
        match mid_ts {
            Some((event_ts, target_ts)) => {
                entry.accumulate_with_event_ts(agg_values, weights, event_ts, target_ts);
            }
            None => entry.accumulate(agg_values, weights),
        }
        entry.update_strings(string_values);
        if let Some(mask) = is_distinct {
            entry.update_distinct(string_values, mask);
        }
    }

    /// Number of distinct groups in this window.
    #[inline]
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Total records accumulated.
    #[inline]
    pub fn total_records(&self) -> u64 {
        self.total_records.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Estimated memory usage in bytes.
    #[inline]
    pub fn estimated_memory_bytes(&self) -> usize {
        // Each DashMap entry: GroupKey (~120 bytes) + GroupAccumulator (~128 bytes) + overhead
        self.groups.len() * 300
    }

    /// Drain all groups into a standard HashMap (for flushing).
    /// Single-pass: iterate, capture key, release shard lock, then remove (Fix 3).
    pub fn drain_to_hashmap(&self) -> HashMap<GroupKey, GroupAccumulator> {
        let capacity = self.groups.len();
        let mut out = HashMap::with_capacity(capacity);
        // Iterate shards and remove in one pass — avoids double-iteration
        // by reading keys through iteration and removing immediately after
        // releasing the shard read lock.
        loop {
            // Pop one entry at a time — DashMap iter holds shard locks,
            // so we grab a key, drop the iter, then remove it.
            let key = {
                let mut iter = self.groups.iter();
                match iter.next() {
                    Some(entry) => entry.key().clone(),
                    None => break,
                }
                // iter dropped here, releasing shard lock
            };
            if let Some((k, v)) = self.groups.remove(&key) {
                out.insert(k, v);
            }
        }
        out
    }
}

impl crate::engine::window::MemoryEstimate for SharedWindowAggState {
    fn estimated_memory_bytes(&self) -> usize {
        self.groups.len() * 300
    }
}

/// Float64 copies of the Float32 columns among `indices` (`usize::MAX` = none).
fn widen_float32(batch: &RecordBatch, indices: &[usize]) -> Vec<Option<ArrayRef>> {
    indices.iter()
        .map(|&idx| {
            let col = (idx != usize::MAX).then(|| batch.column(idx))?;
            (col.data_type() == &DataType::Float32)
                .then(|| arrow::compute::cast(col, &DataType::Float64).ok())
                .flatten()
        })
        .collect()
}

// ─── Weight Accessor ───

/// Pre-downcast weight column accessor for weighted_avg.
/// Resolves Arrow column type once per batch — zero-cost per row.
struct WeightAccessor<'a> {
    i64_arr: Option<&'a Int64Array>,
    f64_arr: Option<&'a Float64Array>,
    i32_arr: Option<&'a Int32Array>,
    utf8_arr: Option<&'a StringArray>,
}

impl<'a> WeightAccessor<'a> {
    #[inline(always)]
    fn extract(&self, row: usize) -> f64 {
        if let Some(arr) = self.i64_arr {
            if arr.is_null(row) { 0.0 } else { arr.value(row) as f64 }
        } else if let Some(arr) = self.f64_arr {
            if arr.is_null(row) { 0.0 } else { arr.value(row) }
        } else if let Some(arr) = self.i32_arr {
            if arr.is_null(row) { 0.0 } else { arr.value(row) as f64 }
        } else if let Some(arr) = self.utf8_arr {
            if arr.is_null(row) { 0.0 } else { arr.value(row).parse::<f64>().unwrap_or(0.0) }
        } else {
            0.0
        }
    }
}

// ─── Batch Column Processor ───

/// Pre-computed column accessor for batch-oriented processing.
/// Resolves Arrow array downcasts once per batch instead of per-row.
#[allow(dead_code)]
enum ColumnAccessor {
    Utf8(usize),
    Int64(usize),
    Int32(usize),
    Float64(usize),
    Missing,
}

/// Pre-computed column reader that can extract f64 values from an Arrow array.
#[allow(dead_code)]
enum AggColumnReader {
    Int64(usize),
    Int32(usize),
    Float64(usize),
    Missing,
}

// ─── Compiled Aggregation Plan ───

/// Pre-compiled aggregation plan derived from YAML config.
/// Maps column names to their positions and functions.
///
/// Supports a high-performance batch processing API (`accumulate_batch`) that:
/// - Hashes group keys directly from Arrow column bytes (zero String allocation)
/// - Extracts aggregation values without intermediate Vec<f64>
/// - Processes entire batches with linear column access patterns
#[derive(Debug)]
pub struct AggPlan {
    /// Group-by column names.
    pub group_by_columns: Vec<String>,
    /// Aggregation specs: (source_column_name, function, output_column_name).
    pub agg_columns: Vec<(String, AggFunction, String)>,
    /// Weight column names parallel to agg_columns — Some(name) for weighted_avg, None otherwise.
    pub weight_column_names: Vec<Option<String>>,
    /// True if any aggregation uses weighted_avg (allows fast skip in hot path).
    pub has_weighted: bool,
    /// True if any aggregation uses Mid — when set, the per-row hot loop
    /// computes window_center = (wk.start + wk.end) / 2 and routes every
    /// column's accumulate through the event_ts-aware path.
    pub has_mid: bool,
    /// True if any aggregation uses CountDistinct — when set, the per-row loop
    /// extracts string values for CountDistinct columns and feeds them to per-
    /// group HashSets via the accumulate-with-distinct code path.
    pub has_count_distinct: bool,
    /// Tracks which agg columns have Utf8 source AND a type-preserving function
    /// (Sum/Min/Max/First/Last). Set on first batch in accumulate_batch_shared.
    /// Used to flush string values (First/Last only) as Utf8, not Float64.
    pub utf8_typed_mask: std::sync::Mutex<Option<Vec<bool>>>,
    /// Tracks which agg columns have Int32 source AND a type-preserving function
    /// (Sum/Min/Max/First/Last). Set on first batch. Ensures Int32 is flushed as
    /// Int32, not Float64.
    pub int32_typed_mask: std::sync::Mutex<Option<Vec<bool>>>,
    /// Tracks which agg columns have Int64 source AND a type-preserving function
    /// (Sum/Min/Max/First/Last). Set on first batch. Ensures Int64 is flushed as
    /// Int64, not Float64. Fixes the BQ proto-type mismatch regression from 4c0e9c0.
    pub int64_typed_mask: std::sync::Mutex<Option<Vec<bool>>>,
    /// Tracks which agg columns have Boolean source AND First/Last function.
    /// Set on first batch. Ensures Boolean is flushed as Boolean, not Float64.
    pub bool_typed_mask: std::sync::Mutex<Option<Vec<bool>>>,
}

impl AggPlan {
    /// Compile from YAML config.
    pub fn from_config(group_by: &[String], aggregations: &[AggregationSpec]) -> Self {
        let mut weight_column_names: Vec<Option<String>> = Vec::with_capacity(aggregations.len());
        let agg_columns: Vec<_> = aggregations.iter().map(|spec| {
            let func = AggFunction::from_spec(spec);
            let output = spec.output.clone().unwrap_or_else(|| spec.column.clone());
            weight_column_names.push(func.weight_column_name().map(|s| s.to_string()));
            (spec.column.clone(), func, output)
        }).collect();
        let has_weighted = weight_column_names.iter().any(|w| w.is_some());
        let has_mid = agg_columns.iter().any(|(_, f, _)| matches!(f, AggFunction::Mid));
        let has_count_distinct = agg_columns.iter().any(|(_, f, _)| matches!(f, AggFunction::CountDistinct));

        Self {
            group_by_columns: group_by.to_vec(),
            agg_columns,
            weight_column_names,
            has_weighted,
            has_mid,
            has_count_distinct,
            utf8_typed_mask: std::sync::Mutex::new(None),
            int32_typed_mask: std::sync::Mutex::new(None),
            int64_typed_mask: std::sync::Mutex::new(None),
            bool_typed_mask: std::sync::Mutex::new(None),
        }
    }

    /// Number of aggregation columns.
    #[inline]
    pub fn n_aggs(&self) -> usize {
        self.agg_columns.len()
    }

    /// ── BATCH ACCUMULATION API ──
    ///
    /// Process an entire RecordBatch at once. This is the primary hot path,
    /// optimized for zero per-row allocation:
    ///
    /// 1. Resolve column accessors once per batch
    /// 2. For each row: hash group key in-place from Arrow arrays (no String alloc)
    /// 3. Build compact key only on first encounter of each group
    /// 4. Accumulate agg values directly from arrow columns
    ///
    /// Returns the max event time found in the timestamp column (if provided).
    pub fn accumulate_batch(
        &self,
        batch: &RecordBatch,
        group_by_indices: &[usize],
        agg_indices: &[usize],
        timestamp_idx: Option<usize>,
        _window_state: &mut WindowAggState,
        window_assigner: &crate::engine::window::WindowAssigner,
        window_store: &mut crate::engine::window::WindowStore<WindowAggState>,
    ) -> i64 {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return 0;
        }
        let n_aggs = self.n_aggs();

        // ── Step 1: Resolve column accessors (once per batch) ──
        let group_cols: Vec<&dyn Array> = group_by_indices.iter()
            .map(|&idx| if idx == usize::MAX { batch.column(0).as_ref() } else { batch.column(idx).as_ref() })
            .collect();
        let group_sentinels: Vec<bool> = group_by_indices.iter()
            .map(|&idx| idx == usize::MAX)
            .collect();

        // Float32 inputs (Avro `float`) are widened to Float64 once per batch: the
        // readers below handle Float64/Int64/Int32, and a Float32 column used to
        // read as 0.
        let widened = widen_float32(batch, agg_indices);
        let agg_cols: Vec<&dyn Array> = agg_indices.iter().enumerate()
            .map(|(i, &idx)| match &widened[i] {
                Some(w) => w.as_ref(),
                None if idx == usize::MAX => batch.column(0).as_ref(),
                None => batch.column(idx).as_ref(),
            })
            .collect();
        let agg_sentinels: Vec<bool> = agg_indices.iter()
            .map(|&idx| idx == usize::MAX)
            .collect();

        // Pre-downcast agg columns for fast inner loop
        let agg_i64: Vec<Option<&Int64Array>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int64Array>())
            .collect();
        let agg_f64: Vec<Option<&Float64Array>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Float64Array>())
            .collect();
        let agg_i32: Vec<Option<&Int32Array>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int32Array>())
            .collect();
        let agg_bool: Vec<Option<&BooleanArray>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<BooleanArray>())
            .collect();

        // ── Weight column resolution for weighted_avg (once per batch) ──
        let weight_accessors: Vec<Option<WeightAccessor>> = if self.has_weighted {
            self.weight_column_names.iter().map(|wname| {
                wname.as_ref().and_then(|name| {
                    batch.schema().index_of(name).ok().map(|idx| {
                        let col = batch.column(idx);
                        WeightAccessor {
                            i64_arr: col.as_any().downcast_ref::<Int64Array>(),
                            f64_arr: col.as_any().downcast_ref::<Float64Array>(),
                            i32_arr: col.as_any().downcast_ref::<Int32Array>(),
                            utf8_arr: col.as_any().downcast_ref::<StringArray>(),
                        }
                    })
                })
            }).collect()
        } else {
            Vec::new()
        };

        // Pre-downcast group columns
        let grp_utf8: Vec<Option<&StringArray>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<StringArray>())
            .collect();
        let grp_i64: Vec<Option<&Int64Array>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int64Array>())
            .collect();
        let grp_i32: Vec<Option<&Int32Array>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int32Array>())
            .collect();
        // UInt64 keys (e.g. H3 cell ids): without this an unsigned key fell
        // through to NULL and every row collapsed into one group.
        let grp_u64: Vec<Option<&UInt64Array>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<UInt64Array>())
            .collect();

        // Pre-downcast timestamp column — reads directly from Arrow array (Fix 2)
        let ts_col = timestamp_idx.map(|idx| batch.column(idx).clone());
        let ts_accessor = TimestampAccessor::resolve(&ts_col);

        let mut max_event_time: i64 = 0;

        // Reusable buffers (allocated once, reused across rows within this batch)
        let mut agg_buf: SmallVec<[f64; 8]> = SmallVec::with_capacity(n_aggs);
        let mut weight_buf: SmallVec<[f64; 8]> = if self.has_weighted {
            SmallVec::with_capacity(n_aggs)
        } else {
            SmallVec::new()
        };
        let mut compact_buf = String::with_capacity(256);

        // ── Step 2: Per-row processing ──
        for row in 0..num_rows {
            // Extract event time — zero-copy, direct Arrow array read
            let event_ts = ts_accessor.event_ts(row);
            if event_ts > max_event_time {
                max_event_time = event_ts;
            }

            // ── Hash group key in-place (zero-allocation) ──
            compact_buf.clear();

            for (i, _col) in group_cols.iter().enumerate() {
                if group_sentinels[i] {
                    compact_buf.push_str(NULL_MARKER); // sentinel → no data value → NULL in output
                    compact_buf.push('\x00');
                    continue;
                }

                if let Some(utf8) = grp_utf8[i] {
                    if utf8.is_null(row) {
                        compact_buf.push_str(NULL_MARKER);
                    } else {
                        let val = utf8.value(row);
                        compact_buf.push_str(val);
                    }
                } else if let Some(i64_arr) = grp_i64[i] {
                    if i64_arr.is_null(row) {
                        compact_buf.push_str(NULL_MARKER);
                    } else {
                        let v = i64_arr.value(row);
                        // Fast integer to string without allocation via itoa
                        use std::fmt::Write;
                        let _ = write!(compact_buf, "{}", v);
                    }
                } else if let Some(i32_arr) = grp_i32[i] {
                    if i32_arr.is_null(row) {
                        compact_buf.push_str(NULL_MARKER);
                    } else {
                        let v = i32_arr.value(row);
                        use std::fmt::Write;
                        let _ = write!(compact_buf, "{}", v);
                    }
                } else if let Some(u64_arr) = grp_u64[i] {
                    if u64_arr.is_null(row) {
                        compact_buf.push_str(NULL_MARKER);
                    } else {
                        let v = u64_arr.value(row);
                        use std::fmt::Write;
                        let _ = write!(compact_buf, "{}", v);
                    }
                } else {
                    compact_buf.push_str(NULL_MARKER);
                }
                compact_buf.push('\x00');
            }

            // Hash the compact key string, the same bytes GroupKey::from_compact
            // hashes when a checkpoint is restored. Hashing the typed values
            // instead gave restored keys a different hash, so they never
            // matched live keys and each restored group was emitted twice.
            let key_hash = GroupKey::hash_compact(&compact_buf);

            // ── Extract agg values (zero allocation — reuse SmallVec buffer) ──
            // Null cells and absent-column sentinels are written as f64::NAN so
            // ColumnAccumulator::accumulate() skips them entirely (SQL null
            // semantics): a null contributes nothing to Sum/Avg/Min/Max/First/
            // Last and does not inflate the Avg denominator. Reading them as 0.0
            // (the pre-rebase 2.0.1 behavior) wrongly counted nulls as zeros.
            agg_buf.clear();
            for i in 0..n_aggs {
                if agg_sentinels[i] {
                    agg_buf.push(f64::NAN);
                    continue;
                }
                let v = if let Some(arr) = agg_i64[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row) as f64 }
                } else if let Some(arr) = agg_f64[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row) }
                } else if let Some(arr) = agg_i32[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row) as f64 }
                } else if let Some(arr) = agg_bool[i] {
                    if arr.is_null(row) { f64::NAN } else { if arr.value(row) { 1.0 } else { 0.0 } }
                } else {
                    f64::NAN
                };
                agg_buf.push(v);
            }

            // ── Extract weight values for weighted_avg columns ──
            let weights = if self.has_weighted {
                weight_buf.clear();
                for i in 0..n_aggs {
                    let w = if let Some(Some(ref accessor)) = weight_accessors.get(i) {
                        accessor.extract(row)
                    } else {
                        0.0 // non-weighted column — weight=0 means normal accumulate
                    };
                    weight_buf.push(w);
                }
                Some(weight_buf.as_slice())
            } else {
                None
            };

            // ── Assign to window and accumulate (deferred clone — Fix 1) ──
            if window_assigner.is_tumbling() {
                let wk = window_assigner.assign_tumbling(event_ts);
                let agg_state = window_store.get_or_insert_with(wk, || WindowAggState::new(n_aggs));
                agg_state.accumulate_with_hash(key_hash, &compact_buf, &agg_buf, weights);
            } else {
                // Hop windows assign to multiple windows — need owned key for all but first
                let key = GroupKey::from_hash_and_compact(key_hash, compact_buf.clone());
                window_assigner.assign_hop(event_ts, |wk| {
                    let agg_state = window_store.get_or_insert_with(wk, || WindowAggState::new(n_aggs));
                    agg_state.accumulate(key.clone(), &agg_buf, weights);
                });
            }
        }

        // Advance watermark once per batch (not per row) — saves one
        // HashMap/BTreeMap probe per record on the hot path.
        window_store.advance_watermark(max_event_time);

        max_event_time
    }

    /// Build the output Arrow schema for a flushed window.
    ///
    /// Schema: [group_by_cols..., agg_output_cols..., win_start, win_end]
    pub fn output_schema(&self) -> Schema {
        let mut fields: Vec<Field> = Vec::with_capacity(self.group_by_columns.len() + self.agg_columns.len() + 3);

        // Group-by columns (all UTF8 for now)
        for col in &self.group_by_columns {
            fields.push(Field::new(col, DataType::Utf8, true));
        }

        // Aggregation output columns
        let utf8_mask = self.utf8_typed_mask.lock().unwrap();
        let i32_mask  = self.int32_typed_mask.lock().unwrap();
        let i64_mask  = self.int64_typed_mask.lock().unwrap();
        let bool_mask = self.bool_typed_mask.lock().unwrap();
        for (i, (_, func, output)) in self.agg_columns.iter().enumerate() {
            let is_string = utf8_mask.as_ref().map_or(false, |m| m.get(i).copied().unwrap_or(false));
            let is_i32    = i32_mask.as_ref().map_or(false,  |m| m.get(i).copied().unwrap_or(false));
            let is_i64    = i64_mask.as_ref().map_or(false,  |m| m.get(i).copied().unwrap_or(false));
            let is_bool   = bool_mask.as_ref().map_or(false, |m| m.get(i).copied().unwrap_or(false));
            let dt = if is_string {
                DataType::Utf8
            } else if is_bool {
                DataType::Boolean
            } else if is_i32 {
                DataType::Int32
            } else if is_i64 {
                DataType::Int64
            } else {
                match func {
                    AggFunction::Count | AggFunction::CountDistinct => DataType::Int64,
                    _ => DataType::Float64,
                }
            };
            fields.push(Field::new(output, dt, true));
        }

        // Window metadata
        fields.push(Field::new("win_start", DataType::Int64, false));
        fields.push(Field::new("win_end", DataType::Int64, false));
        // Flink-compatible win_time: last valid millisecond inside the window (win_end_ms - 1).
        fields.push(Field::new("win_time", DataType::Int64, false));

        Schema::new(fields)
    }

    /// Flush a WindowAggState into an Arrow RecordBatch.
    ///
    /// Each group becomes one row with: [group_by_values..., agg_results..., win_start, win_end].
    pub fn flush_to_batch(
        &self,
        state: &WindowAggState,
        win_start: i64,
        win_end: i64,
    ) -> Result<RecordBatch, arrow::error::ArrowError> {
        let n_groups = state.groups.len();
        if n_groups == 0 {
            return Ok(RecordBatch::new_empty(Arc::new(self.output_schema())));
        }

        let n_group_cols = self.group_by_columns.len();
        let n_agg_cols = self.agg_columns.len();

        // Pre-allocate builders
        let mut group_builders: Vec<StringBuilder> = (0..n_group_cols)
            .map(|_| StringBuilder::with_capacity(n_groups, n_groups * 16))
            .collect();

        // Lock all four masks once; compute both builders and col_kind before releasing.
        let (agg_builders, col_kind) = {
            let u8m   = self.utf8_typed_mask.lock().unwrap();
            let i32m  = self.int32_typed_mask.lock().unwrap();
            let i64m  = self.int64_typed_mask.lock().unwrap();
            let boolm = self.bool_typed_mask.lock().unwrap();
            let mut builders: Vec<Box<dyn ArrayBuilder>> = Vec::with_capacity(n_agg_cols);
            let mut kinds: Vec<u8> = Vec::with_capacity(n_agg_cols);
            for (i, (_, func, _)) in self.agg_columns.iter().enumerate() {
                let is_utf8  = u8m.as_ref().map_or(false,   |m| m.get(i).copied().unwrap_or(false));
                let is_i32   = i32m.as_ref().map_or(false,  |m| m.get(i).copied().unwrap_or(false));
                let is_i64   = i64m.as_ref().map_or(false,  |m| m.get(i).copied().unwrap_or(false));
                let is_bool  = boolm.as_ref().map_or(false, |m| m.get(i).copied().unwrap_or(false));
                // Count AND CountDistinct both return integer cardinalities → kind 4 (Int64).
                let is_count = matches!(func, AggFunction::Count | AggFunction::CountDistinct);
                let kind: u8 = if is_utf8 { 1 } else if is_i32 { 2 } else if is_i64 { 3 } else if is_count { 4 } else if is_bool { 5 } else { 0 };
                kinds.push(kind);
                builders.push(match kind {
                    1 => Box::new(StringBuilder::with_capacity(n_groups, n_groups * 16)) as Box<dyn ArrayBuilder>,
                    2 => Box::new(Int32Builder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                    3 | 4 => Box::new(Int64Builder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                    5 => Box::new(BooleanBuilder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                    _ => Box::new(Float64Builder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                });
            }
            (builders, kinds)
        };
        let mut agg_builders = agg_builders;

        let mut win_start_builder = Int64Builder::with_capacity(n_groups);
        let mut win_end_builder = Int64Builder::with_capacity(n_groups);
        let mut win_time_builder = Int64Builder::with_capacity(n_groups);

        // Populate from groups
        for (key, acc) in &state.groups {
            // Split compact key back into individual values
            let values: Vec<&str> = key.split_values().collect();
            for (i, val) in values.iter().enumerate() {
                if i < n_group_cols {
                    // NULL_MARKER (\x01) → Arrow null. Empty segment → empty string "".
                    if *val == NULL_MARKER {
                        group_builders[i].append_null();
                    } else {
                        group_builders[i].append_value(val);
                    }
                }
            }
            // Pad with nulls if the compact key has fewer segments than expected group columns
            for i in values.len()..n_group_cols {
                group_builders[i].append_null();
            }

            // Aggregation results
            for (i, (_, func, _)) in self.agg_columns.iter().enumerate() {
                match col_kind[i] {
                    1 => {
                        let builder = agg_builders[i].as_any_mut().downcast_mut::<StringBuilder>().unwrap();
                        match &acc.string_columns[i] {
                            Some(s) => builder.append_value(s),
                            None => builder.append_null(),
                        }
                    }
                    2 => { agg_builders[i].as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(acc.columns[i].result(func) as i32); }
                    3 | 4 => { agg_builders[i].as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(acc.columns[i].result(func) as i64); }
                    5 => { agg_builders[i].as_any_mut().downcast_mut::<BooleanBuilder>().unwrap().append_value(acc.columns[i].result(func) != 0.0); }
                    _ => { agg_builders[i].as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_value(acc.columns[i].result(func)); }
                }
            }

            win_start_builder.append_value(win_start);
            win_end_builder.append_value(win_end);
            // Flink semantics: win_time is the last valid millisecond inside the window.
            win_time_builder.append_value(win_end * 1_000 - 1);
        }

        // Build arrays
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(n_group_cols + n_agg_cols + 3);

        for b in &mut group_builders {
            columns.push(Arc::new(b.finish()));
        }
        for b in &mut agg_builders {
            columns.push(b.finish());
        }
        columns.push(Arc::new(win_start_builder.finish()));
        columns.push(Arc::new(win_end_builder.finish()));
        columns.push(Arc::new(win_time_builder.finish()));

        let schema = Arc::new(self.output_schema());
        RecordBatch::try_new(schema, columns)
    }
}

impl AggPlan {
    /// Shared-state batch accumulation — writes to a `SharedWindowStore` for
    /// concurrent global aggregation across all partitions.
    ///
    /// Identical hot-path logic to `accumulate_batch`, but uses:
    /// - `SharedWindowStore::get_or_create_window()` (returns `Option<Arc<SharedWindowAggState>>`, None if window already flushed)
    /// - `SharedWindowAggState::accumulate()` (DashMap entry-based, thread-safe)
    /// - `SharedWindowStore::advance_watermark_for_partition()` (per-partition, min-based)
    pub fn accumulate_batch_shared(
        &self,
        batch: &RecordBatch,
        group_by_indices: &[usize],
        agg_indices: &[usize],
        timestamp_idx: Option<usize>,
        window_assigner: &crate::engine::window::WindowAssigner,
        shared_store: &crate::engine::window::SharedWindowStore,
        partition: usize,
    ) -> i64 {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return 0;
        }
        let n_aggs = self.n_aggs();

        // ── Step 1: Resolve column accessors (once per batch) ──
        let group_cols: Vec<&dyn Array> = group_by_indices.iter()
            .map(|&idx| if idx == usize::MAX { batch.column(0).as_ref() } else { batch.column(idx).as_ref() })
            .collect();
        let group_sentinels: Vec<bool> = group_by_indices.iter()
            .map(|&idx| idx == usize::MAX)
            .collect();

        // Float32 inputs (Avro `float`) are widened to Float64 once per batch: the
        // readers below handle Float64/Int64/Int32, and a Float32 column used to
        // read as 0.
        let widened = widen_float32(batch, agg_indices);
        let agg_cols: Vec<&dyn Array> = agg_indices.iter().enumerate()
            .map(|(i, &idx)| match &widened[i] {
                Some(w) => w.as_ref(),
                None if idx == usize::MAX => batch.column(0).as_ref(),
                None => batch.column(idx).as_ref(),
            })
            .collect();
        let agg_sentinels: Vec<bool> = agg_indices.iter()
            .map(|&idx| idx == usize::MAX)
            .collect();

        // Pre-downcast agg columns
        let agg_i64: Vec<Option<&Int64Array>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int64Array>())
            .collect();
        let agg_f64: Vec<Option<&Float64Array>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Float64Array>())
            .collect();
        let agg_i32: Vec<Option<&Int32Array>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int32Array>())
            .collect();
        let agg_utf8: Vec<Option<&StringArray>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<StringArray>())
            .collect();
        let agg_bool: Vec<Option<&BooleanArray>> = agg_cols.iter()
            .map(|c| c.as_any().downcast_ref::<BooleanArray>())
            .collect();

        // ── Weight column resolution for weighted_avg (once per batch) ──
        let weight_accessors: Vec<Option<WeightAccessor>> = if self.has_weighted {
            self.weight_column_names.iter().map(|wname| {
                wname.as_ref().and_then(|name| {
                    batch.schema().index_of(name).ok().map(|idx| {
                        let col = batch.column(idx);
                        WeightAccessor {
                            i64_arr: col.as_any().downcast_ref::<Int64Array>(),
                            f64_arr: col.as_any().downcast_ref::<Float64Array>(),
                            i32_arr: col.as_any().downcast_ref::<Int32Array>(),
                            utf8_arr: col.as_any().downcast_ref::<StringArray>(),
                        }
                    })
                })
            }).collect()
        } else {
            Vec::new()
        };

        // Pre-downcast group columns
        let grp_utf8: Vec<Option<&StringArray>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<StringArray>())
            .collect();
        let grp_i64: Vec<Option<&Int64Array>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int64Array>())
            .collect();
        let grp_i32: Vec<Option<&Int32Array>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<Int32Array>())
            .collect();
        // UInt64 keys (e.g. H3 cell ids): without this an unsigned key fell
        // through to NULL and every row collapsed into one group.
        let grp_u64: Vec<Option<&UInt64Array>> = group_cols.iter()
            .map(|c| c.as_any().downcast_ref::<UInt64Array>())
            .collect();

        // Pre-downcast timestamp column — reads directly from Arrow array (Fix 2)
        let ts_col = timestamp_idx.map(|idx| batch.column(idx).clone());
        let ts_accessor = TimestampAccessor::resolve(&ts_col);

        // ── Detect column types for Last/First columns (once per plan, cached) ──
        // All three masks are set atomically from the same batch to stay consistent.
        let utf8_last: Vec<bool> = {
            let mut u8g   = self.utf8_typed_mask.lock().unwrap();
            let mut i32g  = self.int32_typed_mask.lock().unwrap();
            let mut i64g  = self.int64_typed_mask.lock().unwrap();
            let mut boolg = self.bool_typed_mask.lock().unwrap();
            if let Some(ref mask) = *u8g {
                mask.clone()
            } else {
                // SQL rule: output type = input type for any reductive function.
                // Sum/Min/Max preserve the source column's Arrow type (Int32/Int64/Float64).
                // First/Last also preserve source type. Avg/WeightedAvg/Expr/Count always
                // produce Float64 or Int64 regardless of source type and are not masked here.
                // Sum/Min/Max/First/Last/Mid preserve the source column's Arrow type.
                // Count/Avg/WeightedAvg/Expr/CountDistinct always produce Float64 or Int64
                // regardless of source type and are not masked here.
                let is_type_preserving = |func: &AggFunction| matches!(
                    func,
                    AggFunction::Sum | AggFunction::Min | AggFunction::Max
                        | AggFunction::First | AggFunction::Last | AggFunction::Mid
                );
                let utf8_mask: Vec<bool> = (0..n_aggs).map(|i| {
                    agg_utf8[i].is_some() && is_type_preserving(&self.agg_columns[i].1)
                }).collect();
                let i32_mask: Vec<bool> = (0..n_aggs).map(|i| {
                    agg_i32[i].is_some() && !agg_utf8[i].is_some()
                        && is_type_preserving(&self.agg_columns[i].1)
                }).collect();
                let i64_mask: Vec<bool> = (0..n_aggs).map(|i| {
                    agg_i64[i].is_some() && !agg_utf8[i].is_some() && !agg_i32[i].is_some()
                        && is_type_preserving(&self.agg_columns[i].1)
                }).collect();
                // Boolean only meaningful for First/Last — sum/min/max of booleans as f64
                // then reconverted to bool produces nonsensical results.
                let bool_mask: Vec<bool> = (0..n_aggs).map(|i| {
                    agg_bool[i].is_some()
                        && matches!(self.agg_columns[i].1, AggFunction::First | AggFunction::Last)
                }).collect();
                *i32g  = Some(i32_mask);
                *i64g  = Some(i64_mask);
                *boolg = Some(bool_mask);
                *u8g   = Some(utf8_mask.clone());
                utf8_mask
            }
        };
        let has_string_aggs = utf8_last.iter().any(|&b| b);

        // ── Mid + CountDistinct wiring ──
        // is_distinct[i] == true when the i-th agg column is a CountDistinct — its
        // string values are extracted into `string_buf` (regardless of source type)
        // and fed to the per-group HashSet via update_distinct.
        let is_distinct_mask: Vec<bool> = self.agg_columns.iter()
            .map(|(_, f, _)| matches!(f, AggFunction::CountDistinct))
            .collect();
        let use_extended = self.has_mid || self.has_count_distinct || has_string_aggs;
        // When any extended-path signal is set, we need a full-width string_buf so
        // both First/Last-Utf8 AND CountDistinct columns can share it.
        let need_string_buf = has_string_aggs || self.has_count_distinct;

        let mut max_event_time: i64 = 0;
        let mut agg_buf: SmallVec<[f64; 8]> = SmallVec::with_capacity(n_aggs);
        let mut weight_buf: SmallVec<[f64; 8]> = if self.has_weighted {
            SmallVec::with_capacity(n_aggs)
        } else {
            SmallVec::new()
        };
        let mut string_buf: Vec<Option<&str>> = if need_string_buf {
            vec![None; n_aggs]
        } else {
            Vec::new()
        };
        let mut compact_buf = String::with_capacity(256);

        // ── Step 2: Per-row processing ──
        for row in 0..num_rows {
            let event_ts = ts_accessor.event_ts(row);
            if event_ts > max_event_time {
                max_event_time = event_ts;
            }

            // Hash group key in-place
            compact_buf.clear();

            for (i, _col) in group_cols.iter().enumerate() {
                if group_sentinels[i] {
                    compact_buf.push_str(NULL_MARKER); // sentinel → NULL in output
                    compact_buf.push('\x00');
                    continue;
                }
                if let Some(utf8) = grp_utf8[i] {
                    if utf8.is_null(row) { compact_buf.push_str(NULL_MARKER); }
                    else { let val = utf8.value(row); compact_buf.push_str(val); }
                } else if let Some(i64_arr) = grp_i64[i] {
                    if i64_arr.is_null(row) { compact_buf.push_str(NULL_MARKER); }
                    else { let v = i64_arr.value(row); use std::fmt::Write; let _ = write!(compact_buf, "{}", v); }
                } else if let Some(i32_arr) = grp_i32[i] {
                    if i32_arr.is_null(row) { compact_buf.push_str(NULL_MARKER); }
                    else { let v = i32_arr.value(row); use std::fmt::Write; let _ = write!(compact_buf, "{}", v); }
                } else if let Some(u64_arr) = grp_u64[i] {
                    if u64_arr.is_null(row) { compact_buf.push_str(NULL_MARKER); }
                    else { let v = u64_arr.value(row); use std::fmt::Write; let _ = write!(compact_buf, "{}", v); }
                } else {
                    compact_buf.push_str(NULL_MARKER);
                }
                compact_buf.push('\x00');
            }

            // Hash the compact key string, the same bytes GroupKey::from_compact
            // hashes when a checkpoint is restored. Hashing the typed values
            // instead gave restored keys a different hash, so they never
            // matched live keys and each restored group was emitted twice.
            let key_hash = GroupKey::hash_compact(&compact_buf);

            // Extract agg values. Null cells and absent-column sentinels become
            // f64::NAN so accumulate() skips them (SQL null semantics) instead of
            // counting them as 0.0. An unparseable Utf8 agg value is likewise NaN.
            agg_buf.clear();
            for i in 0..n_aggs {
                if agg_sentinels[i] { agg_buf.push(f64::NAN); continue; }
                let v = if let Some(arr) = agg_i64[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row) as f64 }
                } else if let Some(arr) = agg_f64[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row) }
                } else if let Some(arr) = agg_i32[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row) as f64 }
                } else if let Some(arr) = agg_utf8[i] {
                    if arr.is_null(row) { f64::NAN } else { arr.value(row).parse::<f64>().unwrap_or(f64::NAN) }
                } else if let Some(arr) = agg_bool[i] {
                    if arr.is_null(row) { f64::NAN } else { if arr.value(row) { 1.0 } else { 0.0 } }
                } else { f64::NAN };
                agg_buf.push(v);
            }

            // ── Extract weight values for weighted_avg columns ──
            let weights = if self.has_weighted {
                weight_buf.clear();
                for i in 0..n_aggs {
                    let w = if let Some(Some(ref accessor)) = weight_accessors.get(i) {
                        accessor.extract(row)
                    } else {
                        0.0
                    };
                    weight_buf.push(w);
                }
                Some(weight_buf.as_slice())
            } else {
                None
            };

            // ── Extract string values for Utf8 Last/First AND CountDistinct columns ──
            // Feeds both `update_strings` (First/Last on Utf8) and `update_distinct`
            // (CountDistinct HashSet population) via a single per-row extraction.
            if need_string_buf {
                for i in 0..n_aggs {
                    string_buf[i] = if utf8_last[i] || is_distinct_mask[i] {
                        agg_utf8[i].and_then(|arr| {
                            if arr.is_null(row) { None } else { Some(arr.value(row)) }
                        })
                    } else {
                        None
                    };
                }
            }

            // ── Assign to window and accumulate (shared store, deferred clone — Fix 1) ──
            if window_assigner.is_tumbling() {
                let wk = window_assigner.assign_tumbling(event_ts);
                if let Some(agg_state) = shared_store.get_or_create_window(wk) {
                    let key = GroupKey::from_hash_and_compact(key_hash, compact_buf.clone());
                    if use_extended {
                        let mid_ts = if self.has_mid {
                            Some((event_ts, (wk.start + wk.end) / 2))
                        } else {
                            None
                        };
                        let is_distinct = if self.has_count_distinct {
                            Some(is_distinct_mask.as_slice())
                        } else {
                            None
                        };
                        agg_state.accumulate_extended(key, &agg_buf, weights, &string_buf, is_distinct, mid_ts);
                    } else {
                        agg_state.accumulate(key, &agg_buf, weights);
                    }
                }
            } else {
                let key = GroupKey::from_hash_and_compact(key_hash, compact_buf.clone());
                if use_extended {
                    let string_buf_clone = string_buf.clone();
                    let has_mid = self.has_mid;
                    let has_cd = self.has_count_distinct;
                    let mask_slice = is_distinct_mask.clone();
                    window_assigner.assign_hop(event_ts, |wk| {
                        if let Some(agg_state) = shared_store.get_or_create_window(wk) {
                            let mid_ts = if has_mid { Some((event_ts, (wk.start + wk.end) / 2)) } else { None };
                            let is_distinct = if has_cd { Some(mask_slice.as_slice()) } else { None };
                            agg_state.accumulate_extended(key.clone(), &agg_buf, weights, &string_buf_clone, is_distinct, mid_ts);
                        }
                    });
                } else {
                    window_assigner.assign_hop(event_ts, |wk| {
                        if let Some(agg_state) = shared_store.get_or_create_window(wk) {
                            agg_state.accumulate(key.clone(), &agg_buf, weights);
                        }
                    });
                }
            }
        }

        // Advance watermark once per batch (not per row) — eliminates
        // one DashMap entry probe per record on the shared hot path.
        shared_store.advance_watermark_for_partition(partition, max_event_time);

        max_event_time
    }

    /// Flush a `SharedWindowAggState` into an Arrow RecordBatch.
    /// Drains the DashMap and converts to rows.
    pub fn flush_shared_to_batch(
        &self,
        state: &SharedWindowAggState,
        win_start: i64,
        win_end: i64,
    ) -> Result<RecordBatch, arrow::error::ArrowError> {
        self.groups_to_batch(state.drain_to_hashmap(), win_start, win_end)
    }

    /// Materialize a set of groups (drained or taken early) into a RecordBatch.
    pub fn groups_to_batch(
        &self,
        groups: HashMap<GroupKey, GroupAccumulator>,
        win_start: i64,
        win_end: i64,
    ) -> Result<RecordBatch, arrow::error::ArrowError> {
        let n_groups = groups.len();
        if n_groups == 0 {
            return Ok(RecordBatch::new_empty(Arc::new(self.output_schema())));
        }

        let n_group_cols = self.group_by_columns.len();

        let mut group_builders: Vec<StringBuilder> = (0..n_group_cols)
            .map(|_| StringBuilder::with_capacity(n_groups, n_groups * 16))
            .collect();

        // Lock all four masks once; compute builders and col_kind (0=f64,1=utf8,2=i32,3=i64,4=count,5=bool)
        let (mut agg_builders, col_kind) = {
            let u8m   = self.utf8_typed_mask.lock().unwrap();
            let i32m  = self.int32_typed_mask.lock().unwrap();
            let i64m  = self.int64_typed_mask.lock().unwrap();
            let boolm = self.bool_typed_mask.lock().unwrap();
            let mut builders: Vec<Box<dyn ArrayBuilder>> = Vec::with_capacity(self.agg_columns.len());
            let mut kinds: Vec<u8> = Vec::with_capacity(self.agg_columns.len());
            for (i, (_, func, _)) in self.agg_columns.iter().enumerate() {
                let is_utf8  = u8m.as_ref().map_or(false,   |m| m.get(i).copied().unwrap_or(false));
                let is_i32   = i32m.as_ref().map_or(false,  |m| m.get(i).copied().unwrap_or(false));
                let is_i64   = i64m.as_ref().map_or(false,  |m| m.get(i).copied().unwrap_or(false));
                let is_bool  = boolm.as_ref().map_or(false, |m| m.get(i).copied().unwrap_or(false));
                // Count AND CountDistinct both return integer cardinalities → kind 4 (Int64).
                let is_count = matches!(func, AggFunction::Count | AggFunction::CountDistinct);
                let kind: u8 = if is_utf8 { 1 } else if is_i32 { 2 } else if is_i64 { 3 } else if is_count { 4 } else if is_bool { 5 } else { 0 };
                kinds.push(kind);
                builders.push(match kind {
                    1 => Box::new(StringBuilder::with_capacity(n_groups, n_groups * 16)) as Box<dyn ArrayBuilder>,
                    2 => Box::new(Int32Builder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                    3 | 4 => Box::new(Int64Builder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                    5 => Box::new(BooleanBuilder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                    _ => Box::new(Float64Builder::with_capacity(n_groups)) as Box<dyn ArrayBuilder>,
                });
            }
            (builders, kinds)
        };

        let mut win_start_builder = Int64Builder::with_capacity(n_groups);
        let mut win_end_builder = Int64Builder::with_capacity(n_groups);
        let mut win_time_builder = Int64Builder::with_capacity(n_groups);

        for (key, acc) in &groups {
            let values: Vec<&str> = key.split_values().collect();
            for (i, val) in values.iter().enumerate() {
                if i < n_group_cols {
                    // NULL_MARKER (\x01) → Arrow null. Empty segment → empty string "".
                    if *val == NULL_MARKER {
                        group_builders[i].append_null();
                    } else {
                        group_builders[i].append_value(val);
                    }
                }
            }
            for i in values.len()..n_group_cols { group_builders[i].append_null(); }

            for (i, (_, func, _)) in self.agg_columns.iter().enumerate() {
                match col_kind[i] {
                    1 => {
                        let builder = agg_builders[i].as_any_mut().downcast_mut::<StringBuilder>().unwrap();
                        match &acc.string_columns[i] {
                            Some(s) => builder.append_value(s),
                            None => builder.append_null(),
                        }
                    }
                    2 => {
                        let result = acc.columns[i].result(func);
                        agg_builders[i].as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(result as i32);
                    }
                    3 | 4 => {
                        let result = acc.columns[i].result(func);
                        agg_builders[i].as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(result as i64);
                    }
                    5 => {
                        let result = acc.columns[i].result(func);
                        agg_builders[i].as_any_mut().downcast_mut::<BooleanBuilder>().unwrap().append_value(result != 0.0);
                    }
                    _ => {
                        let result = acc.columns[i].result(func);
                        agg_builders[i].as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_value(result);
                    }
                }
            }

            win_start_builder.append_value(win_start);
            win_end_builder.append_value(win_end);
            // Flink semantics: win_time is the last valid millisecond inside the window.
            win_time_builder.append_value(win_end * 1_000 - 1);
        }

        let mut columns: Vec<Arc<dyn Array>> = Vec::new();
        for b in &mut group_builders { columns.push(Arc::new(b.finish())); }
        for b in &mut agg_builders { columns.push(b.finish()); }
        columns.push(Arc::new(win_start_builder.finish()));
        columns.push(Arc::new(win_end_builder.finish()));
        columns.push(Arc::new(win_time_builder.finish()));

        RecordBatch::try_new(Arc::new(self.output_schema()), columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_accumulator_sum() {
        let mut acc = ColumnAccumulator::default();
        acc.accumulate(10.0);
        acc.accumulate(20.0);
        acc.accumulate(30.0);

        assert_eq!(acc.result(&AggFunction::Sum), 60.0);
        assert_eq!(acc.result(&AggFunction::Count), 3.0);
        assert_eq!(acc.result(&AggFunction::Min), 10.0);
        assert_eq!(acc.result(&AggFunction::Max), 30.0);
        assert_eq!(acc.result(&AggFunction::Avg), 20.0);
        assert_eq!(acc.result(&AggFunction::First), 10.0);
        assert_eq!(acc.result(&AggFunction::Last), 30.0);
    }

    #[test]
    fn test_expr_parsing() {
        let (m, d) = parse_sum_expr("SUM * 8.0 / (1000 * 60)");
        assert_eq!(m, 8.0);
        assert_eq!(d, 60000.0);

        let (m, d) = parse_sum_expr("SUM");
        assert_eq!(m, 1.0);
        assert_eq!(d, 1.0);

        let (m, d) = parse_sum_expr("SUM * 100 / 3600");
        assert_eq!(m, 100.0);
        assert_eq!(d, 3600.0);
    }

    #[test]
    fn test_expr_result() {
        let mut acc = ColumnAccumulator::default();
        acc.accumulate(60000.0);

        let func = AggFunction::Expr {
            expr: "SUM * 8.0 / (1000 * 60)".into(),
            multiplier: 8.0,
            divisor: 60000.0,
        };
        assert!((acc.result(&func) - 8.0).abs() < 0.001);
    }

    #[test]
    fn test_accumulate_skips_nan_null_sentinel() {
        // NaN inputs must not touch sum/count/min/max — SQL null semantics.
        let mut acc = ColumnAccumulator::default();
        acc.accumulate(10.0);
        acc.accumulate(f64::NAN);
        acc.accumulate(20.0);
        assert_eq!(acc.result(&AggFunction::Sum), 30.0, "NaN must not contribute to sum");
        assert_eq!(acc.result(&AggFunction::Count), 2.0, "NaN must not be counted");
        assert_eq!(acc.result(&AggFunction::Min), 10.0, "NaN must not become new min");
        assert_eq!(acc.result(&AggFunction::Max), 20.0, "NaN must not become new max");
    }

    #[test]
    fn test_mid_picks_row_closest_to_center() {
        // Window [100, 200] → center 150. Values at ts=105, 148, 195. Mid picks 148.
        let mut acc = ColumnAccumulator::default();
        acc.accumulate_with_event_ts(1.0, 105, 150);
        acc.accumulate_with_event_ts(2.0, 148, 150);
        acc.accumulate_with_event_ts(3.0, 195, 150);
        assert_eq!(acc.result(&AggFunction::Mid), 2.0, "Mid must pick value at row closest to center");
        // First-arrival tie-break: two rows equidistant from center → first wins.
        let mut acc2 = ColumnAccumulator::default();
        acc2.accumulate_with_event_ts(7.0, 140, 150);
        acc2.accumulate_with_event_ts(9.0, 160, 150); // same |distance|, arrives second
        assert_eq!(acc2.result(&AggFunction::Mid), 7.0, "Equidistant tie must go to first-arrival row");
    }

    #[test]
    fn test_count_distinct_counts_unique_strings_only() {
        let mut acc = ColumnAccumulator::default();
        acc.accumulate_distinct(Some("aa:bb:cc"));
        acc.accumulate_distinct(Some("dd:ee:ff"));
        acc.accumulate_distinct(Some("aa:bb:cc")); // dup
        acc.accumulate_distinct(None);              // null skipped
        acc.accumulate_distinct(Some("gg:hh:ii"));
        assert_eq!(acc.result(&AggFunction::CountDistinct), 3.0,
            "CountDistinct must count unique non-null strings");
    }

    #[test]
    fn test_weighted_avg_result() {
        let mut acc = ColumnAccumulator::default();
        // Simulate: 3 records with (value, weight) = (100, 2.0), (200, 3.0), (50, 1.0)
        acc.accumulate_weighted(100.0, 2.0); // 100 * 2.0 = 200.0
        acc.accumulate_weighted(200.0, 3.0); // 200 * 3.0 = 600.0
        acc.accumulate_weighted(50.0, 1.0);  //  50 * 1.0 =  50.0

        // weight_sum = 6.0, weighted_sum = 850
        // weighted_avg = SUM(v*w) / SUM(w) = 850 / 6 = 141.6667
        let func = AggFunction::WeightedAvg { weight_column: "w".into() };
        let result = acc.result(&func);
        assert!((result - 850.0 / 6.0).abs() < 0.0001,
            "weighted_avg should be SUM(v*w)/SUM(w) = {}, got {}", 850.0/6.0, result);

        // Edge case: zero weight_sum → 0.0
        let empty = ColumnAccumulator::default();
        assert_eq!(empty.result(&func), 0.0, "weighted_avg of empty accumulator should be 0");
    }

    #[test]
    fn test_group_accumulation() {
        let mut state = WindowAggState::new(2);

        let key1 = GroupKey::new(vec!["airline_a".into(), "tail_1".into()]);
        let key2 = GroupKey::new(vec!["airline_b".into(), "tail_2".into()]);

        state.accumulate(key1.clone(), &[100.0, 50.0], None);
        state.accumulate(key1.clone(), &[200.0, 60.0], None);
        state.accumulate(key2.clone(), &[300.0, 70.0], None);

        assert_eq!(state.group_count(), 2);
        assert_eq!(state.total_records, 3);

        let g1 = state.groups.get(&key1).unwrap();
        assert_eq!(g1.columns[0].sum, 300.0);
        assert_eq!(g1.columns[1].sum, 110.0);
        assert_eq!(g1.record_count, 2);
    }

    #[test]
    fn test_flush_to_batch() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
            AggregationSpec { column: "kbps".into(), function: "expr".into(), expr: Some("SUM * 8.0 / (1000 * 60)".into()), output: Some("avg_kbps".into()), weight_column: None },
        ];

        let plan = AggPlan::from_config(&["airline".to_string()], &specs);

        let mut state = WindowAggState::new(2);
        state.accumulate(GroupKey::new(vec!["JetBlue".into()]), &[60000.0, 60000.0], None);
        state.accumulate(GroupKey::new(vec!["JetBlue".into()]), &[40000.0, 40000.0], None);
        state.accumulate(GroupKey::new(vec!["Delta".into()]), &[80000.0, 80000.0], None);

        let batch = plan.flush_to_batch(&state, 1000, 1060).unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 6); // airline, octets, avg_kbps, win_start, win_end, win_time
    }

    #[test]
    fn test_compact_key_roundtrip() {
        let key = GroupKey::new(vec!["JetBlue".into(), "N123".into(), "sub_abc".into()]);
        let values: Vec<&str> = key.split_values().collect();
        assert_eq!(values, vec!["JetBlue", "N123", "sub_abc"]);
    }

    #[test]
    fn test_compact_key_hashing_consistency() {
        // Same values MUST produce same hash
        let k1 = GroupKey::new(vec!["JetBlue".into(), "N123".into()]);
        let k2 = GroupKey::new(vec!["JetBlue".into(), "N123".into()]);
        assert_eq!(k1, k2);
        assert_eq!(k1.hash, k2.hash);

        // Different values MUST produce different hash
        let k3 = GroupKey::new(vec!["Delta".into(), "N123".into()]);
        assert_ne!(k1, k3);
    }

    #[test]
    fn test_smallvec_stack_allocated() {
        // Verify SmallVec uses inline storage for ≤8 accumulators
        let acc = GroupAccumulator::new(8);
        assert!(!acc.columns.spilled(), "SmallVec should be inline for ≤8 elements");

        let acc_large = GroupAccumulator::new(16);
        assert!(acc_large.columns.spilled(), "SmallVec should spill for >8 elements");
    }

    #[test]
    fn test_memory_estimation() {
        let mut state = WindowAggState::new(2);
        assert_eq!(state.estimated_memory_bytes(), 0);

        state.accumulate(GroupKey::new(vec!["a".into()]), &[1.0, 2.0], None);
        assert!(state.estimated_memory_bytes() > 0, "Memory should be tracked after first group");

        let bytes_after_one = state.estimated_memory_bytes();
        state.accumulate(GroupKey::new(vec!["b".into()]), &[3.0, 4.0], None);
        assert!(state.estimated_memory_bytes() > bytes_after_one, "Memory should grow with new groups");

        // Same group → no additional memory
        let bytes_after_two = state.estimated_memory_bytes();
        state.accumulate(GroupKey::new(vec!["a".into()]), &[5.0, 6.0], None);
        assert_eq!(state.estimated_memory_bytes(), bytes_after_two, "Memory should not grow for existing group");
    }

    #[test]
    fn test_group_key_checkpoint_roundtrip() {
        // Multi-segment compact key
        let original = GroupKey::new(vec!["carrier_a".into(), "satellite_7".into(), "sub_x".into()]);
        let compact = original.compact_str().to_string();

        // Reconstruct from compact string (checkpoint restore path)
        let restored = GroupKey::from_compact(compact);

        // Must be hash-equal (HashMap lookup works)
        assert_eq!(original, restored, "GroupKey should survive compact_str → from_compact round-trip");

        // Split values should match
        let orig_vals: Vec<&str> = original.split_values().collect();
        let rest_vals: Vec<&str> = restored.split_values().collect();
        assert_eq!(orig_vals, rest_vals);
        assert_eq!(orig_vals, vec!["carrier_a", "satellite_7", "sub_x"]);
    }

    #[test]
    fn test_group_key_single_segment_roundtrip() {
        let original = GroupKey::new(vec!["simple_key".into()]);
        let restored = GroupKey::from_compact(original.compact_str().to_string());
        assert_eq!(original, restored);
    }

    #[test]
    fn test_group_key_empty_segments_roundtrip() {
        // Edge case: empty segments between separators
        let original = GroupKey::new(vec!["".into(), "value".into(), "".into()]);
        let restored = GroupKey::from_compact(original.compact_str().to_string());
        assert_eq!(original, restored);
        let vals: Vec<&str> = restored.split_values().collect();
        assert_eq!(vals, vec!["", "value", ""]);
    }

    #[test]
    fn test_output_schema_includes_win_time() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(&["airline".to_string()], &specs);
        let schema = plan.output_schema();

        // Schema: airline, octets, win_start, win_end, win_time
        assert_eq!(schema.fields().len(), 5);
        assert_eq!(schema.field(2).name(), "win_start");
        assert_eq!(schema.field(3).name(), "win_end");
        assert_eq!(schema.field(4).name(), "win_time");
        assert_eq!(*schema.field(4).data_type(), DataType::Int64);
        assert!(!schema.field(4).is_nullable());
    }

    #[test]
    fn test_flush_to_batch_win_time_value() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(&["airline".to_string()], &specs);

        let mut state = WindowAggState::new(1);
        state.accumulate(GroupKey::new(vec!["JetBlue".into()]), &[60000.0], None);
        state.accumulate(GroupKey::new(vec!["Delta".into()]), &[80000.0], None);

        let batch = plan.flush_to_batch(&state, 1000, 1060).unwrap();
        // Schema: airline, octets, win_start, win_end, win_time
        assert_eq!(batch.num_columns(), 5);
        assert_eq!(batch.num_rows(), 2);

        let win_time_col = batch.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        // win_time = win_end * 1000 - 1 = 1060 * 1000 - 1 = 1_059_999 (milliseconds)
        assert_eq!(win_time_col.value(0), 1_059_999);
        assert_eq!(win_time_col.value(1), 1_059_999);

        let win_end_col = batch.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
        let win_start_col = batch.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(win_end_col.value(0), 1060);
        assert_eq!(win_start_col.value(0), 1000);
    }

    #[test]
    fn test_flush_shared_to_batch_win_time_value() {
        let specs = vec![
            AggregationSpec { column: "bytes".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(&["group".to_string()], &specs);

        let state = SharedWindowAggState::new(1);
        state.accumulate(GroupKey::new(vec!["g1".into()]), &[100.0], None);

        let batch = plan.flush_shared_to_batch(&state, 2000, 2060).unwrap();
        // Schema: group, bytes, win_start, win_end, win_time
        assert_eq!(batch.num_columns(), 5);

        let win_time_col = batch.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
        // win_time = 2060 * 1000 - 1 = 2_059_999 (milliseconds)
        assert_eq!(win_time_col.value(0), 2_059_999);
    }

    #[test]
    fn test_flush_to_batch_null_group_key_segment_produces_null() {
        // When split_index is OOB, the group-by column value is null, encoded in the compact
        // key as NULL_MARKER (\x01). At flush time it must be reconstructed as Arrow null.
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(
            &["service_broad".to_string(), "service_specific".to_string()],
            &specs,
        );

        let mut state = WindowAggState::new(1);
        // None → NULL_MARKER in compact key → Arrow null at flush.
        state.accumulate(GroupKey::new_with_nulls(vec![Some("web".into()), None]), &[1000.0], None);

        let batch = plan.flush_to_batch(&state, 1000, 1060).unwrap();

        let service_broad = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let service_specific = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();

        assert!(!service_broad.is_null(0), "service_broad 'web' must not be null");
        assert_eq!(service_broad.value(0), "web");
        assert!(service_specific.is_null(0), "NULL_MARKER segment must produce Arrow null");
    }

    #[test]
    fn test_flush_shared_to_batch_null_group_key_segment_produces_null() {
        // Same invariant as test_flush_to_batch_null_group_key_segment_produces_null
        // but for the hop-window SharedWindowAggState flush path.
        let specs = vec![
            AggregationSpec { column: "bytes".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(
            &["carrier".to_string(), "service_specific".to_string()],
            &specs,
        );

        let state = SharedWindowAggState::new(1);
        // None → NULL_MARKER in compact key → Arrow null at flush.
        state.accumulate(GroupKey::new_with_nulls(vec![Some("carrier-a".into()), None]), &[500.0], None);

        let batch = plan.flush_shared_to_batch(&state, 2000, 2060).unwrap();

        let carrier = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let service_specific = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();

        assert!(!carrier.is_null(0), "'carrier-a' must not be null");
        assert_eq!(carrier.value(0), "carrier-a");
        assert!(service_specific.is_null(0), "NULL_MARKER segment must produce Arrow null in flush output");
    }

    // ─── TDD: NULL vs '' compact key correctness ───

    #[test]
    fn test_group_key_null_marker_roundtrip() {
        let key = GroupKey::new_with_nulls(vec![Some("web".into()), None, Some("api".into())]);
        let vals: Vec<Option<&str>> = key.split_values_nullable().collect();
        assert_eq!(vals, vec![Some("web"), None, Some("api")]);

        // Must differ from a key where the middle slot is empty string
        let key_empty = GroupKey::new_with_nulls(vec![Some("web".into()), Some("".into()), Some("api".into())]);
        assert_ne!(key, key_empty, "NULL and '' must produce distinct GroupKeys");
    }

    #[test]
    fn test_group_key_empty_string_preserved_in_nullable_split() {
        let key = GroupKey::new_with_nulls(vec![Some("".into()), Some("value".into()), Some("".into())]);
        let vals: Vec<Option<&str>> = key.split_values_nullable().collect();
        // '' must come back as Some(""), not None
        assert_eq!(vals, vec![Some(""), Some("value"), Some("")]);
    }

    #[test]
    fn test_backward_compat_old_compact_key_empty_segment_is_empty_string() {
        // Old checkpoints have no NULL_MARKER; empty segments were written for NULLs.
        // After the fix, old empty segments are treated as '' (not NULL).
        // This is the accepted backward-compat trade-off documented in the plan.
        let old_key = GroupKey::from_compact("web\x00".to_string());
        let vals: Vec<Option<&str>> = old_key.split_values_nullable().collect();
        // ["web", ""] — empty segment is Some(""), not None
        assert_eq!(vals, vec![Some("web"), Some("")]);
    }

    #[test]
    fn test_flush_null_vs_empty_string_are_separate_groups() {
        // NULL and '' in a GROUP BY string column must produce separate output rows,
        // one with Arrow null and one with Arrow empty string.
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(
            &["carrier".to_string(), "service".to_string()],
            &specs,
        );

        let mut state = WindowAggState::new(1);
        state.accumulate(GroupKey::new_with_nulls(vec![Some("carrier-a".into()), None]),        &[100.0], None);
        state.accumulate(GroupKey::new_with_nulls(vec![Some("carrier-a".into()), Some("".into())]), &[200.0], None);

        let batch = plan.flush_to_batch(&state, 1000, 1060).unwrap();
        assert_eq!(batch.num_rows(), 2, "NULL and '' must produce two separate output rows");

        let service = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let null_count = (0..service.len()).filter(|&i| service.is_null(i)).count();
        let empty_count = (0..service.len()).filter(|&i| !service.is_null(i) && service.value(i) == "").count();
        assert_eq!(null_count, 1, "exactly one row must have NULL service");
        assert_eq!(empty_count, 1, "exactly one row must have empty string '' service");
    }

    #[test]
    fn test_flush_shared_null_vs_empty_string_are_separate_groups() {
        // Same invariant for the hop-window SharedWindowAggState flush path.
        let specs = vec![
            AggregationSpec { column: "bytes".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(
            &["carrier".to_string(), "service".to_string()],
            &specs,
        );

        let state = SharedWindowAggState::new(1);
        state.accumulate(GroupKey::new_with_nulls(vec![Some("carrier-a".into()), None]),        &[100.0], None);
        state.accumulate(GroupKey::new_with_nulls(vec![Some("carrier-a".into()), Some("".into())]), &[200.0], None);

        let batch = plan.flush_shared_to_batch(&state, 2000, 2060).unwrap();
        assert_eq!(batch.num_rows(), 2, "NULL and '' must produce two separate output rows");

        let service = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        let null_count = (0..service.len()).filter(|&i| service.is_null(i)).count();
        let empty_count = (0..service.len()).filter(|&i| !service.is_null(i) && service.value(i) == "").count();
        assert_eq!(null_count, 1, "exactly one row must have NULL service");
        assert_eq!(empty_count, 1, "exactly one row must have empty string '' service");
    }

    // ── Type-preservation regression tests ──────────────────────────────────────
    //
    // Regression guard for the bug introduced in commit 4c0e9c0 ("PIpeline changes
    // and"), which removed the explicit `Sum | Min | Max => Int64` branch from
    // output_schema() and flush_shared_to_batch() when adding utf8_typed_mask for
    // First/Last.  After that commit, SUM/MIN/MAX over an Int64 or Int32 column
    // produced a Float64 output, causing BQ Storage Write API to reject every
    // append_rows call with "proto field type double, BigQuery field type INTEGER".
    //
    // Standard SQL rule (Flink, BigQuery, Spark all agree):
    //   SUM(T) → T, MIN(T) → T, MAX(T) → T  (T ∈ {Int32, Int64, Float64})
    //   COUNT  → always Int64
    //   AVG / WEIGHTED_AVG / EXPR → always Float64
    //
    // These tests drive a real Arrow RecordBatch through accumulate_batch_shared
    // (the production hot path that populates the type masks) then flush via
    // flush_shared_to_batch, asserting the output Arrow column type and value.
    //
    // RED tests (failing on current develop, passing after fix):
    //   test_sum_int64_preserves_int64_type
    //   test_sum_int32_preserves_int32_type
    //   test_min_max_int64_preserves_int64_type
    //   test_mixed_sum_and_expr_on_same_source_column

    /// Drive one Arrow batch through the full shared aggregator path and return the
    /// flushed output RecordBatch. Schema: [group_key (Utf8), agg_col, event_ts (Int64)].
    fn run_shared_agg(
        agg_col: Arc<dyn Array>,
        agg_col_name: &str,
        specs: &[AggregationSpec],
    ) -> RecordBatch {
        use crate::engine::window::{SharedWindowStore, WindowAssigner};

        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, true),
            Field::new(agg_col_name, agg_col.data_type().clone(), true),
            Field::new("event_ts", DataType::Int64, false),
        ]));

        let grp_col: Arc<dyn Array> = Arc::new(StringArray::from(vec!["A", "A", "B"]));
        // All three timestamps land in window 960..1020 (60-second tumbling, floor(ts/60)*60).
        // ts=1000→window 960..1020, ts=1001→same, ts=1002→same. Avoids a second window.
        let ts_col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![1000i64, 1001, 1002]));
        let batch = RecordBatch::try_new(
            schema,
            vec![grp_col, agg_col, ts_col],
        ).expect("test batch must be valid");

        let plan = AggPlan::from_config(&["grp".to_string()], specs);
        let assigner = WindowAssigner::tumbling(60);
        let store = SharedWindowStore::new(90, 3, specs.len(), 300);

        // group_by col=0, agg col=1, timestamp col=2
        plan.accumulate_batch_shared(&batch, &[0], &[1], Some(2), &assigner, &store, 0);

        // advance watermark far enough to close the window containing ts=1000..1020
        store.advance_watermark_for_partition(0, 9999);
        let closed = store.flush_closed();
        assert_eq!(closed.len(), 1, "expected exactly one closed window");
        let (wk, state) = &closed[0];
        plan.flush_shared_to_batch(state, wk.start, wk.end)
            .expect("flush must succeed")
    }

    /// A UInt64 group key (an H3 cell id from `thermal_triangulate`) groups by
    /// value and comes out as its decimal string, which the H3F writer coerces
    /// back to UInt64. It used to fall through to NULL: one group for all rows.
    #[test]
    fn test_uint64_group_key_groups_by_value() {
        use crate::engine::window::{SharedWindowStore, WindowAssigner};
        let (a, b) = (0x8c2a1072b59ffffu64, 0x8c2a1072b5bffffu64);
        let schema = Arc::new(Schema::new(vec![
            Field::new("h3_cell_id", DataType::UInt64, false),
            Field::new("heat", DataType::Float64, false),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(UInt64Array::from(vec![a, b, a])),
            Arc::new(Float64Array::from(vec![1.0, 10.0, 2.0])),
            Arc::new(Int64Array::from(vec![1000i64, 1000, 1000])),
        ]).unwrap();
        let specs = vec![
            AggregationSpec { column: "heat".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        // The shared-store path is the one `window_assign` (AggregateStage) runs.
        let plan = AggPlan::from_config(&["h3_cell_id".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(1);
        let store = SharedWindowStore::new(2, 3, 1, 300);
        plan.accumulate_batch_shared(&batch, &[0], &[1], Some(2), &assigner, &store, 0);
        store.advance_watermark_for_partition(0, 9999);
        let closed = store.flush_closed();
        let out = plan.flush_shared_to_batch(&closed[0].1, closed[0].0.start, closed[0].0.end).unwrap();
        assert_eq!(out.num_rows(), 2, "two cells, two groups");
        let keys = out.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let sums = out.column_by_name("heat").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let mut rows: Vec<(String, f64)> = (0..2).map(|i| (keys.value(i).to_string(), sums.value(i))).collect();
        rows.sort_by(|x, y| x.0.cmp(&y.0));
        assert_eq!(rows, vec![(a.to_string(), 3.0), (b.to_string(), 10.0)]);
    }

    /// Float32 aggregation inputs (Avro `float`) read their values; they used to
    /// read as 0. Both the per-pipeline and the shared-store paths.
    #[test]
    fn test_float32_values_aggregate() {
        use crate::engine::window::{SharedWindowStore, WindowAssigner};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("battery", DataType::Float32, false),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec!["a", "a"])),
            Arc::new(Float32Array::from(vec![81.5f32, 80.25])),
            Arc::new(Int64Array::from(vec![1000i64, 1000])),
        ]).unwrap();
        let specs = vec![
            AggregationSpec { column: "battery".into(), function: "last".into(), expr: None, output: Some("last".into()), weight_column: None },
            AggregationSpec { column: "battery".into(), function: "sum".into(), expr: None, output: Some("sum".into()), weight_column: None },
        ];
        let plan = AggPlan::from_config(&["id".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(1);
        let store = SharedWindowStore::new(2, 3, 2, 300);
        plan.accumulate_batch_shared(&batch, &[0], &[1, 1], Some(2), &assigner, &store, 0);
        store.advance_watermark_for_partition(0, 9999);
        let closed = store.flush_closed();
        let out = plan.flush_shared_to_batch(&closed[0].1, closed[0].0.start, closed[0].0.end).unwrap();
        let col = |n: &str| out.column_by_name(n).unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0);
        assert_eq!(col("last"), 80.25);
        assert_eq!(col("sum"), 161.75);
    }

    // ── 1. SUM(Int64) must produce Int64 output ──────────────────────────────────
    // RED on develop: output column is Float64 (schema says Float64, builder is Float64Builder)
    // GREEN after fix: masks include Sum, output_schema picks Int64, builder is Int64Builder
    #[test]
    fn test_sum_int64_preserves_int64_type() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![100i64, 200, 300]));
        let batch = run_shared_agg(col, "octets", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("octets").expect("octets field must exist");
        assert_eq!(
            field.data_type(), &DataType::Int64,
            "SUM(Int64) must produce Int64 output column, got {:?}. \
             This indicates the aggregator promoted the type to Float64, which breaks \
             the BQ Storage Write API (proto type double vs BQ column type INTEGER).",
            field.data_type()
        );

        let col = batch.column_by_name("octets").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("octets column must be Int64Array, not Float64Array");

        // A=100+200=300, B=300
        let vals: Vec<i64> = (0..col.len()).map(|i| col.value(i)).collect();
        assert!(vals.contains(&300), "sum for group A must be 300, got {:?}", vals);
        let total: i64 = vals.iter().sum();
        assert_eq!(total, 600, "total across groups must be 100+200+300=600, got {}", total);
    }

    // ── 2. SUM(Int32) must produce Int32 output ──────────────────────────────────
    #[test]
    fn test_sum_int32_preserves_int32_type() {
        let specs = vec![
            AggregationSpec { column: "drops".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(Int32Array::from(vec![1i32, 2, 3]));
        let batch = run_shared_agg(col, "drops", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("drops").expect("drops field must exist");
        assert_eq!(
            field.data_type(), &DataType::Int32,
            "SUM(Int32) must produce Int32 output column, got {:?}.",
            field.data_type()
        );
        let _ = batch.column_by_name("drops").unwrap()
            .as_any().downcast_ref::<Int32Array>()
            .expect("drops column must be Int32Array, not Float64Array");
    }

    // ── 3. SUM(Float64) must stay Float64 (regression guard against over-correction) ──
    #[test]
    fn test_sum_float64_stays_float64() {
        let specs = vec![
            AggregationSpec { column: "kbps".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(Float64Array::from(vec![1.5f64, 2.5, 3.0]));
        let batch = run_shared_agg(col, "kbps", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("kbps").expect("kbps field must exist");
        assert_eq!(
            field.data_type(), &DataType::Float64,
            "SUM(Float64) must stay Float64, got {:?}.",
            field.data_type()
        );
        let _ = batch.column_by_name("kbps").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("kbps column must be Float64Array");
    }

    // ── 4. MIN/MAX(Int64) must produce Int64 ──────────────────────────────────────
    #[test]
    fn test_min_max_int64_preserves_int64_type() {
        for func in &["min", "max"] {
            let specs = vec![
                AggregationSpec { column: "latency".into(), function: func.to_string(), expr: None, output: None, weight_column: None },
            ];
            let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![10i64, 20, 5]));
            let batch = run_shared_agg(col, "latency", &specs);

            let schema = batch.schema();
            let field = schema.field_with_name("latency").expect("latency field must exist");
            assert_eq!(
                field.data_type(), &DataType::Int64,
                "{}(Int64) must produce Int64 output column, got {:?}.",
                func.to_uppercase(), field.data_type()
            );
            let _ = batch.column_by_name("latency").unwrap()
                .as_any().downcast_ref::<Int64Array>()
                .expect(&format!("latency column must be Int64Array for {}", func));
        }
    }

    // ── 5. COUNT always produces Int64 regardless of source type ─────────────────
    #[test]
    fn test_count_always_int64() {
        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "count".into(), expr: None, output: Some("row_count".into()), weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![100i64, 200, 300]));
        let batch = run_shared_agg(col, "octets", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("row_count").expect("row_count field must exist");
        assert_eq!(field.data_type(), &DataType::Int64, "COUNT must always produce Int64");
        let _ = batch.column_by_name("row_count").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("row_count must be Int64Array");
    }

    // ── 6. AVG(Int64) must produce Float64 (SQL standard) ────────────────────────
    #[test]
    fn test_avg_int64_produces_float64() {
        let specs = vec![
            AggregationSpec { column: "rtt".into(), function: "avg".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![10i64, 20, 30]));
        let batch = run_shared_agg(col, "rtt", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("rtt").expect("rtt field must exist");
        assert_eq!(
            field.data_type(), &DataType::Float64,
            "AVG(Int64) must produce Float64 (SQL standard: avg of integers is a fraction), got {:?}.",
            field.data_type()
        );
    }

    // ── 6b. AVG/MIN exclude null constituents (develop_rshaw parity) ─────────────
    // A null agg value must NOT be counted as 0.0. Restored from develop_rshaw,
    // lost in the 2.0.1 rebase (nulls were read as 0.0).
    fn group_value(batch: &RecordBatch, group: &str, col: &str) -> f64 {
        let grp = batch.column_by_name("grp").unwrap()
            .as_any().downcast_ref::<StringArray>().unwrap();
        let vals = batch.column_by_name(col).unwrap();
        for i in 0..batch.num_rows() {
            if !grp.is_null(i) && grp.value(i) == group {
                if let Some(f) = vals.as_any().downcast_ref::<Float64Array>() {
                    return f.value(i);
                }
                if let Some(v) = vals.as_any().downcast_ref::<Int64Array>() {
                    return v.value(i) as f64;
                }
            }
        }
        panic!("group {} not found in output", group);
    }

    #[test]
    fn test_avg_excludes_null_values() {
        let specs = vec![
            AggregationSpec { column: "rtt".into(), function: "avg".into(), expr: None, output: None, weight_column: None },
        ];
        // Group A rows: [10, null]; Group B: [30].
        let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![Some(10i64), None, Some(30)]));
        let batch = run_shared_agg(col, "rtt", &specs);
        // Null skipped → mean(10) = 10.0. If null were counted as 0 → mean(10,0) = 5.0.
        assert_eq!(group_value(&batch, "A", "rtt"), 10.0,
            "AVG must skip the null constituent (expected 10.0, not 5.0)");
        assert_eq!(group_value(&batch, "B", "rtt"), 30.0);
    }

    #[test]
    fn test_min_excludes_null_values() {
        let specs = vec![
            AggregationSpec { column: "rtt".into(), function: "min".into(), expr: None, output: None, weight_column: None },
        ];
        // Group A rows: [10, null]. Null-as-0.0 would wrongly make MIN = 0.
        let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![Some(10i64), None, Some(30)]));
        let batch = run_shared_agg(col, "rtt", &specs);
        assert_eq!(group_value(&batch, "A", "rtt"), 10.0,
            "MIN must skip the null constituent (expected 10, not 0)");
    }

    // ── 7. WEIGHTED_AVG always produces Float64 ───────────────────────────────────
    #[test]
    fn test_weighted_avg_int64_produces_float64() {
        let specs = vec![
            AggregationSpec { column: "rtt".into(), function: "weighted_avg".into(), expr: None, output: None, weight_column: Some("weight".into()) },
        ];
        // weighted_avg requires a weight column; build a 3-col batch: grp, rtt, weight, ts
        use crate::engine::window::{SharedWindowStore, WindowAssigner};

        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, true),
            Field::new("rtt", DataType::Int64, true),
            Field::new("weight", DataType::Float64, true),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec!["A"])) as Arc<dyn Array>,
            Arc::new(Int64Array::from(vec![100i64])),
            Arc::new(Float64Array::from(vec![1.0f64])),
            Arc::new(Int64Array::from(vec![1000i64])),
        ]).unwrap();

        let plan = AggPlan::from_config(&["grp".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(60);
        let store = SharedWindowStore::new(90, 3, 1, 300);
        plan.accumulate_batch_shared(&batch, &[0], &[1], Some(3), &assigner, &store, 0);
        store.advance_watermark_for_partition(0, 9999);
        let closed = store.flush_closed();
        let (wk, state) = &closed[0];
        let out = plan.flush_shared_to_batch(state, wk.start, wk.end).unwrap();

        let out_schema = out.schema();
        let field = out_schema.field_with_name("rtt").expect("rtt must exist");
        assert_eq!(
            field.data_type(), &DataType::Float64,
            "WEIGHTED_AVG must always produce Float64, got {:?}.",
            field.data_type()
        );
    }

    // ── 8. FIRST/LAST(Int64) stays Int64 (regression guard for ca2656d masks) ────
    #[test]
    fn test_first_last_int64_preserves_int64() {
        for func in &["first", "last"] {
            let specs = vec![
                AggregationSpec { column: "seq".into(), function: func.to_string(), expr: None, output: None, weight_column: None },
            ];
            let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![1i64, 2, 3]));
            let batch = run_shared_agg(col, "seq", &specs);

            let schema = batch.schema();
            let field = schema.field_with_name("seq").expect("seq must exist");
            assert_eq!(
                field.data_type(), &DataType::Int64,
                "{}(Int64) must preserve Int64, got {:?}. \
                 Regression guard: the ca2656d masks that originally fixed First/Last must still work.",
                func.to_uppercase(), field.data_type()
            );
        }
    }

    // ── 9. EXPR aggregation always produces Float64 ───────────────────────────────
    #[test]
    fn test_expr_aggregation_always_float64() {
        let specs = vec![
            AggregationSpec {
                column: "octets".into(),
                function: "expr".into(),
                expr: Some("SUM * 8.0 / (1000 * 60)".into()),
                output: Some("fl_kbps".into()),
                weight_column: None,
            },
        ];
        let col: Arc<dyn Array> = Arc::new(Int64Array::from(vec![60_000i64, 120_000, 180_000]));
        let batch = run_shared_agg(col, "octets", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("fl_kbps").expect("fl_kbps must exist");
        assert_eq!(
            field.data_type(), &DataType::Float64,
            "EXPR aggregation must always produce Float64 (float arithmetic), got {:?}.",
            field.data_type()
        );
    }

    // ── 10. The exact production repro: mixed Sum + Expr on same source column ────
    //
    // Pipeline YAML pattern (all 11 ipfix-*-bq pipelines):
    //   - { column: incoming_octets, function: sum }
    //   - { column: incoming_octets, function: expr, expr: "SUM * 8.0 / (1000 * 60)", output: fl_avg_flow_kbps }
    //
    // The two specs are independent: sum → incoming_octets (Int64), expr → fl_avg_flow_kbps (Float64).
    // On develop (broken): both are Float64 → BQ proto TYPE_DOUBLE → rejected.
    // After fix: sum is Int64, expr is Float64 → BQ proto TYPE_INT64 / TYPE_DOUBLE → accepted.
    #[test]
    fn test_mixed_sum_and_expr_on_same_source_column() {
        let specs = vec![
            AggregationSpec { column: "incoming_octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
            AggregationSpec { column: "outgoing_octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
            AggregationSpec { column: "incoming_octets".into(), function: "expr".into(), expr: Some("SUM * 8.0 / (1000 * 60)".into()), output: Some("fl_avg_flow_kbps".into()), weight_column: None },
            AggregationSpec { column: "outgoing_octets".into(), function: "expr".into(), expr: Some("SUM * 8.0 / (1000 * 60)".into()), output: Some("rl_avg_flow_kbps".into()), weight_column: None },
        ];

        use crate::engine::window::{SharedWindowStore, WindowAssigner};

        // Two agg source columns; schema: grp, incoming_octets, outgoing_octets, ts
        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, true),
            Field::new("incoming_octets", DataType::Int64, true),
            Field::new("outgoing_octets", DataType::Int64, true),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec!["JetBlue", "JetBlue", "Delta"])) as Arc<dyn Array>,
            Arc::new(Int64Array::from(vec![10_000i64, 5_000, 20_000])),
            Arc::new(Int64Array::from(vec![1_000i64,  2_000,  3_000])),
            Arc::new(Int64Array::from(vec![1000i64,   1010,   1020])),
        ]).unwrap();

        let plan = AggPlan::from_config(&["grp".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(60);
        let store = SharedWindowStore::new(90, 3, specs.len(), 300);

        // agg_indices: [incoming_octets=1, outgoing_octets=2, incoming_octets=1, outgoing_octets=2]
        plan.accumulate_batch_shared(&batch, &[0], &[1, 2, 1, 2], Some(3), &assigner, &store, 0);
        store.advance_watermark_for_partition(0, 9999);
        let closed = store.flush_closed();
        let (wk, state) = &closed[0];
        let out = plan.flush_shared_to_batch(state, wk.start, wk.end).unwrap();

        let out_schema = out.schema();

        // incoming_octets (sum) must be Int64 — previously broken by 4c0e9c0
        let in_oct_field = out_schema.field_with_name("incoming_octets").expect("incoming_octets must exist");
        assert_eq!(
            in_oct_field.data_type(), &DataType::Int64,
            "incoming_octets SUM must be Int64, got {:?}. \
             This is the exact production failure: all 11 ipfix-*-bq jobs dropped every BQ row \
             because the proto schema said TYPE_DOUBLE but the BQ table column is INTEGER.",
            in_oct_field.data_type()
        );
        let _ = out.column_by_name("incoming_octets").unwrap()
            .as_any().downcast_ref::<Int64Array>()
            .expect("incoming_octets must be Int64Array");

        // outgoing_octets (sum) must also be Int64
        let out_oct_field = out_schema.field_with_name("outgoing_octets").expect("outgoing_octets must exist");
        assert_eq!(out_oct_field.data_type(), &DataType::Int64, "outgoing_octets SUM must be Int64");

        // fl_avg_flow_kbps (expr) must be Float64
        let fl_field = out_schema.field_with_name("fl_avg_flow_kbps").expect("fl_avg_flow_kbps must exist");
        assert_eq!(
            fl_field.data_type(), &DataType::Float64,
            "fl_avg_flow_kbps EXPR must be Float64, got {:?}.",
            fl_field.data_type()
        );
        let _ = out.column_by_name("fl_avg_flow_kbps").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("fl_avg_flow_kbps must be Float64Array");

        // rl_avg_flow_kbps (expr) must be Float64
        let rl_field = out_schema.field_with_name("rl_avg_flow_kbps").expect("rl_avg_flow_kbps must exist");
        assert_eq!(rl_field.data_type(), &DataType::Float64, "rl_avg_flow_kbps EXPR must be Float64");
    }

    // ── 11. LAST(Boolean) must produce DataType::Boolean, not Float64 ────────────
    //
    // Regression guard for the bug where boolean columns fell through to the
    // `else { 0.0 }` fallback in the value extraction loop, causing the aggregator
    // to produce Float64 output. This broke BQ ("proto field type double, BigQuery
    // field type BOOLEAN") and Avro loopback ("Value: Double(0.0), schema: Boolean").
    #[test]
    fn test_last_bool_preserves_boolean_type() {
        let specs = vec![
            AggregationSpec { column: "enabled".into(), function: "last".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(BooleanArray::from(vec![true, false, true]));
        let batch = run_shared_agg(col, "enabled", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("enabled").expect("enabled field must exist");
        assert_eq!(
            field.data_type(), &DataType::Boolean,
            "LAST(Boolean) must produce DataType::Boolean output, got {:?}. \
             This indicates the aggregator coerced the boolean to Float64, which breaks \
             BQ and Avro loopback sinks.",
            field.data_type()
        );
        let _ = batch.column_by_name("enabled").unwrap()
            .as_any().downcast_ref::<BooleanArray>()
            .expect("enabled column must be BooleanArray, not Float64Array");
    }

    // ── 12. FIRST(Boolean) must also produce DataType::Boolean ───────────────────
    #[test]
    fn test_first_bool_preserves_boolean_type() {
        let specs = vec![
            AggregationSpec { column: "flag".into(), function: "first".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(BooleanArray::from(vec![false, true, false]));
        let batch = run_shared_agg(col, "flag", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("flag").expect("flag field must exist");
        assert_eq!(
            field.data_type(), &DataType::Boolean,
            "FIRST(Boolean) must produce DataType::Boolean, got {:?}.",
            field.data_type()
        );
        let _ = batch.column_by_name("flag").unwrap()
            .as_any().downcast_ref::<BooleanArray>()
            .expect("flag column must be BooleanArray");
    }

    // ── 13. LAST(Boolean) value correctness: true/false survive the f64 round-trip
    //
    // Input rows (grp=["A","A","B"], values=[false, true, false]):
    //   Group A → last row is true  → output: true
    //   Group B → only row is false → output: false
    #[test]
    fn test_last_bool_value_correctness() {
        let specs = vec![
            AggregationSpec { column: "mobility".into(), function: "last".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(BooleanArray::from(vec![false, true, false]));
        let batch = run_shared_agg(col, "mobility", &specs);

        let grp_col = batch.column_by_name("grp").unwrap()
            .as_any().downcast_ref::<StringArray>().unwrap();
        let mob_col = batch.column_by_name("mobility").unwrap()
            .as_any().downcast_ref::<BooleanArray>()
            .expect("mobility must be BooleanArray");

        assert_eq!(batch.num_rows(), 2, "must have one row per group");

        for i in 0..batch.num_rows() {
            match grp_col.value(i) {
                "A" => assert!(mob_col.value(i),  "LAST(mobility) for group A must be true (last row was true)"),
                "B" => assert!(!mob_col.value(i), "LAST(mobility) for group B must be false (only row was false)"),
                g   => panic!("unexpected group key: {}", g),
            }
        }
    }

    // ── 14. SUM(Boolean) must NOT produce Boolean — falls through to Float64 ──────
    //
    // The bool_typed_mask is intentionally restricted to First|Last. Sum of booleans
    // accumulates as f64 (count of trues) and reconverting to bool would be nonsensical.
    // This test guards against accidentally extending the bool mask to cover Sum.
    #[test]
    fn test_sum_bool_produces_float64_not_boolean() {
        let specs = vec![
            AggregationSpec { column: "flag".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let col: Arc<dyn Array> = Arc::new(BooleanArray::from(vec![true, true, false]));
        let batch = run_shared_agg(col, "flag", &specs);

        let schema = batch.schema();
        let field = schema.field_with_name("flag").expect("flag field must exist");
        assert_eq!(
            field.data_type(), &DataType::Float64,
            "SUM(Boolean) must produce Float64 (bool_typed_mask is restricted to First|Last), got {:?}.",
            field.data_type()
        );
        let _ = batch.column_by_name("flag").unwrap()
            .as_any().downcast_ref::<Float64Array>()
            .expect("flag column must be Float64Array for SUM(Boolean)");
    }

    // ── Restored keys must match live keys ───────────────────────────────────────
    // A checkpoint stores only the compact key string and rebuilds it with
    // GroupKey::from_compact. If that key does not equal the key the hot path
    // builds for the same row, a restored group never merges with new rows for
    // the same group and the window emits two rows for it after a restart.
    #[test]
    fn test_restored_key_matches_live_key() {
        use crate::engine::window::{SharedWindowStore, WindowAssigner};

        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Utf8, true),
            Field::new("id", DataType::Int64, true),
            Field::new("n", DataType::Int32, true),
            Field::new("octets", DataType::Int64, true),
            Field::new("event_ts", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![Some("A"), None])),
            Arc::new(Int64Array::from(vec![Some(7i64), None])),
            Arc::new(Int32Array::from(vec![Some(3i32), None])),
            Arc::new(Int64Array::from(vec![100i64, 200])),
            Arc::new(Int64Array::from(vec![1000i64, 1001])),
        ]).unwrap();

        let specs = vec![
            AggregationSpec { column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None },
        ];
        let plan = AggPlan::from_config(&["grp".to_string(), "id".to_string(), "n".to_string()], &specs);
        let assigner = WindowAssigner::tumbling(60);
        let store = SharedWindowStore::new(90, 3, 1, 300);
        plan.accumulate_batch_shared(&batch, &[0, 1, 2], &[3], Some(4), &assigner, &store, 0);

        let windows = store.snapshot_windows();
        assert_eq!(windows.len(), 1);
        let state = &windows[0].1;
        let compacts: Vec<String> = state.groups.iter().map(|e| e.key().compact_str().to_string()).collect();
        assert_eq!(compacts.len(), 2);
        for c in compacts {
            assert!(
                state.groups.contains_key(&GroupKey::from_compact(c.clone())),
                "restored key {:?} must equal the live key", c,
            );
        }
    }
}
