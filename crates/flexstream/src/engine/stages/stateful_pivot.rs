//! Stateful pivot stage — per-entity carry-forward metric combining.
//!
//! Replaces Flink IntervalJoin for statpush-style sources where individual
//! metric records arrive separately. Maintains per-entity state with the
//! latest value for each pivot column. When the driving metric arrives,
//! emits a combined row with all latest values carried forward.
//!
//! Records matching `passthrough_flags` are emitted as-is without
//! carry-forward logic (e.g., carrierd-slot rl-burst-err-count).
//!
//! Pivot columns are stored as f64 in state — this matches the expression
//! engine which resolves all IF() results to Float64. If pivot columns
//! are Int64/Int32, they are widened to f64 (lossless for values < 2^53).
//!
//! When `emit_window > 0`, the stage buffers emit triggers until companion
//! metric timestamps fall within ±emit_window (in `dedup_ts_column` units),
//! matching Flink's IntervalJoin ±N semantics. Buffered triggers are stored as
//! single-row RecordBatches and resolved when later batches update state, or
//! force-emitted with carried-forward values once `pending_timeout_ms` elapses.
//! Optional `emit_window_before` / `emit_window_after` make the window asymmetric
//! (Flink `between(-before, +after)`); unset → symmetric ±emit_window.
//!
//! Window mode only stores non-zero values by default (0 = absent). When `pivot_flags`
//! is set, the flag decides which columns a row carries, so a real 0 updates state.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::{DashMap, DashSet};
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::state::recovery::normalize_epoch_to_ms;

/// Legacy flush timeout, in raw epoch units, used when `pending_timeout_ms` is unset.
/// Means 50 s on second-epoch sources but only 50 ms on Kafka (ms-epoch) sources.
const LEGACY_FLUSH_TOLERANCE: i64 = 50;

/// Pre-resolved key column type — eliminates per-row downcast in the hot loop.
enum ResolvedKeyCol<'a> {
    Str(&'a StringArray),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    F64(&'a Float64Array),
    Unknown,
}

impl<'a> ResolvedKeyCol<'a> {
    fn resolve(col: &'a Arc<dyn Array>) -> Self {
        if let Some(a) = col.as_any().downcast_ref::<StringArray>() { ResolvedKeyCol::Str(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() { ResolvedKeyCol::I32(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() { ResolvedKeyCol::I64(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() { ResolvedKeyCol::F64(a) }
        else { ResolvedKeyCol::Unknown }
    }

    #[inline]
    fn write(&self, row: usize, buf: &mut String) {
        use std::fmt::Write;
        match self {
            ResolvedKeyCol::Str(a) => { if !a.is_null(row) { buf.push_str(a.value(row)); } }
            ResolvedKeyCol::I32(a) => { if !a.is_null(row) { let _ = write!(buf, "{}", a.value(row)); } }
            ResolvedKeyCol::I64(a) => { if !a.is_null(row) { let _ = write!(buf, "{}", a.value(row)); } }
            ResolvedKeyCol::F64(a) => { if !a.is_null(row) { let _ = write!(buf, "{}", a.value(row) as i64); } }
            ResolvedKeyCol::Unknown => {}
        }
    }
}

/// Pre-resolved pivot/passthrough column — eliminates `read_f64_column` Vec<f64> copies.
/// Reads directly from Arrow typed arrays via `.value(row)` — zero allocations on the hot path.
enum ResolvedPivotCol<'a> {
    F64(&'a Float64Array),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    Zero, // Unknown type — returns 0.0
}

impl<'a> ResolvedPivotCol<'a> {
    fn resolve(col: &'a Arc<dyn Array>) -> Self {
        if let Some(a) = col.as_any().downcast_ref::<Float64Array>() { Self::F64(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int64Array>()  { Self::I64(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int32Array>()  { Self::I32(a) }
        else { Self::Zero }
    }

    /// Read value at `row` as f64. NULL → 0.0.
    #[inline]
    fn value(&self, row: usize) -> f64 {
        match self {
            Self::F64(a) => if a.is_null(row) { 0.0 } else { a.value(row) },
            Self::I64(a) => if a.is_null(row) { 0.0 } else { a.value(row) as f64 },
            Self::I32(a) => if a.is_null(row) { 0.0 } else { a.value(row) as f64 },
            Self::Zero   => 0.0,
        }
    }

    /// True when the value at `row` is NULL (or the column type is unsupported).
    #[inline]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::F64(a) => a.is_null(row),
            Self::I64(a) => a.is_null(row),
            Self::I32(a) => a.is_null(row),
            Self::Zero   => true,
        }
    }

    /// Check if the value at `row` is non-zero (metric was contributed by this row).
    /// In the EAV pivot pattern, the expression stage sets `IF(is_metric > 0, value, 0)`.
    /// A non-zero value means this row carries that metric. Zero means absent.
    #[inline]
    fn is_present(&self, row: usize) -> bool {
        match self {
            Self::F64(a) => !a.is_null(row) && a.value(row) != 0.0,
            Self::I64(a) => !a.is_null(row) && a.value(row) != 0,
            Self::I32(a) => !a.is_null(row) && a.value(row) != 0,
            Self::Zero   => false,
        }
    }
}

pub struct PivotEntry {
    pub values: Vec<f64>,
    pub value_ts: Vec<i64>,
    pub last_seen_epoch: i64,
}

pub struct PendingEmit {
    pub batch: RecordBatch,
    pub trigger_ts: i64,
    pub epoch: i64,
    /// Which pivot columns have the trigger's own value (true = trigger's metric).
    /// Companion check skips these; replace_pivot_values keeps stored values for these.
    pub trigger_pivot_mask: Vec<bool>,
}

/// Emit strategy for the StatefulPivot stage.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum EmitMode {
    /// Timing-based: uses emit_window and pending_emits (legacy Flink IntervalJoin behavior).
    Window,
    /// Completeness-based: accumulates metrics per entity+timestamp, emits when all pivot
    /// columns have been received. Zero timing dependency — emits the instant all metrics arrive.
    Complete,
}

/// Completeness-based accumulation entry.
/// Keyed by `entity_key|record_ts` — one entry per entity per timestamp.
pub struct CompleteEntry {
    /// Accumulated values for each pivot column (indexed by pivot_columns order).
    pub values: Vec<f64>,
    /// Bitmask: bit i is set when pivot_columns[i] has been received (non-zero value).
    pub received: u64,
    /// Epoch when the first metric for this entry arrived (for TTL eviction).
    pub epoch: i64,
}

pub struct StatefulPivotStage {
    pub key_columns: Vec<String>,
    pub emit_mode: EmitMode,
    pub emit_on: String,
    pub pivot_columns: Vec<String>,
    /// Flag columns (1:1 with pivot_columns) — is_present detection for complete mode.
    /// Window mode (opt-in): a flagged row updates that column's state even with value 0.
    /// Empty → legacy window behaviour (only non-zero values update state).
    pub pivot_flags: Vec<String>,
    pub passthrough_flags: Vec<String>,
    pub state_ttl: i64,
    pub state: Arc<DashMap<String, PivotEntry>>,
    pub dedup_ts_column: Option<String>,
    pub dedup_key_columns: Option<Vec<String>>,
    pub dedup_set: Arc<DashSet<String>>,
    pub emit_window: i64,
    /// Asymmetric window sides (dedup_ts_column units). None → emit_window (symmetric).
    pub emit_window_before: Option<i64>,
    pub emit_window_after: Option<i64>,
    pub pending_emits: Arc<DashMap<String, Vec<PendingEmit>>>,
    /// Completeness-based state: keyed by `entity_key|record_ts`.
    pub complete_state: Arc<DashMap<String, CompleteEntry>>,
    /// Non-null ms-epoch timestamp column for companion (non-trigger) rows.
    /// Used to track when pivot state was last refreshed (dedup_ts_column may be null).
    pub companion_ts_column: Option<String>,
    /// Zero out pivot values on emit when their companion_ts is older than this (ms).
    /// Matches Flink tumble window behavior: no decoder in the current window → emit 0.
    pub pivot_max_age: Option<i64>,
    /// Wall time (ms of batch epoch) a buffered trigger waits for companions before it is
    /// force-emitted with carried-forward values. None → LEGACY_FLUSH_TOLERANCE epoch units.
    pub pending_timeout_ms: Option<i64>,
    /// Cap on buffered triggers per key. When exceeded, the oldest is force-emitted.
    pub max_pending_per_key: Option<usize>,
}

#[async_trait]
impl Stage for StatefulPivotStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Dispatch to completeness-based path when configured.
        if self.emit_mode == EmitMode::Complete {
            return self.process_complete(input);
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        // Resolve pending emits even when current batch is empty
        let mut resolved_batches: Vec<RecordBatch> = Vec::with_capacity(4);
        if self.emit_window > 0 {
            self.flush_pending(input.epoch, &mut resolved_batches)?;
        }

        if num_rows == 0 {
            if resolved_batches.is_empty() {
                return Ok(vec![input]);
            }
            let resolved_schema = resolved_batches[0].schema();
            let merged = concat_batches_vec(&resolved_schema, &resolved_batches)?;
            return Ok(vec![StageBatch { table_name: input.table_name, batch: merged, epoch: input.epoch }]);
        }

        let n_pivots = self.pivot_columns.len();

        let key_indices: Vec<usize> = self.key_columns.iter()
            .map(|k| schema.index_of(k))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| anyhow::anyhow!("StatefulPivot key column not found: {}", e))?;

        // W-1 fix: pre-resolve key columns once per batch to eliminate per-row downcast.
        let resolved_keys: Vec<ResolvedKeyCol<'_>> = key_indices.iter()
            .map(|&idx| ResolvedKeyCol::resolve(batch.column(idx)))
            .collect();

        let dedup_key_indices: Option<Vec<usize>> = self.dedup_key_columns.as_ref().map(|cols| {
            cols.iter()
                .map(|k| schema.index_of(k))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| anyhow::anyhow!("StatefulPivot dedup_key column not found: {}", e))
        }).transpose()?;

        // W-1 fix: pre-resolve dedup key columns once per batch.
        let resolved_dedup_keys: Option<Vec<ResolvedKeyCol<'_>>> = dedup_key_indices.as_ref().map(|indices| {
            indices.iter()
                .map(|&idx| ResolvedKeyCol::resolve(batch.column(idx)))
                .collect()
        });

        let emit_idx = schema.index_of(&self.emit_on)
            .map_err(|_| anyhow::anyhow!("StatefulPivot emit_on column '{}' not found", self.emit_on))?;

        let pivot_indices: Vec<usize> = self.pivot_columns.iter()
            .map(|c| schema.index_of(c))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| anyhow::anyhow!("StatefulPivot pivot column not found: {}", e))?;

        // Capture original Arrow DataType for each pivot column — used to restore
        // the output type after internal f64 carry-forward (e.g. Int64 byte counters
        // should not be promoted to Float64 just because state is stored as f64).
        let pivot_input_types: Vec<DataType> = pivot_indices.iter()
            .map(|&idx| schema.field(idx).data_type().clone())
            .collect();

        let passthrough_indices: Vec<usize> = self.passthrough_flags.iter()
            .filter_map(|f| schema.index_of(f).ok())
            .collect();

        let dedup_ts_idx = self.dedup_ts_column.as_ref()
            .and_then(|c| schema.index_of(c).ok());
        let dedup_ts_vals: Option<Vec<i64>> = dedup_ts_idx.map(|idx| {
            let col = batch.column(idx);
            if let Some(arr) = col.as_any().downcast_ref::<arrow::array::TimestampSecondArray>() {
                (0..arr.len()).map(|i| if arr.is_null(i) { 0 } else { arr.value(i) }).collect()
            } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                (0..arr.len()).map(|i| if arr.is_null(i) { 0 } else { arr.value(i) }).collect()
            } else {
                vec![0; col.len()]
            }
        });

        // companion_ts: ms-epoch timestamp for non-trigger (companion) rows.
        // Used for tracking pivot state freshness when dedup_ts_column is null on companion rows.
        let companion_ts_idx = self.companion_ts_column.as_ref()
            .and_then(|c| schema.index_of(c).ok());
        // Downcast once; read by index in the per-row loop (no Vec allocation)
        let companion_ts_arr: Option<&Int64Array> = companion_ts_idx.and_then(|idx| {
            batch.column(idx).as_any().downcast_ref::<Int64Array>()
        });

        // Pre-resolve emit, passthrough, and pivot columns once per batch.
        // ResolvedPivotCol reads directly from Arrow typed arrays — zero Vec<f64> copies.
        let resolved_emit_col = ResolvedPivotCol::resolve(batch.column(emit_idx));

        let resolved_passthrough_cols: Vec<ResolvedPivotCol<'_>> = passthrough_indices.iter()
            .map(|&idx| ResolvedPivotCol::resolve(batch.column(idx)))
            .collect();

        let resolved_pivot_cols: Vec<ResolvedPivotCol<'_>> = pivot_indices.iter()
            .map(|&idx| ResolvedPivotCol::resolve(batch.column(idx)))
            .collect();

        // Opt-in (pivot_flags set): a row "carries" pivot column i when its flag is non-zero
        // and the value is non-NULL — so a real 0 updates state. Empty → legacy: carries
        // only when the value is non-zero.
        let resolved_window_flags: Vec<ResolvedPivotCol<'_>> = self.pivot_flags.iter()
            .map(|f| schema.index_of(f)
                .map(|idx| ResolvedPivotCol::resolve(batch.column(idx)))
                .map_err(|_| anyhow::anyhow!("StatefulPivot pivot_flag column '{}' not found", f)))
            .collect::<Result<Vec<_>>>()?;
        let use_window_flags = !resolved_window_flags.is_empty();

        // Pre-allocate per-batch buffers
        let mut current_values = vec![0.0f64; n_pivots];
        let mut row_carries = vec![false; n_pivots];
        let mut key_buf = String::with_capacity(128);
        let mut dk_buf = String::with_capacity(192); // C-2 fix: reusable dedup key buffer
        let mut companion_hits = 0usize;
        let mut companion_misses = 0usize;

        // Identify trigger's own pivot column by name (strip "is_" prefix from emit_on flag)
        let trigger_col_name = self.emit_on.strip_prefix("is_").unwrap_or(&self.emit_on);
        let trigger_pivot_idx: Option<usize> = self.pivot_columns.iter()
            .position(|c| c == trigger_col_name);

        // Sort rows by (record_ts, is_emit) so non-emit rows update carry-forward
        // state before the emit trigger fires for the same timestamp — matches
        // Flink IntervalJoin which waits for all metrics within ±2s before joining.
        let mut row_order: Vec<usize> = (0..num_rows).collect();
        if let Some(ref ts_vals) = dedup_ts_vals {
            row_order.sort_by(|&a, &b| {
                let ts_a = ts_vals[a];
                let ts_b = ts_vals[b];
                let emit_a = if resolved_emit_col.value(a) > 0.0 { 1u8 } else { 0u8 };
                let emit_b = if resolved_emit_col.value(b) > 0.0 { 1u8 } else { 0u8 };
                ts_a.cmp(&ts_b).then(emit_a.cmp(&emit_b))
            });
        }

        // Per-row indexed arrays (processing order differs from row order after sort)
        let mut emit_mask = vec![false; num_rows];
        let mut passthrough_mask = vec![false; num_rows];
        let mut output_mask = vec![false; num_rows];
        let mut pivot_row_values: Vec<Vec<f64>> = (0..n_pivots)
            .map(|_| vec![0.0; num_rows])
            .collect();
        let mut pivot_row_has_value = vec![false; num_rows];

        for &row in &row_order {
            let is_passthrough = resolved_passthrough_cols.iter()
                .any(|col| col.value(row) > 0.0);

            if is_passthrough {
                passthrough_mask[row] = true;
                output_mask[row] = true;
                pivot_row_has_value[row] = true;
                for (i, pvs) in pivot_row_values.iter_mut().enumerate() {
                    pvs[row] = resolved_pivot_cols[i].value(row);
                }
                continue;
            }

            key_buf.clear();
            for (ki, rk) in resolved_keys.iter().enumerate() {
                if ki > 0 { key_buf.push('|'); }
                rk.write(row, &mut key_buf);
            }

            for (i, rc) in resolved_pivot_cols.iter().enumerate() {
                current_values[i] = rc.value(row);
                row_carries[i] = if use_window_flags {
                    resolved_window_flags[i].is_present(row) && !rc.is_null(row)
                } else {
                    current_values[i] != 0.0
                };
            }

            let row_ts = dedup_ts_vals.as_ref().map(|v| v[row]).unwrap_or(0);

            // For companion (non-trigger) rows: use companion_ts (ms) for value_ts tracking.
            // This gives fresh ms-granularity timestamps even when dedup_ts_column is null
            // on companion rows (e.g., decoder record_ts = null → row_ts = 0).
            // Columns the row does not carry (`row_carries[i]` false) skip the update.
            let update_ts = companion_ts_arr
                .and_then(|arr| { let ts = if arr.is_null(row) { 0 } else { arr.value(row) }; if ts != 0 { Some(ts) } else { None } })
                .unwrap_or(row_ts);

            // Two-phase get-then-entry: borrow (no clone) on the hot path for existing keys.
            let mut entry = self.state.get_mut(key_buf.as_str()).unwrap_or_else(|| {
                self.state.entry(key_buf.clone()).or_insert_with(|| PivotEntry {
                    values: vec![0.0; n_pivots],
                    value_ts: vec![0; n_pivots],
                    last_seen_epoch: input.epoch,
                })
            });
            entry.last_seen_epoch = input.epoch;
            for (i, &val) in current_values.iter().enumerate() {
                if row_carries[i] && update_ts >= entry.value_ts[i] {
                    entry.values[i] = val;
                    entry.value_ts[i] = update_ts;
                }
            }

            let mut is_emit = resolved_emit_col.value(row) > 0.0;

            // Dedup: atomic check-and-insert prevents concurrent duplicate emits
            if is_emit {
                if let Some(ref ts_vals) = dedup_ts_vals {
                    let row_ts = ts_vals[row];
                    if row_ts != 0 {
                        // C-2 fix: reuse dk_buf instead of format!() per emit row.
                        dk_buf.clear();
                        if let Some(ref rdk) = resolved_dedup_keys {
                            for (ki, rk) in rdk.iter().enumerate() {
                                if ki > 0 { dk_buf.push('|'); }
                                rk.write(row, &mut dk_buf);
                            }
                        } else {
                            dk_buf.push_str(&key_buf);
                        }
                        {
                            use std::fmt::Write;
                            let _ = write!(dk_buf, "|{}", row_ts);
                        }
                        if !self.dedup_set.insert(dk_buf.clone()) {
                            is_emit = false;
                        }
                    }
                }
            }

            if is_emit {
                let should_emit_now = if self.emit_window > 0 && row_ts != 0 {
                    (0..n_pivots).all(|i| {
                        Some(i) == trigger_pivot_idx
                            || row_carries[i]
                            || (entry.value_ts[i] != 0 && self.companion_in_window(row_ts, entry.value_ts[i]))
                    })
                } else {
                    true
                };

                if should_emit_now {
                    emit_mask[row] = true;
                    output_mask[row] = true;
                    pivot_row_has_value[row] = true;

                    // pivot_max_age: zero out pivot values whose companion_ts is stale
                    // relative to the trigger row's companion_ts (Flink tumble semantics).
                    let trigger_companion_ts: Option<i64> = companion_ts_arr
                        .and_then(|arr| { let ts = if arr.is_null(row) { 0 } else { arr.value(row) }; if ts != 0 { Some(ts) } else { None } });
                    for (i, pvs) in pivot_row_values.iter_mut().enumerate() {
                        let value = match (self.pivot_max_age, trigger_companion_ts) {
                            (Some(max_age), Some(trigger_ts)) if Some(i) != trigger_pivot_idx => {
                                if entry.value_ts[i] > 0
                                    && trigger_ts.saturating_sub(entry.value_ts[i]) <= max_age
                                {
                                    entry.values[i]
                                } else {
                                    0.0
                                }
                            }
                            _ => entry.values[i],
                        };
                        pvs[row] = value;
                    }
                } else {
                    // Buffer trigger for later resolution
                    let trigger_pivot_mask: Vec<bool> = (0..n_pivots)
                        .map(|i| Some(i) == trigger_pivot_idx || row_carries[i])
                        .collect();
                    // Log before dropping the entry so we borrow value_ts in-place.
                    debug!(
                        key = %key_buf,
                        trigger_ts = row_ts,
                        companion_ts = ?entry.value_ts,
                        emit_window = self.emit_window,
                        "StatefulPivot buffered trigger — companions not current"
                    );
                    drop(entry);
                    let mini_batch = extract_single_row(batch, row)?;
                    let emit = PendingEmit { batch: mini_batch, trigger_ts: row_ts, epoch: input.epoch, trigger_pivot_mask };
                    let evicted: Vec<PendingEmit> = {
                        let mut v = match self.pending_emits.get_mut(key_buf.as_str()) {
                            Some(v) => v,
                            None => self.pending_emits.entry(key_buf.clone()).or_default(),
                        };
                        v.push(emit);
                        match self.max_pending_per_key {
                            Some(cap) if v.len() > cap => {
                                let excess = v.len() - cap;
                                v.drain(..excess).collect()
                            }
                            _ => Vec::new(),
                        }
                    };
                    if !evicted.is_empty() {
                        warn!(
                            key = %key_buf,
                            evicted = evicted.len(),
                            max_pending_per_key = ?self.max_pending_per_key,
                            "StatefulPivot pending cap exceeded — force-emitting oldest triggers"
                        );
                        if let Some(state_entry) = self.state.get(key_buf.as_str()) {
                            for pending in &evicted {
                                resolved_batches.push(self.resolve_with_values(pending, &state_entry.values)?);
                            }
                        }
                    }
                    continue;
                }
            } else if self.emit_window > 0 {
                // Non-emit row: check if this update resolves any pending emit
                let has_pending = self.pending_emits.contains_key(&*key_buf);
                if has_pending {
                    companion_hits += 1;
                } else {
                    companion_misses += 1;
                }
                // Pass borrows directly — state and pending_emits are separate DashMaps,
                // so holding the state shard lock here does not risk deadlock.
                if has_pending {
                    self.try_resolve_pending(
                        &key_buf, &entry.values, &entry.value_ts,
                        n_pivots, &mut resolved_batches,
                    )?;
                }
                drop(entry);
                continue;
            }
        }

        // Build output from current batch
        let output_count = output_mask.iter().filter(|&&o| o).count();

        let mut result_batches = Vec::with_capacity(2);

        if output_count > 0 {
            let boolean_mask = BooleanArray::from(output_mask);
            let pivot_arrays: Vec<Arc<dyn Array>> = (0..n_pivots).map(|i| {
                let mut builder = Float64Builder::with_capacity(num_rows);
                for row in 0..num_rows {
                    if pivot_row_has_value[row] {
                        builder.append_value(pivot_row_values[i][row]);
                    } else {
                        builder.append_null();
                    }
                }
                let full_f64 = builder.finish();
                let filtered_f64 = arrow::compute::filter(&full_f64, &boolean_mask)?;
                // Restore the original column type so Int64 byte counters are not
                // permanently promoted to Float64 by the internal f64 state store.
                let final_arr: Arc<dyn Array> = match &pivot_input_types[i] {
                    DataType::Int64 => Arc::new(arrow::compute::cast(filtered_f64.as_ref(), &DataType::Int64)?) as Arc<dyn Array>,
                    DataType::Int32 => Arc::new(arrow::compute::cast(filtered_f64.as_ref(), &DataType::Int32)?) as Arc<dyn Array>,
                    _ => Arc::new(filtered_f64) as Arc<dyn Array>,
                };
                Ok(final_arr)
            }).collect::<std::result::Result<Vec<_>, arrow::error::ArrowError>>()?;

            // Pre-compute field_idx → pivot_col_idx mapping once — O(1) per field in the loop.
            // Avoids the O(F×P) linear scan that the previous `iter().position()` incurred.
            let field_to_pivot: Vec<Option<usize>> = schema.fields().iter()
                .map(|f| self.pivot_columns.iter().position(|c| c == f.name()))
                .collect();

            let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
            let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

            for (col_idx, field) in schema.fields().iter().enumerate() {
                if let Some(pivot_pos) = field_to_pivot[col_idx] {
                    // Use the original input type, not Float64, so Int64 byte counters
                    // keep their correct BQ INTEGER type end-to-end.
                    new_fields.push(Arc::new(Field::new(field.name(), pivot_input_types[pivot_pos].clone(), true)));
                    new_columns.push(pivot_arrays[pivot_pos].clone());
                } else {
                    let col = batch.column(col_idx);
                    let filtered = arrow::compute::filter(col.as_ref(), &boolean_mask)?;
                    new_fields.push(field.clone()); // Arc<Field> refcount
                    new_columns.push(Arc::new(filtered));
                }
            }

            let new_schema = Arc::new(Schema::new(new_fields));
            let new_batch = RecordBatch::try_new(new_schema, new_columns)?;
            result_batches.push(StageBatch { table_name: input.table_name.clone(), batch: new_batch, epoch: input.epoch });
        }

        if !resolved_batches.is_empty() {
            let resolved_schema = resolved_batches[0].schema();
            let merged = concat_batches_vec(&resolved_schema, &resolved_batches)?;
            result_batches.push(StageBatch { table_name: input.table_name.clone(), batch: merged, epoch: input.epoch });
        }

        let emit_count = emit_mask.iter().filter(|&&e| e).count();
        let pass_count = passthrough_mask.iter().filter(|&&p| p).count();
        let total_pending: usize = if !self.pending_emits.is_empty() {
            self.pending_emits.iter().map(|e| e.value().len()).sum()
        } else {
            0
        };
        if companion_hits > 0 || total_pending > 0 {
            info!(
                input_rows = num_rows,
                emitted = emit_count,
                passthrough = pass_count,
                resolved = resolved_batches.len(),
                pending_keys = self.pending_emits.len(),
                total_pending = total_pending,
                companion_hits,
                companion_misses,
                state_entries = self.state.len(),
                "StatefulPivot batch summary"
            );
        }

        Ok(result_batches)
    }

    fn name(&self) -> &str { "stateful_pivot" }

    fn evict_state(&self, flushed_epoch: i64) {
        // Always clean pending_emits for keys no longer in active state, regardless
        // of state_ttl — pending_emits must never grow unbounded.
        if self.state_ttl > 0 {
            let cutoff = flushed_epoch - self.state_ttl;
            let before = self.state.len();
            self.state.retain(|_, entry| entry.last_seen_epoch >= cutoff);
            let evicted = before - self.state.len();
            if evicted > 0 {
                // Bound dedup_set proportionally to surviving state entries.
                // Evict oldest arbitrarily if over limit (dedup keys have no age metadata).
                let dedup_limit = self.state.len() * 100;
                if self.dedup_set.len() > dedup_limit {
                    let excess = self.dedup_set.len() - dedup_limit;
                    let mut removed = 0;
                    self.dedup_set.retain(|_| {
                        if removed < excess { removed += 1; false } else { true }
                    });
                }
            }
        }
        // Unconditional: remove pending_emits for keys that no longer have active state.
        // Without this, pending_emits grows without bound when state_ttl is unset.
        //
        // CRITICAL: We must NOT call self.state.contains_key() inside
        // self.pending_emits.retain(), because retain() holds write locks on
        // pending_emits shards while contains_key() takes read locks on state shards.
        // Concurrent process() calls lock state→pending_emits in the opposite order,
        // creating an AB-BA deadlock that manifests as a hard hang after 15-30 minutes
        // with 30 concurrent partition tasks.
        //
        // Fix: collect keys to remove first (read-only on both maps, no cross-lock),
        // then remove them individually.
        let keys_to_remove: Vec<String> = self.pending_emits
            .iter()
            .filter(|entry| !self.state.contains_key(entry.key()))
            .map(|entry| entry.key().clone())
            .collect();
        for key in keys_to_remove {
            self.pending_emits.remove(&key);
        }

        // Completeness-based state TTL: evict incomplete entries that are older than state_ttl.
        // These are entities that never received all their metrics (lost records, producer failure).
        if self.emit_mode == EmitMode::Complete && self.state_ttl > 0 {
            let cutoff = flushed_epoch - self.state_ttl;
            let before_complete = self.complete_state.len();
            self.complete_state.retain(|_, entry| entry.epoch >= cutoff);
            let evicted_complete = before_complete - self.complete_state.len();
            if evicted_complete > 0 {
                info!(
                    evicted = evicted_complete,
                    remaining = self.complete_state.len(),
                    "StatefulPivot complete: evicted stale incomplete entries"
                );
            }
        }
    }
}

impl StatefulPivotStage {
    /// True when a companion value timestamp counts as "current" for a trigger:
    /// `trigger_ts - before <= value_ts <= trigger_ts + after`. With both sides unset this
    /// is exactly the legacy `|trigger_ts - value_ts| <= emit_window`.
    #[inline]
    fn companion_in_window(&self, trigger_ts: i64, value_ts: i64) -> bool {
        let before = self.emit_window_before.unwrap_or(self.emit_window);
        let after = self.emit_window_after.unwrap_or(self.emit_window);
        let d = value_ts - trigger_ts;
        d >= -before && d <= after
    }

    /// Completeness-based processing: accumulate metrics per entity+timestamp,
    /// emit the instant all pivot columns have been received.
    ///
    /// Performance: collects all completed entities during the row loop, then builds
    /// ONE output RecordBatch via a single `take_record_batch` + bulk pivot column
    /// replacement. Zero per-entity RecordBatch allocations.
    fn process_complete(&self, input: StageBatch) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        if num_rows == 0 {
            return Ok(vec![input]);
        }

        let n_pivots = self.pivot_columns.len();
        let all_mask: u64 = (1u64 << n_pivots) - 1;

        // Pre-resolve key columns.
        let key_indices: Vec<usize> = self.key_columns.iter()
            .map(|k| schema.index_of(k))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| anyhow::anyhow!("StatefulPivot key column not found: {}", e))?;
        let resolved_keys: Vec<ResolvedKeyCol<'_>> = key_indices.iter()
            .map(|&idx| ResolvedKeyCol::resolve(batch.column(idx)))
            .collect();

        // Pre-resolve pivot columns.
        let pivot_indices: Vec<usize> = self.pivot_columns.iter()
            .map(|c| schema.index_of(c))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| anyhow::anyhow!("StatefulPivot pivot column not found: {}", e))?;
        let resolved_pivot_cols: Vec<ResolvedPivotCol<'_>> = pivot_indices.iter()
            .map(|&idx| ResolvedPivotCol::resolve(batch.column(idx)))
            .collect();

        // Capture original Arrow types for output type restoration.
        let pivot_input_types: Vec<DataType> = pivot_indices.iter()
            .map(|&idx| schema.field(idx).data_type().clone())
            .collect();

        // Resolve dedup_ts_column (record_ts) for the composite key.
        let dedup_ts_idx = self.dedup_ts_column.as_ref()
            .and_then(|c| schema.index_of(c).ok());
        let dedup_ts_vals: Option<Vec<i64>> = dedup_ts_idx.map(|idx| {
            let col = batch.column(idx);
            if let Some(arr) = col.as_any().downcast_ref::<arrow::array::TimestampSecondArray>() {
                (0..arr.len()).map(|i| if arr.is_null(i) { 0 } else { arr.value(i) }).collect()
            } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                (0..arr.len()).map(|i| if arr.is_null(i) { 0 } else { arr.value(i) }).collect()
            } else {
                vec![0; col.len()]
            }
        });

        // Pre-resolve pivot flag columns for presence detection (complete mode).
        let resolved_flags: Vec<ResolvedPivotCol<'_>> = if !self.pivot_flags.is_empty() {
            self.pivot_flags.iter()
                .map(|f| {
                    let idx = schema.index_of(f).unwrap_or_else(|_| panic!("StatefulPivot pivot_flag column '{}' not found", f));
                    ResolvedPivotCol::resolve(batch.column(idx))
                })
                .collect()
        } else {
            vec![]
        };
        let use_flags = !resolved_flags.is_empty();

        let mut key_buf = String::with_capacity(128);
        let mut current_values = vec![0.0f64; n_pivots];

        // Batch-level collection: row index in current batch + accumulated pivot values.
        // One entry per completed entity — avoids per-entity RecordBatch allocation.
        let mut completed_rows: Vec<u32> = Vec::new();
        let mut completed_values: Vec<Vec<f64>> = Vec::new();

        for row in 0..num_rows {
            // Build entity key.
            key_buf.clear();
            for (ki, rk) in resolved_keys.iter().enumerate() {
                if ki > 0 { key_buf.push('|'); }
                rk.write(row, &mut key_buf);
            }

            // Read pivot column values for this row.
            for (i, rc) in resolved_pivot_cols.iter().enumerate() {
                current_values[i] = rc.value(row);
            }

            // Get record_ts for the composite state key.
            let row_ts = dedup_ts_vals.as_ref().map(|v| v[row]).unwrap_or(0);
            if row_ts == 0 {
                continue; // No timestamp — cannot form a unique key, skip.
            }

            // Composite key: entity_key|record_ts
            {
                use std::fmt::Write;
                let _ = write!(key_buf, "|{}", row_ts);
            }

            // Determine which pivot columns this row contributes to.
            let mut row_contributed = 0u64;
            if use_flags {
                for (i, flag) in resolved_flags.iter().enumerate() {
                    if flag.is_present(row) {
                        row_contributed |= 1u64 << i;
                    }
                }
            } else {
                for (i, &val) in current_values.iter().enumerate() {
                    if val != 0.0 {
                        row_contributed |= 1u64 << i;
                    }
                }
            }

            if row_contributed == 0 {
                continue; // Row has no metric values — nothing to accumulate.
            }

            // Skip if this entity+ts has already been emitted (dedup guard).
            if self.dedup_set.contains(&key_buf) {
                continue;
            }

            // Get-or-create entry in complete_state (no template RecordBatch stored).
            let mut entry = self.complete_state.entry(key_buf.clone()).or_insert_with(|| {
                CompleteEntry {
                    values: vec![0.0; n_pivots],
                    received: 0,
                    epoch: input.epoch,
                }
            });

            // Update accumulated values and received mask using flag-based detection.
            for (i, &val) in current_values.iter().enumerate() {
                if row_contributed & (1u64 << i) != 0 {
                    entry.values[i] = val;
                    entry.received |= 1u64 << i;
                }
            }

            // Check completeness: all pivot columns received?
            if entry.received == all_mask {
                let values_snapshot: Vec<f64> = entry.values.clone();
                drop(entry); // Release DashMap lock before mutation.
                self.complete_state.remove(&key_buf);

                // Mark as emitted to prevent duplicates from subsequent batches.
                self.dedup_set.insert(key_buf.clone());

                // Record this row index + accumulated values for batch-level output.
                completed_rows.push(row as u32);
                completed_values.push(values_snapshot);
            }
        }

        let emitted_count = completed_rows.len();
        if emitted_count > 0 || !self.complete_state.is_empty() {
            info!(
                input_rows = num_rows,
                emitted = emitted_count,
                pending_entities = self.complete_state.len(),
                "StatefulPivot complete batch summary"
            );
        }

        if completed_rows.is_empty() {
            // Return empty batch with same schema so downstream stages don't error.
            let empty = RecordBatch::new_empty(schema.clone());
            return Ok(vec![StageBatch { table_name: input.table_name, batch: empty, epoch: input.epoch }]);
        }

        // ── Batch-level output construction (ONE take + bulk pivot replace) ──

        // 1. Extract all completed rows in one bulk operation.
        let row_indices = UInt32Array::from(completed_rows);
        let template = arrow::compute::take_record_batch(batch, &row_indices)
            .map_err(|e| anyhow::anyhow!("take_record_batch for completed rows: {}", e))?;

        // 2. Build replacement pivot columns from accumulated values.
        let t_schema = template.schema();
        let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(t_schema.fields().len());
        let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(t_schema.fields().len());

        for (col_idx, field) in t_schema.fields().iter().enumerate() {
            if let Some(pivot_pos) = self.pivot_columns.iter().position(|c| c == field.name()) {
                // Replace with accumulated values, cast back to original type.
                let arr: Arc<dyn Array> = match &pivot_input_types[pivot_pos] {
                    DataType::Int64 => {
                        let vals: Vec<i64> = completed_values.iter().map(|v| v[pivot_pos] as i64).collect();
                        Arc::new(Int64Array::from(vals))
                    }
                    DataType::Int32 => {
                        let vals: Vec<i32> = completed_values.iter().map(|v| v[pivot_pos] as i32).collect();
                        Arc::new(Int32Array::from(vals))
                    }
                    _ => {
                        let vals: Vec<f64> = completed_values.iter().map(|v| v[pivot_pos]).collect();
                        Arc::new(Float64Array::from(vals))
                    }
                };
                new_fields.push(Arc::new(Field::new(field.name(), pivot_input_types[pivot_pos].clone(), true)));
                new_columns.push(arr);
            } else {
                // Keep the template's non-pivot column as-is (zero-copy Arc share).
                new_fields.push(field.clone());
                new_columns.push(template.column(col_idx).clone());
            }
        }

        let out_schema = Arc::new(Schema::new(new_fields));
        let out_batch = RecordBatch::try_new(out_schema, new_columns)?;

        // Quantize epoch to 60-second boundaries so all completed entities within
        // the same minute coalesce into a single merge window/shard. Without this,
        // each entity gets its own ms-granularity window → hundreds of tiny serial
        // GCS writes that block the merge loop and starve the consumer.
        let quantized_epoch = (input.epoch / 60_000) * 60_000;
        Ok(vec![StageBatch { table_name: input.table_name, batch: out_batch, epoch: quantized_epoch }])
    }

    /// Check if any pending emit for this entity can be resolved with current state.
    fn try_resolve_pending(
        &self,
        key: &str,
        values: &[f64],
        value_ts: &[i64],
        n_pivots: usize,
        resolved: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        if let Some(mut pending_list) = self.pending_emits.get_mut(key) {
            let mut i = 0;
            let mut resolved_count = 0usize;
            while i < pending_list.len() {
                let trigger_ts = pending_list[i].trigger_ts;
                let mask = &pending_list[i].trigger_pivot_mask;
                let companions_current = (0..n_pivots).all(|pi| {
                    mask[pi]
                        || (value_ts[pi] != 0 && self.companion_in_window(trigger_ts, value_ts[pi]))
                });
                if companions_current {
                    let pending = pending_list.remove(i);
                    resolved.push(self.resolve_with_values(&pending, values)?);
                    resolved_count += 1;
                } else {
                    let distances: Vec<i64> = (0..n_pivots)
                        .map(|pi| if mask[pi] { 0 } else { (trigger_ts - value_ts[pi]).abs() })
                        .collect();
                    debug!(
                        key = %key,
                        trigger_ts,
                        companion_ts = ?value_ts,
                        distances = ?distances,
                        mask = ?mask,
                        "StatefulPivot pending NOT resolved — companion timestamps too far"
                    );
                    i += 1;
                }
            }
            if resolved_count > 0 {
                info!(
                    key = %key,
                    resolved = resolved_count,
                    remaining = pending_list.len(),
                    "StatefulPivot resolved pending emits via companion update"
                );
            }
        }
        if self.pending_emits.get(key).map_or(false, |v| v.is_empty()) {
            self.pending_emits.remove(key);
        }
        Ok(())
    }

    /// Rebuild a buffered trigger row with the given pivot values, restoring the
    /// original pivot column types from the pending batch's schema.
    fn resolve_with_values(&self, pending: &PendingEmit, values: &[f64]) -> Result<RecordBatch> {
        let pending_pivot_types: Vec<DataType> = self.pivot_columns.iter()
            .map(|col| {
                pending.batch.schema().index_of(col)
                    .map(|idx| pending.batch.schema().field(idx).data_type().clone())
                    .unwrap_or(DataType::Float64)
            })
            .collect();
        replace_pivot_values(
            &pending.batch, &self.pivot_columns, &pending_pivot_types, values,
            &pending.trigger_pivot_mask,
        )
    }

    /// True when a trigger buffered at `pending_epoch` has waited past the timeout.
    /// With `pending_timeout_ms` set, both epochs are normalised to ms first so the
    /// timeout means the same on second-epoch and ms-epoch (Kafka) sources.
    fn pending_expired(&self, pending_epoch: i64, current_epoch: i64) -> bool {
        match self.pending_timeout_ms {
            Some(timeout_ms) => {
                normalize_epoch_to_ms(current_epoch) - normalize_epoch_to_ms(pending_epoch) > timeout_ms
            }
            None => current_epoch > pending_epoch + LEGACY_FLUSH_TOLERANCE,
        }
    }

    /// Flush timed-out pending emits with carried-forward state values, so companion
    /// metrics from other partitions have time to arrive and update shared state.
    pub fn flush_pending(
        &self,
        current_epoch: i64,
        resolved: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let keys_to_clean: Vec<String> = self.pending_emits.iter()
            .filter(|e| e.value().iter().any(|p| self.pending_expired(p.epoch, current_epoch)))
            .map(|e| e.key().clone())
            .collect();
        let mut flushed_count = 0usize;
        let mut dropped_count = 0usize;
        for key in keys_to_clean {
            if let Some(mut pending_list) = self.pending_emits.get_mut(&key) {
                let mut i = 0;
                while i < pending_list.len() {
                    if self.pending_expired(pending_list[i].epoch, current_epoch) {
                        let pending = pending_list.remove(i);
                        if let Some(state_entry) = self.state.get(&key) {
                            resolved.push(self.resolve_with_values(&pending, &state_entry.values)?);
                            flushed_count += 1;
                        } else {
                            // State evicted while the trigger was buffered — nothing to carry forward.
                            dropped_count += 1;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            if self.pending_emits.get(&key).map_or(false, |v| v.is_empty()) {
                self.pending_emits.remove(&key);
            }
        }
        if flushed_count > 0 {
            info!(
                flushed = flushed_count,
                remaining_pending = self.pending_emits.len(),
                pending_timeout_ms = ?self.pending_timeout_ms,
                "StatefulPivot flushed timed-out pending emits"
            );
        }
        if dropped_count > 0 {
            warn!(
                dropped = dropped_count,
                "StatefulPivot dropped timed-out pending emits — key state already evicted"
            );
        }
        Ok(())
    }
}

/// Read a column as f64 values. NULL → 0.0.
/// NOTE: All callers have been replaced by `ResolvedPivotCol` — this function is retained
/// temporarily for reference. Remove in next cleanup pass.
#[allow(dead_code)]
#[inline]
fn read_f64_column(col: &Arc<dyn Array>) -> Vec<f64> {
    let len = col.len();
    let mut vals = Vec::with_capacity(len);

    if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        for i in 0..len {
            vals.push(if arr.is_null(i) { 0.0 } else { arr.value(i) });
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        for i in 0..len {
            vals.push(if arr.is_null(i) { 0.0 } else { arr.value(i) as f64 });
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        for i in 0..len {
            vals.push(if arr.is_null(i) { 0.0 } else { arr.value(i) as f64 });
        }
    } else {
        vals.resize(len, 0.0);
    }
    vals
}



/// Extract a single row from a RecordBatch into a new 1-row batch.
fn extract_single_row(batch: &RecordBatch, row: usize) -> Result<RecordBatch> {
    let indices = UInt32Array::from(vec![row as u32]);
    let columns: Vec<Arc<dyn Array>> = batch.columns().iter()
        .map(|col| {
            arrow::compute::take(col.as_ref(), &indices, None)
                .map(|a| Arc::new(a) as Arc<dyn Array>)
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// Replace companion pivot columns with state values; keep trigger's own values from stored batch.
/// `pivot_input_types` must match `pivot_columns` length — used to restore the original Arrow type
/// (e.g. Int64 for byte counters) after internal f64 carry-forward.
fn replace_pivot_values(
    batch: &RecordBatch,
    pivot_columns: &[String],
    pivot_input_types: &[DataType],
    state_values: &[f64],
    trigger_pivot_mask: &[bool],
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
    let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        if let Some(pivot_pos) = pivot_columns.iter().position(|c| c == field.name()) {
            let out_type = pivot_input_types.get(pivot_pos).unwrap_or(&DataType::Float64);
            new_fields.push(Arc::new(Field::new(field.name(), out_type.clone(), true)));
            let f64_arr: Arc<dyn Array> = if trigger_pivot_mask[pivot_pos] {
                // Trigger's own metric: read directly from the Arrow column (single-row batch).
                // ResolvedPivotCol eliminates the Vec<f64> allocation from read_f64_column.
                let val = ResolvedPivotCol::resolve(batch.column(col_idx)).value(0);
                Arc::new(Float64Array::from(vec![val])) as Arc<dyn Array>
            } else {
                // Companion metric: use carry-forward value from state
                Arc::new(Float64Array::from(vec![state_values[pivot_pos]])) as Arc<dyn Array>
            };
            // Restore original type if needed
            let final_col: Arc<dyn Array> = match out_type {
                DataType::Int64 => Arc::new(arrow::compute::cast(f64_arr.as_ref(), &DataType::Int64)?) as Arc<dyn Array>,
                DataType::Int32 => Arc::new(arrow::compute::cast(f64_arr.as_ref(), &DataType::Int32)?) as Arc<dyn Array>,
                _ => f64_arr,
            };
            new_columns.push(final_col);
        } else {
            new_fields.push(field.clone()); // Arc<Field> refcount
            new_columns.push(batch.column(col_idx).clone());
        }
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_columns)?)
}

/// Concatenate multiple RecordBatches into one.
fn concat_batches_vec(schema: &Arc<Schema>, batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    Ok(arrow::compute::concat_batches(schema, batches)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    /// Helper: build a RecordBatch with a string key column, a pivot column of given type,
    /// and a boolean emit flag (1.0 = emit).
    fn make_pivot_batch(
        key_vals: Vec<&str>,
        pivot_vals_f64: Vec<f64>,
        pivot_type: DataType,
        emit_flags: Vec<f64>,
    ) -> RecordBatch {
        let _n = key_vals.len();
        let key_col: Arc<dyn Array> = Arc::new(StringArray::from(key_vals));
        let emit_col: Arc<dyn Array> = Arc::new(Float64Array::from(emit_flags));

        let pivot_col: Arc<dyn Array> = match &pivot_type {
            DataType::Int64 => Arc::new(Int64Array::from(
                pivot_vals_f64.iter().map(|&v| v as i64).collect::<Vec<_>>()
            )),
            DataType::Float64 => Arc::new(Float64Array::from(pivot_vals_f64)),
            _ => panic!("unsupported pivot type in test helper"),
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("entity_key", DataType::Utf8, false),
            Field::new("bytes_granted", pivot_type, true),
            Field::new("is_bytes_granted", DataType::Float64, true),
        ]));
        RecordBatch::try_new(schema, vec![key_col, pivot_col, emit_col]).unwrap()
    }

    fn make_stage() -> StatefulPivotStage {
        StatefulPivotStage {
            key_columns: vec!["entity_key".into()],
            emit_mode: EmitMode::Window,
            emit_on: "is_bytes_granted".into(),
            pivot_columns: vec!["bytes_granted".into()],
            pivot_flags: vec![],
            passthrough_flags: vec![],
            state_ttl: 60,
            state: Arc::new(DashMap::new()),
            dedup_ts_column: None,
            dedup_key_columns: None,
            dedup_set: Arc::new(DashSet::new()),
            emit_window: 0,
            emit_window_before: None,
            emit_window_after: None,
            pending_emits: Arc::new(DashMap::new()),
            complete_state: Arc::new(DashMap::new()),
            companion_ts_column: None,
            pivot_max_age: None,
            pending_timeout_ms: None,
            max_pending_per_key: None,
        }
    }

    /// Int64 pivot columns (byte counters) must NOT be promoted to Float64 by
    /// the internal f64 carry-forward. The output RecordBatch field type must be Int64.
    #[tokio::test]
    async fn test_int64_pivot_column_preserves_type() {
        let stage = make_stage();
        let batch = make_pivot_batch(
            vec!["entity-1", "entity-1"],
            vec![1_234_567_890.0, 1_234_567_890.0],
            DataType::Int64,
            vec![0.0, 1.0], // first row = companion, second = emit trigger
        );
        let ctx = StageContext::test_default();
        let input = StageBatch { table_name: Some("smac_stats".to_string()), batch, epoch: 1 };
        let outputs = stage.process(input, &ctx).await.unwrap();

        assert!(!outputs.is_empty(), "Should emit at least one batch");
        let out_batch = &outputs[0].batch;

        let schema = out_batch.schema();
        let bytes_field = schema.field_with_name("bytes_granted").unwrap();
        assert_eq!(
            bytes_field.data_type(), &DataType::Int64,
            "bytes_granted pivot column must remain Int64, not be promoted to Float64"
        );

        let bytes_col = out_batch.column_by_name("bytes_granted").unwrap();
        let int_arr = bytes_col.as_any().downcast_ref::<Int64Array>()
            .expect("bytes_granted output must be Int64Array");
        assert_eq!(int_arr.value(0), 1_234_567_890i64,
            "Value must be preserved exactly through f64 carry-forward");
    }

    /// Float64 pivot columns (e.g., throughput rates) must remain Float64.
    /// Regression guard: existing behavior must not break.
    #[tokio::test]
    async fn test_float64_pivot_column_preserves_type() {
        let stage = make_stage();
        let batch = make_pivot_batch(
            vec!["entity-1", "entity-1"],
            vec![12345.678, 12345.678],
            DataType::Float64,
            vec![0.0, 1.0],
        );
        let ctx = StageContext::test_default();
        let input = StageBatch { table_name: Some("smac_stats".to_string()), batch, epoch: 1 };
        let outputs = stage.process(input, &ctx).await.unwrap();

        assert!(!outputs.is_empty(), "Should emit at least one batch");
        let out_batch = &outputs[0].batch;

        let schema = out_batch.schema();
        let bytes_field = schema.field_with_name("bytes_granted").unwrap();
        assert_eq!(
            bytes_field.data_type(), &DataType::Float64,
            "Float64 pivot column must remain Float64"
        );
        let bytes_col = out_batch.column_by_name("bytes_granted").unwrap();
        let f64_arr = bytes_col.as_any().downcast_ref::<Float64Array>()
            .expect("bytes_granted output must be Float64Array");
        assert!((f64_arr.value(0) - 12345.678).abs() < 0.001,
            "Float64 value must be preserved");
    }

    /// Helper to test the temporal buffering mechanics
    fn make_time_pivot_batch(
        key_vals: Vec<&str>,
        companion_vals: Vec<f64>,
        trigger_vals: Vec<f64>,
        record_ts_vals: Vec<i64>,
        emit_flags: Vec<f64>,
    ) -> RecordBatch {
        let key_col: Arc<dyn Array> = Arc::new(StringArray::from(key_vals));
        let comp_col: Arc<dyn Array> = Arc::new(Float64Array::from(companion_vals));
        let trig_col: Arc<dyn Array> = Arc::new(Float64Array::from(trigger_vals));
        let ts_col: Arc<dyn Array> = Arc::new(Int64Array::from(record_ts_vals));
        let emit_col: Arc<dyn Array> = Arc::new(Float64Array::from(emit_flags));

        let schema = Arc::new(Schema::new(vec![
            Field::new("entity_key", DataType::Utf8, false),
            Field::new("companion_metric", DataType::Float64, true),
            Field::new("trigger_metric", DataType::Float64, true),
            Field::new("record_ts", DataType::Int64, true),
            Field::new("is_any_metric", DataType::Float64, true),
        ]));
        RecordBatch::try_new(schema, vec![key_col, comp_col, trig_col, ts_col, emit_col]).unwrap()
    }

    fn make_temporal_stage(emit_window: i64) -> StatefulPivotStage {
        StatefulPivotStage {
            key_columns: vec!["entity_key".into()],
            emit_mode: EmitMode::Window,
            emit_on: "is_any_metric".into(),
            pivot_columns: vec!["companion_metric".into(), "trigger_metric".into()],
            pivot_flags: vec![],
            passthrough_flags: vec![],
            state_ttl: 60,
            state: Arc::new(DashMap::new()),
            dedup_ts_column: Some("record_ts".into()),
            dedup_key_columns: None,
            dedup_set: Arc::new(DashSet::new()),
            emit_window,
            emit_window_before: None,
            emit_window_after: None,
            pending_emits: Arc::new(DashMap::new()),
            complete_state: Arc::new(DashMap::new()),
            companion_ts_column: None,
            pivot_max_age: None,
            pending_timeout_ms: None,
            max_pending_per_key: None,
        }
    }

    /// Buffer one trigger (companion never seen) for `entity-1` at the given epoch.
    async fn buffer_one_trigger(stage: &StatefulPivotStage, record_ts: i64, epoch: i64) {
        let batch = make_time_pivot_batch(
            vec!["entity-1"], vec![0.0], vec![50.0], vec![record_ts], vec![1.0],
        );
        let ctx = StageContext::test_default();
        let input = StageBatch { table_name: Some("test".to_string()), batch, epoch };
        let outputs = stage.process(input, &ctx).await.unwrap();
        assert!(outputs.is_empty(), "trigger without companion must buffer");
    }

    /// Kafka sources use ms epochs: pending_timeout_ms must wait the full timeout,
    /// not the legacy 50 epoch units (= 50 ms).
    #[tokio::test]
    async fn test_pending_timeout_ms_on_ms_epochs() {
        let mut stage = make_temporal_stage(5_000);
        stage.pending_timeout_ms = Some(50_000);
        let t0 = 1_761_000_000_000i64; // ms epoch
        buffer_one_trigger(&stage, t0, t0).await;

        let mut resolved = vec![];
        stage.flush_pending(t0 + 100, &mut resolved).unwrap();
        assert!(resolved.is_empty(), "100 ms later must still be pending (legacy flushed at 50 ms)");
        stage.flush_pending(t0 + 50_000, &mut resolved).unwrap();
        assert!(resolved.is_empty(), "exactly at timeout must still be pending");
        stage.flush_pending(t0 + 50_001, &mut resolved).unwrap();
        assert_eq!(resolved.len(), 1, "past timeout must flush");
        assert!(stage.pending_emits.is_empty());
    }

    /// Second-epoch sources: the same pending_timeout_ms means the same wall time.
    #[tokio::test]
    async fn test_pending_timeout_ms_on_second_epochs() {
        let mut stage = make_temporal_stage(5);
        stage.pending_timeout_ms = Some(50_000);
        let t0 = 1_761_000_000i64; // seconds epoch
        buffer_one_trigger(&stage, t0, t0).await;

        let mut resolved = vec![];
        stage.flush_pending(t0 + 50, &mut resolved).unwrap();
        assert!(resolved.is_empty(), "50 s later must still be pending");
        stage.flush_pending(t0 + 51, &mut resolved).unwrap();
        assert_eq!(resolved.len(), 1, "51 s later must flush");
    }

    /// Without pending_timeout_ms the legacy 50-epoch-unit tolerance is kept.
    #[tokio::test]
    async fn test_pending_timeout_unset_keeps_legacy_tolerance() {
        let stage = make_temporal_stage(5_000);
        let t0 = 1_761_000_000_000i64;
        buffer_one_trigger(&stage, t0, t0).await;

        let mut resolved = vec![];
        stage.flush_pending(t0 + 50, &mut resolved).unwrap();
        assert!(resolved.is_empty());
        stage.flush_pending(t0 + 51, &mut resolved).unwrap();
        assert_eq!(resolved.len(), 1, "legacy: flushes after 50 ms on ms epochs");
    }

    /// max_pending_per_key force-emits the oldest triggers instead of growing unbounded.
    #[tokio::test]
    async fn test_max_pending_per_key_force_emits_oldest() {
        let mut stage = make_temporal_stage(5_000);
        stage.pending_timeout_ms = Some(60_000);
        stage.max_pending_per_key = Some(2);

        let ctx = StageContext::test_default();
        let t0 = 1_761_000_000_000i64;
        let mut emitted = 0usize;
        for i in 0..3i64 {
            let batch = make_time_pivot_batch(
                vec!["entity-1"], vec![0.0], vec![50.0 + i as f64], vec![t0 + i * 60_000], vec![1.0],
            );
            let input = StageBatch { table_name: Some("test".to_string()), batch, epoch: t0 + i };
            for out in stage.process(input, &ctx).await.unwrap() {
                emitted += out.batch.num_rows();
            }
        }
        assert_eq!(emitted, 1, "third trigger must force-emit the oldest");
        assert_eq!(stage.pending_emits.get("entity-1").unwrap().len(), 2, "cap holds at 2");
        assert_eq!(stage.pending_emits.get("entity-1").unwrap()[0].trigger_ts, t0 + 60_000,
            "oldest (t0) was the one evicted");
    }

    #[tokio::test]
    async fn test_emit_window_buffers_and_flushes_when_exceeded() {
        // Use a 2ms window (like the PROD bug where emit_window was 2 but data is ms).
        let stage = make_temporal_stage(2);
        
        let batch = make_time_pivot_batch(
            vec!["entity-1", "entity-1"],
            vec![100.0, 0.0],  // first metric arrives
            vec![0.0, 50.0],   // second metric arrives later
            vec![1000, 6000],  // 5 seconds apart
            vec![1.0, 1.0],    // both try to trigger emit
        );
        let ctx = StageContext::test_default();
        let input = StageBatch { table_name: Some("test".to_string()), batch, epoch: 1 };
        
        let outputs = stage.process(input, &ctx).await.unwrap();
        
        // Because metrics are 5000ms apart (> 2ms window), NEITHER should emit immediately.
        // Both will be buffered waiting for the missing metric or timeout.
        assert!(outputs.is_empty(), "Expected outputs to be buffered because they fall outside the 2ms window");
        
        assert_eq!(stage.pending_emits.get("entity-1").unwrap().len(), 2, "Both rows should be buffered");

        // Now advance epoch past LEGACY_FLUSH_TOLERANCE (50; pending_timeout_ms unset)
        let mut resolved = vec![];
        stage.flush_pending(55, &mut resolved).unwrap(); // 55 > 1 + 50/2 (1 + 25 = 26)
        
        assert_eq!(resolved.len(), 2, "Expected 2 buffered batches to be flushed");
        assert!(stage.pending_emits.is_empty(), "Buffer should be empty after flush");
    }

    #[tokio::test]
    async fn test_emit_window_emits_immediately_if_within_window() {
        // Use a 120,000ms window (2 minutes, the CORRECT configuration).
        let stage = make_temporal_stage(120000);
        
        let batch = make_time_pivot_batch(
            vec!["entity-1", "entity-1"],
            vec![100.0, 0.0],
            vec![0.0, 50.0],
            vec![1000, 6000],  // 5 seconds apart
            vec![1.0, 1.0],
        );
        let ctx = StageContext::test_default();
        let input = StageBatch { table_name: Some("test".to_string()), batch, epoch: 1 };
        
        let outputs = stage.process(input, &ctx).await.unwrap();
        
        // Row 1 will buffer because it is the FIRST metric and trigger_metric is missing 
        // (its value_ts is 0, so it fails the within-window check).
        // Row 2 will EMIT IMMEDIATELY because companion_metric was seen at ts=1000, 
        // row_ts is 6000, and 6000-1000 = 5000 <= 120000 window.
        assert_eq!(outputs.len(), 1, "Expected 1 row to emit immediately (Row 2)");
        
        let out_batch = &outputs[0].batch;
        assert_eq!(out_batch.num_rows(), 1);
        
        let comp_col = out_batch.column_by_name("companion_metric").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let trig_col = out_batch.column_by_name("trigger_metric").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        
        assert_eq!(comp_col.value(0), 100.0, "Carried forward the 100.0 from row 1");
        assert_eq!(trig_col.value(0), 50.0, "Used 50.0 from row 2");
    }

    // ─── Scheduler/decoder (EU, VS3 L2) shape: pivot_flags + asymmetric window ───

    /// One row of the scheduler/decoder pivot. `delta: None` = NULL delta.
    struct SdRow { decoder: bool, total: f64, delta: Option<f64>, ts: i64 }

    fn dec(total: f64, delta: Option<f64>, ts: i64) -> SdRow { SdRow { decoder: true, total, delta, ts } }
    fn sch(ts: i64) -> SdRow { SdRow { decoder: false, total: 0.0, delta: None, ts } }

    fn make_sd_batch(rows: &[SdRow]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("xport_total", DataType::Float64, true),
            Field::new("xport_delta", DataType::Float64, true),
            Field::new("is_decoder", DataType::Float64, true),
            Field::new("is_scheduler", DataType::Float64, true),
            Field::new("record_ts", DataType::Int64, true),
        ]));
        let total: Float64Array = rows.iter()
            .map(|r| if r.decoder { Some(r.total) } else { None }).collect();
        let delta: Float64Array = rows.iter()
            .map(|r| if r.decoder { r.delta } else { None }).collect();
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec!["b1"; rows.len()])),
            Arc::new(total),
            Arc::new(delta),
            Arc::new(Float64Array::from(rows.iter().map(|r| if r.decoder { 1.0 } else { 0.0 }).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| if r.decoder { 0.0 } else { 1.0 }).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.ts).collect::<Vec<_>>())),
        ]).unwrap()
    }

    fn make_sd_stage(emit_window: i64, with_flags: bool) -> StatefulPivotStage {
        StatefulPivotStage {
            key_columns: vec!["bsid".into()],
            emit_mode: EmitMode::Window,
            emit_on: "is_scheduler".into(),
            pivot_columns: vec!["xport_total".into(), "xport_delta".into()],
            pivot_flags: if with_flags { vec!["is_decoder".into(), "is_decoder".into()] } else { vec![] },
            passthrough_flags: vec![],
            state_ttl: 300_000,
            state: Arc::new(DashMap::new()),
            dedup_ts_column: Some("record_ts".into()),
            dedup_key_columns: None,
            dedup_set: Arc::new(DashSet::new()),
            emit_window,
            emit_window_before: None,
            emit_window_after: None,
            pending_emits: Arc::new(DashMap::new()),
            complete_state: Arc::new(DashMap::new()),
            companion_ts_column: None,
            pivot_max_age: None,
            pending_timeout_ms: Some(60_000),
            max_pending_per_key: Some(10),
        }
    }

    /// Run one batch; return emitted (xport_total, xport_delta) pairs.
    async fn run_sd(stage: &StatefulPivotStage, rows: &[SdRow], epoch: i64) -> Vec<(f64, f64)> {
        let ctx = StageContext::test_default();
        let input = StageBatch { table_name: Some("t".into()), batch: make_sd_batch(rows), epoch };
        let mut out = vec![];
        for b in stage.process(input, &ctx).await.unwrap() {
            let t = b.batch.column_by_name("xport_total").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().clone();
            let d = b.batch.column_by_name("xport_delta").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().clone();
            for i in 0..b.batch.num_rows() { out.push((t.value(i), d.value(i))); }
        }
        out
    }

    const T0: i64 = 1_761_000_000_000; // ms epoch

    /// Regression guard: without pivot_flags a decoder delta of 0 is still treated as
    /// absent (legacy carry-forward). Documents the behaviour other jobs keep.
    #[tokio::test]
    async fn test_window_no_flags_keeps_legacy_zero_as_absent() {
        let stage = make_sd_stage(0, false);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0)], T0).await;
        run_sd(&stage, &[dec(1000.0, Some(0.0), T0 + 60_000)], T0 + 60_000).await;
        let out = run_sd(&stage, &[sch(T0 + 61_000)], T0 + 61_000).await;
        assert_eq!(out, vec![(1000.0, 100.0)], "legacy carries last non-zero delta");
    }

    /// Fix A: with pivot_flags a flagged decoder row stores its real 0 delta
    /// (VS3 L2 example: bsid 12000200c944, 2026-10-25 02:05:40).
    #[tokio::test]
    async fn test_window_pivot_flags_store_zero_delta() {
        let stage = make_sd_stage(0, true);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0)], T0).await;
        run_sd(&stage, &[dec(1000.0, Some(0.0), T0 + 60_000)], T0 + 60_000).await;
        let out = run_sd(&stage, &[sch(T0 + 61_000)], T0 + 61_000).await;
        assert_eq!(out, vec![(1000.0, 0.0)], "zero delta must not be replaced by the stale 100");
    }

    /// Fix A: a NULL value is still skipped even when the row is flagged.
    #[tokio::test]
    async fn test_window_pivot_flags_skip_null_values() {
        let stage = make_sd_stage(0, true);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0)], T0).await;
        run_sd(&stage, &[dec(1200.0, None, T0 + 60_000)], T0 + 60_000).await;
        let out = run_sd(&stage, &[sch(T0 + 61_000)], T0 + 61_000).await;
        assert_eq!(out, vec![(1200.0, 100.0)], "NULL delta keeps previous; total updates");
    }

    /// Fix A: scheduler (trigger) rows never touch decoder columns when flags are set.
    #[tokio::test]
    async fn test_window_pivot_flags_trigger_rows_do_not_update_state() {
        let stage = make_sd_stage(0, true);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0)], T0).await;
        let out = run_sd(&stage, &[sch(T0 + 1_000), sch(T0 + 61_000)], T0 + 61_000).await;
        assert_eq!(out, vec![(1000.0, 100.0), (1000.0, 100.0)]);
    }

    /// Fix A with emit_window: an idle (delta 0) decoder reading resolves a buffered
    /// trigger. Legacy leaves it pending because the delta column's ts never advances.
    #[tokio::test]
    async fn test_window_pivot_flags_zero_delta_resolves_pending() {
        for (with_flags, expect) in [(true, vec![(1000.0, 0.0)]), (false, vec![])] {
            let stage = make_sd_stage(50_000, with_flags);
            run_sd(&stage, &[dec(1000.0, Some(100.0), T0)], T0).await;
            // Scheduler 70 s after the last decoder reading → not current → buffered.
            assert!(run_sd(&stage, &[sch(T0 + 70_000)], T0 + 70_000).await.is_empty());
            let out = run_sd(&stage, &[dec(1000.0, Some(0.0), T0 + 80_000)], T0 + 80_000).await;
            assert_eq!(out, expect, "with_flags={}", with_flags);
            assert_eq!(stage.pending_emits.is_empty(), with_flags);
        }
    }

    /// Fix B: unset before/after is exactly the legacy symmetric ±emit_window check.
    #[test]
    fn test_companion_in_window_unset_matches_symmetric() {
        let stage = make_sd_stage(50_000, false);
        for d in [-50_001i64, -50_000, -10_001, -10_000, 0, 10_000, 50_000, 50_001] {
            assert_eq!(stage.companion_in_window(T0, T0 + d), d.abs() <= 50_000, "d={}", d);
        }
    }

    /// Fix B: asymmetric bounds are inclusive on both sides.
    #[test]
    fn test_companion_in_window_asymmetric_bounds() {
        let mut stage = make_sd_stage(50_000, false);
        stage.emit_window_before = Some(10_000);
        stage.emit_window_after = Some(50_000);
        for (d, ok) in [(-10_001i64, false), (-10_000, true), (0, true), (50_000, true), (50_001, false)] {
            assert_eq!(stage.companion_in_window(T0, T0 + d), ok, "d={}", d);
        }
        // Only one side set → the other defaults to emit_window.
        stage.emit_window_after = None;
        assert!(stage.companion_in_window(T0, T0 + 50_000));
        assert!(!stage.companion_in_window(T0, T0 - 10_001));
    }

    /// Fix B (EU case): previous decoder reading 30 s before the scheduler.
    /// Symmetric ±50 s pairs it immediately (stale); asymmetric −10/+50 s waits for the
    /// decoder reading that arrives 20 s after the scheduler.
    #[tokio::test]
    async fn test_asymmetric_window_waits_for_next_decoder_reading() {
        // Symmetric (legacy): emits immediately with the previous reading.
        let stage = make_sd_stage(50_000, true);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0 - 30_000)], T0 - 30_000).await;
        assert_eq!(run_sd(&stage, &[sch(T0)], T0).await, vec![(1000.0, 100.0)]);

        // Asymmetric: buffers, then resolves with the next reading.
        let mut stage = make_sd_stage(50_000, true);
        stage.emit_window_before = Some(10_000);
        stage.emit_window_after = Some(50_000);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0 - 30_000)], T0 - 30_000).await;
        assert!(run_sd(&stage, &[sch(T0)], T0).await.is_empty(), "previous reading is not current");
        let out = run_sd(&stage, &[dec(1250.0, Some(250.0), T0 + 20_000)], T0 + 20_000).await;
        assert_eq!(out, vec![(1250.0, 250.0)]);
        assert!(stage.pending_emits.is_empty());
    }

    /// Fix B: a decoder reading within `before` of the scheduler still emits immediately.
    #[tokio::test]
    async fn test_asymmetric_window_emits_immediately_when_recent() {
        let mut stage = make_sd_stage(50_000, true);
        stage.emit_window_before = Some(10_000);
        stage.emit_window_after = Some(50_000);
        run_sd(&stage, &[dec(1000.0, Some(100.0), T0 - 5_000)], T0 - 5_000).await;
        assert_eq!(run_sd(&stage, &[sch(T0)], T0).await, vec![(1000.0, 100.0)]);
    }
}

