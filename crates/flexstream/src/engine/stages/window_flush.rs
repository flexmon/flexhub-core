//! Window flush stage — yields the full ring buffer union every slide interval.
//!
//! This is the second half of the sliding window split. It:
//! 1. Checks whether the slide interval (60s wall-clock) has elapsed
//! 2. If yes, unions ALL entries in the ring buffer into a single `RecordBatch`
//! 3. Returns that ONE combined batch to downstream stages
//!
//! ## Design Guarantee: ONE batch per slide tick
//!
//! The old design maintained per-WindowKey slices in `state.pending` and emitted
//! a separate `StageBatch` for every closed window. This caused the
//! `StageChainExecutor` to fan-out and run `cross_zone_similarity` + `llm_synthesize`
//! independently for every closed window — firing O(N) Gemini calls per evaluation.
//!
//! The new ring buffer design stores each incident **once** and this flush emits
//! **exactly one** combined batch containing every incident accumulated in the last
//! `window_size_secs` seconds. Downstream stages (`cross_zone_similarity`,
//! `llm_synthesize`, `webhook_dispatch`) execute exactly once per 60s slide tick.
//!
//! ## Eager eval
//!
//! `eager_eval` (default: true for sliding windows) controls whether the flush fires
//! on each incoming batch (throttled to once per slide_interval) rather than waiting
//! for the full window to fill based on event-time watermark advancement.
//!
//! With `eager_eval=true`, the first flush fires as soon as the first batch arrives,
//! then every `slide_interval` wall-clock seconds thereafter. This gives sub-window
//! latency for initial incident reporting without waiting for the full 15-minute
//! window to fill from cold start.
//!
//! With `eager_eval=false`, the flush fires only when the watermark advances past a
//! window boundary — i.e., when enough event-time has accumulated. For sparse incident
//! streams this can cause long delays (up to the full window size + tolerance).

use anyhow::Result;
use async_trait::async_trait;
use ahash::AHashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{debug, info};

use crate::engine::aggregator::AggPlan;
use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::stages::window_assign::WindowAccumulatorState;

/// Window flush stage.
///
/// On each invocation (once per incoming Kafka batch), checks if the slide
/// interval has elapsed. If yes, unions all ring buffer entries into a single
/// output batch. For tumbling windows, falls back to the watermark-closed path.
pub struct WindowFlushStage {
    /// Shared accumulator state (also written by WindowAssignStage).
    pub state: Arc<Mutex<WindowAccumulatorState>>,
    /// Aggregation plan (for Phase 4 GROUP BY materialization).
    pub agg_plan: Arc<AggPlan>,
    /// GROUP BY column names.
    pub group_by: Vec<String>,
    /// When true, emit the ring buffer union once per slide_interval wall-clock.
    pub eager_eval: bool,
    /// Slide interval for eager evaluation throttling.
    pub slide_interval: Duration,
}

#[async_trait]
impl Stage for WindowFlushStage {
    async fn process(
        &self,
        _input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let mut state = self.state.lock().await;
        let watermark = state.watermark();

        // ── Tumbling window path (legacy) ─────────────────────────────────────
        // Tumbling windows still use the pending Vec<(WindowKey, RecordBatch)> store.
        // A window closes when its end <= watermark.
        if !state.pending.is_empty() {
            let mut grouped: AHashMap<
                crate::engine::window::WindowKey,
                Vec<arrow::record_batch::RecordBatch>,
            > = AHashMap::with_capacity(state.pending.len().max(8));

            for (wk, batch) in state.pending.drain(..) {
                grouped.entry(wk).or_default().push(batch);
            }

            let mut closed_emit = Vec::with_capacity(grouped.len());
            let mut remaining_pending = Vec::with_capacity(grouped.len());

            for (wk, batches) in grouped {
                if wk.end <= watermark {
                    let schema = batches[0].schema();
                    if let Ok(merged) = arrow::compute::concat_batches(&schema, batches.iter()) {
                        info!(
                            stage = "window_flush",
                            window_start = wk.start,
                            window_end = wk.end,
                            rows = merged.num_rows(),
                            "Tumbling window closed — emitting"
                        );
                        closed_emit.push(StageBatch::new(merged, wk.start));
                    }
                } else {
                    for b in batches {
                        remaining_pending.push((wk, b));
                    }
                }
            }

            state.pending = remaining_pending;

            if !closed_emit.is_empty() {
                state.last_eager_eval_at = Some(Instant::now());
                return Ok(closed_emit);
            }
        }

        // ── Sliding window ring buffer path ───────────────────────────────────
        if !self.eager_eval {
            // Non-eager: only advance via watermark (rare for incident pipelines)
            debug!(stage = "window_flush", "eager_eval=false and no tumbling windows closed");
            return Ok(vec![]);
        }

        if state.ring_buffer.is_empty() {
            return Ok(vec![]);
        }

        // Throttle to once per slide_interval
        let should_eval = match state.last_eager_eval_at {
            None => true, // First eval — always run immediately
            Some(last) => last.elapsed() >= self.slide_interval,
        };

        if !should_eval {
            return Ok(vec![]);
        }

        // Union ALL ring buffer entries into a single combined batch.
        // This is the complete view of every incident in the last window_size_secs.
        let all_batches: Vec<&arrow::record_batch::RecordBatch> =
            state.ring_buffer.iter().map(|(_, b)| b).collect();

        let schema = all_batches[0].schema();
        let combined = arrow::compute::concat_batches(&schema, all_batches.iter().copied())?;
        
        // Deduplicate the combined batch by `correlation_id`, keeping only the row with the max `epoch`.
        // The edge publishes changing incident states; we only want the final state of each
        // distinct regional incident before passing to cross_zone_similarity.
        // NOTE: We dedup by correlation_id (not zone_id) because a single zone can have
        // multiple concurrent distinct incidents (e.g., BGP drop + DNS failure + queue backup).
        let deduplicated = deduplicate_batch_by_correlation_id(&combined)?;
        let combined_rows = deduplicated.num_rows();

        if combined_rows == 0 {
            return Ok(vec![]);
        }

        state.last_eager_eval_at = Some(Instant::now());

        info!(
            stage = "window_flush",
            mode = "eager_eval",
            original_rows = combined.num_rows(),
            dedup_rows = combined_rows,
            ring_buffer_entries = state.ring_buffer.len(),
            window_size_secs = state.window_size_secs,
            watermark,
            max_event_time = state.max_event_time,
            "Eager eval: emitting deduplicated ring buffer union ({} incidents, {}s window)",
            combined_rows,
            state.window_size_secs,
        );

        Ok(vec![StageBatch::new(deduplicated, state.max_event_time)])
    }

    fn name(&self) -> &str { "window_flush" }
}

/// Deduplicate a batch by `correlation_id`, keeping only the row with the maximum `epoch`
/// for each distinct correlation_id. This preserves multiple distinct incidents per zone
/// while avoiding duplicate evaluations of the same regional incident vector across
/// overlapping sliding window entries.
///
/// Falls back to `zone_id` dedup if `correlation_id` column is not present (backward compat).
fn deduplicate_batch_by_correlation_id(batch: &arrow::record_batch::RecordBatch) -> anyhow::Result<arrow::record_batch::RecordBatch> {
    use arrow::array::{Array, StringArray, Int64Array, UInt32Array};
    
    let schema = batch.schema();
    let n = batch.num_rows();
    if n == 0 {
        return Ok(batch.clone());
    }

    // Try correlation_id first, fall back to zone_id for backward compat
    let dedup_col_idx = schema.index_of("correlation_id")
        .or_else(|_| schema.index_of("zone_id"));
    let dedup_col_idx = match dedup_col_idx {
        Ok(i) => i,
        Err(_) => return Ok(batch.clone()),
    };
    
    let epoch_col_idx = match schema.index_of("epoch") {
        Ok(i) => i,
        Err(_) => return Ok(batch.clone()),
    };

    let dedup_arr = batch.column(dedup_col_idx).as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| anyhow::anyhow!("dedup column must be StringArray"))?;
        
    let epoch_arr = batch.column(epoch_col_idx).as_any().downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("epoch must be Int64Array"))?;

    let mut latest_by_key: AHashMap<&str, (usize, i64)> = AHashMap::with_capacity(n);

    for i in 0..n {
        if dedup_arr.is_null(i) { continue; }
        let key = dedup_arr.value(i);
        let ep = if epoch_arr.is_null(i) { 0 } else { epoch_arr.value(i) };
        latest_by_key.entry(key)
            .and_modify(|entry| {
                if ep > entry.1 {
                    entry.0 = i;
                    entry.1 = ep;
                }
            })
            .or_insert((i, ep));
    }

    let mut indices: Vec<u32> = latest_by_key.values().map(|&(idx, _)| idx as u32).collect();
    indices.sort_unstable();

    let indices_arr = UInt32Array::from(indices);

    let mut new_columns = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        let taken = arrow::compute::take(col.as_ref(), &indices_arr, None)?;
        new_columns.push(taken);
    }

    Ok(arrow::record_batch::RecordBatch::try_new(schema, new_columns)?)
}
