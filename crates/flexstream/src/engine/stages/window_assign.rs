//! Window assignment stage — accumulates batches into a time-bounded ring buffer.
//!
//! This is the first half of the sliding window split. It:
//! 1. Extracts the event timestamp from each row
//! 2. Appends the batch to a `VecDeque` ring buffer, stored **exactly once**
//! 3. Evicts entries older than `window_size_secs`
//! 4. Returns EMPTY output — the paired `window_flush` stage yields flushed batches.
//!
//! ## Ring Buffer vs Per-Window-Key Storage
//!
//! The legacy design cloned each batch into N overlapping window keys (one per slide
//! interval within the window size). For a 15-min/1-min sliding window that means
//! 15 copies of every batch, and `window_flush` would emit N separate StageBatches
//! — each driving an independent downstream correlation + Gemini call.
//!
//! The ring buffer design stores each batch **once** keyed on its max event epoch.
//! `window_flush` unions all ring buffer entries within the window horizon into a
//! single combined batch, fired once per 60s wall-clock slide interval.
//!
//! Tumbling windows still use the legacy `WindowKey`-based path (no change).

use anyhow::Result;
use arrow::array::{Array, Int64Array, TimestampMillisecondArray, TimestampSecondArray};
use arrow::datatypes::{DataType, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use tracing::debug;

use crate::engine::aggregator::AggPlan;
use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::window::{WindowAssigner, WindowKey};

/// Extract epoch-second values from a timestamp column, handling Int64,
/// TimestampSecond, and TimestampMillisecond Arrow types.
fn extract_epoch_seconds(col: &Arc<dyn Array>, field_name: &str) -> Result<Vec<i64>> {
    match col.data_type() {
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>()
                .ok_or_else(|| anyhow::anyhow!("Timestamp field '{}' downcast to Int64 failed", field_name))?;
            Ok((0..arr.len()).map(|i| arr.value(i)).collect())
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let arr = col.as_any().downcast_ref::<TimestampSecondArray>()
                .ok_or_else(|| anyhow::anyhow!("Timestamp field '{}' downcast to TimestampSecond failed", field_name))?;
            Ok((0..arr.len()).map(|i| arr.value(i)).collect())
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let arr = col.as_any().downcast_ref::<TimestampMillisecondArray>()
                .ok_or_else(|| anyhow::anyhow!("Timestamp field '{}' downcast to TimestampMillisecond failed", field_name))?;
            // Convert ms → seconds
            Ok((0..arr.len()).map(|i| arr.value(i) / 1000).collect())
        }
        other => anyhow::bail!(
            "Timestamp field '{}' has unsupported Arrow type {:?}. Expected Int64, TimestampSecond, or TimestampMillisecond.",
            field_name, other
        ),
    }
}

/// Shared state between window_assign and window_flush stages.
pub struct WindowAccumulatorState {
    // ── Ring buffer (sliding window path) ──────────────────────────────────────
    /// Time-ordered ring buffer: (max_event_epoch, batch).
    /// Each incoming batch is stored EXACTLY ONCE — no per-window-key duplication.
    /// Evicted when the entry's epoch < (max_event_time - window_size_secs).
    pub ring_buffer: VecDeque<(i64, RecordBatch)>,
    /// Maximum time window covered by the ring buffer (seconds). Entries older
    /// than `max_event_time - window_size_secs` are evicted.
    pub window_size_secs: i64,

    // ── Legacy tumbling path (unchanged) ───────────────────────────────────────
    /// Pending batches keyed by window (tumbling path only).
    pub pending: Vec<(WindowKey, RecordBatch)>,

    // ── Shared watermark state ─────────────────────────────────────────────────
    /// Maximum event time seen (for watermark tracking).
    pub max_event_time: i64,
    /// Watermark tolerance in seconds.
    pub tolerance: i64,
    /// Wall-clock time of the last real (non-heartbeat) data event.
    pub last_real_event_at: Option<Instant>,
    /// Wall-clock time of the last eager evaluation snapshot emission.
    /// Used to throttle eager eval to once per slide interval.
    pub last_eager_eval_at: Option<Instant>,
}

impl WindowAccumulatorState {
    /// Create a new empty accumulator state.
    pub fn new(tolerance_secs: i64, window_size_secs: i64) -> Self {
        Self {
            ring_buffer: VecDeque::new(),
            window_size_secs,
            pending: Vec::new(),
            max_event_time: 0,
            tolerance: tolerance_secs,
            last_real_event_at: None,
            last_eager_eval_at: None,
        }
    }

    /// Current watermark.
    pub fn watermark(&self) -> i64 {
        self.max_event_time - self.tolerance
    }

    /// Evict ring buffer entries older than the window horizon.
    /// Called after updating `max_event_time` on each real event.
    pub fn evict_stale_ring_entries(&mut self) {
        if self.window_size_secs <= 0 { return; }
        let cutoff = self.max_event_time - self.window_size_secs;
        while self.ring_buffer.front().map(|(ts, _)| *ts < cutoff).unwrap_or(false) {
            self.ring_buffer.pop_front();
        }
    }
}

/// Window assignment (accumulation) stage.
///
/// For **sliding windows**: appends each batch to a ring buffer (stored once),
/// evicts entries older than `window_size_secs`, and yields an empty output.
/// The paired `WindowFlushStage` unions the ring buffer on each 60s slide tick.
///
/// For **tumbling windows**: assigns each batch to a single `WindowKey` in the
/// legacy `pending` vec, identical to prior behavior.
pub struct WindowAssignStage {
    /// Window assigner (tumbling or hop).
    pub assigner: WindowAssigner,
    /// Aggregation plan (for Phase 4 GROUP BY materialization).
    pub agg_plan: Arc<AggPlan>,
    /// Shared accumulator state (also read by WindowFlushStage).
    pub state: Arc<Mutex<WindowAccumulatorState>>,
    /// Timestamp column name in the input batch.
    pub timestamp_field: String,
    /// GROUP BY column names.
    pub group_by: Vec<String>,
    /// How long to wait (wall-clock) after the last real event before
    /// starting to advance the watermark on heartbeat ticks.
    pub idle_timeout_secs: u64,
    /// Window duration in seconds (for ring buffer eviction).
    pub window_size_secs: i64,
}

#[async_trait]
impl Stage for WindowAssignStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();

        if num_rows == 0 {
            // Heartbeat tick from idle consumer.
            //
            // For sliding/hop windows with sparse events (e.g., incidents every 10 min
            // in a 15 min window), we must NOT advance the watermark immediately.
            // Doing so would flush overlapping windows before correlated events from
            // other zones have a chance to arrive.
            //
            // Instead, we use an idle timeout: only start advancing the watermark
            // after `idle_timeout_secs` of wall-clock silence since the last real event.
            let now_wall = Instant::now();
            let now_secs = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            {
                let mut state = self.state.lock().await;
                if let Some(last_event) = state.last_real_event_at {
                    let idle_elapsed = now_wall.duration_since(last_event).as_secs();
                    if idle_elapsed >= self.idle_timeout_secs && state.max_event_time > 0 {
                        // Idle timeout expired — advance watermark toward wall-clock.
                        let proposed = (state.max_event_time + 1).min(now_secs);
                        if proposed > state.max_event_time {
                            debug!(
                                stage = "window_assign",
                                old_max = state.max_event_time,
                                new_max = proposed,
                                idle_secs = idle_elapsed,
                                idle_timeout = self.idle_timeout_secs,
                                "Idle timeout expired — advancing watermark toward wall-clock"
                            );
                            state.max_event_time = proposed;
                            // Evict any ring buffer entries that are now past the window horizon
                            state.evict_stale_ring_entries();
                        }
                    }
                }
            }
            let empty_batch = RecordBatch::new_empty(batch.schema());
            return Ok(vec![StageBatch::new(empty_batch, input.epoch)]);
        }

        // Extract timestamp column — supports Int64, TimestampSecond, TimestampMillisecond
        let ts_idx = batch.schema().index_of(&self.timestamp_field)
            .map_err(|_| anyhow::anyhow!(
                "Timestamp field '{}' not found in batch",
                self.timestamp_field
            ))?;

        let ts_values = extract_epoch_seconds(batch.column(ts_idx), &self.timestamp_field)?;

        let mut state = self.state.lock().await;

        // Track max event time for watermark
        for &event_ts in &ts_values {
            if event_ts > state.max_event_time {
                state.max_event_time = event_ts;
            }
        }

        // Record wall-clock time of this real data event
        state.last_real_event_at = Some(Instant::now());

        if self.assigner.is_tumbling() {
            // ── Tumbling window path (unchanged) ──
            // Assign batch to the single tumbling window key it belongs to.
            let first_ts = ts_values[0];
            let wk = self.assigner.assign_tumbling(first_ts);
            state.pending.push((wk, batch.clone()));
        } else {
            // ── Sliding window path — ring buffer ──
            // Store the batch ONCE keyed on the max event timestamp.
            // This avoids the N-copies-per-window duplication of the old design.
            let max_ts = ts_values.iter().copied().max().unwrap_or(ts_values[0]);
            state.ring_buffer.push_back((max_ts, batch.clone()));

            // Evict entries older than the window horizon
            state.evict_stale_ring_entries();

            debug!(
                stage = "window_assign",
                rows = num_rows,
                max_event_time = state.max_event_time,
                ring_buffer_len = state.ring_buffer.len(),
                "Ring buffer: batch accumulated"
            );
        }

        // Yield an empty batch to keep the pipeline alive so `window_flush` executes
        let empty_batch = RecordBatch::new_empty(batch.schema());
        Ok(vec![StageBatch::new(empty_batch, input.epoch)])
    }

    fn name(&self) -> &str { "window_assign" }
}
