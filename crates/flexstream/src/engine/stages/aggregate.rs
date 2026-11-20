use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{debug, error, info, warn};
use std::time::Duration;

use arrow::record_batch::RecordBatch;

use flex_format::encode::ColumnTypeSpec;

use crate::engine::aggregator::AggPlan;
use crate::engine::merge::MergeBatch;
use crate::engine::stage::{Stage, StageBatch, StageContext, StageChainExecutor};
use crate::engine::aggregator::NULL_MARKER;
use crate::engine::window::{KeyWatermarkTracker, SharedWindowStore, WindowAssigner};
use crate::sink::flex_encoder::coerce_utf8_list_columns;

/// Extract per-row epoch SECONDS from a timestamp column, handling Int-typed
/// epochs (auto-detecting ms vs s, matching `process()`'s `max_tz` heuristic)
/// and the common Arrow `Timestamp` types. Returns `None` for null cells or
/// unsupported column types (caller skips the row — it can't be windowed).
fn epoch_seconds_at(col: &arrow::array::ArrayRef, row: usize) -> Option<i64> {
    use arrow::array::{Int32Array, Int64Array, TimestampSecondArray,
        TimestampMillisecondArray, TimestampMicrosecondArray, TimestampNanosecondArray};
    use arrow::datatypes::{DataType, TimeUnit};
    if col.is_null(row) {
        return None;
    }
    let (raw, div): (i64, i64) = match col.data_type() {
        DataType::Int64 => {
            let v = col.as_any().downcast_ref::<Int64Array>()?.value(row);
            (v, if v > 1_000_000_000_000 { 1000 } else { 1 })
        }
        DataType::Int32 => (col.as_any().downcast_ref::<Int32Array>()?.value(row) as i64, 1),
        DataType::Timestamp(TimeUnit::Second, _) =>
            (col.as_any().downcast_ref::<TimestampSecondArray>()?.value(row), 1),
        DataType::Timestamp(TimeUnit::Millisecond, _) =>
            (col.as_any().downcast_ref::<TimestampMillisecondArray>()?.value(row), 1_000),
        DataType::Timestamp(TimeUnit::Microsecond, _) =>
            (col.as_any().downcast_ref::<TimestampMicrosecondArray>()?.value(row), 1_000_000),
        DataType::Timestamp(TimeUnit::Nanosecond, _) =>
            (col.as_any().downcast_ref::<TimestampNanosecondArray>()?.value(row), 1_000_000_000),
        _ => return None,
    };
    Some(raw / div)
}

/// Runtime settings for per-key closing.
#[derive(Clone, Debug)]
pub struct KeyWatermarkRuntime {
    /// Key columns (subset of group_by).
    pub columns: Vec<String>,
    /// Per-row "this key is complete before here" timestamp column.
    pub field: String,
    /// Optional column splitting a key into lanes (slowest lane counts).
    pub lane_field: Option<String>,
    /// How often ready groups are emitted.
    pub emit_interval: Duration,
}

/// Append one cell in the aggregator's GroupKey segment format.
fn push_key_segment(key: &mut String, col: &arrow::array::ArrayRef, row: usize) {
    use arrow::array::{Array, Int32Array, Int64Array, StringArray};
    use std::fmt::Write;
    if col.is_null(row) {
        key.push_str(NULL_MARKER);
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        key.push_str(a.value(row));
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        let _ = write!(key, "{}", a.value(row));
    } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        let _ = write!(key, "{}", a.value(row));
    } else {
        key.push_str(NULL_MARKER);
    }
}

/// Raise per-key watermarks from one accumulated batch. Called AFTER the whole
/// batch is in the window store, so a key never looks ready while some of the
/// batch's rows for it are still being accumulated.
fn update_key_watermarks(batch: &RecordBatch, kw: &KeyWatermarkRuntime, tracker: &KeyWatermarkTracker) {
    use arrow::array::Array;
    let schema = batch.schema();
    let Ok(field_idx) = schema.index_of(&kw.field) else {
        debug!(field = %kw.field, "key_watermark field missing from batch — skipped");
        return;
    };
    let mut key_cols = Vec::with_capacity(kw.columns.len());
    for c in &kw.columns {
        match schema.index_of(c) {
            Ok(i) => key_cols.push(batch.column(i).clone()),
            Err(_) => {
                debug!(column = %c, "key_watermark column missing from batch — skipped");
                return;
            }
        }
    }
    // A batch without the lane column (e.g. another union source) uses the default lane.
    let lane_col = kw.lane_field.as_ref()
        .and_then(|f| schema.index_of(f).ok())
        .map(|i| batch.column(i).clone());
    let field_col = batch.column(field_idx);
    // Per-batch max first, so the shared map sees one update per key lane.
    // Map key = key segments, LANE_SEP, lane ("" = default lane).
    const LANE_SEP: char = '\x01';
    let mut batch_max: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    let mut key = String::with_capacity(64);
    for row in 0..batch.num_rows() {
        let Some(wm) = epoch_seconds_at(field_col, row) else { continue };
        key.clear();
        for (i, col) in key_cols.iter().enumerate() {
            if i > 0 { key.push('\x00'); }
            push_key_segment(&mut key, col, row);
        }
        key.push(LANE_SEP);
        if let Some(col) = lane_col.as_ref() {
            if !col.is_null(row) { push_key_segment(&mut key, col, row); }
        }
        match batch_max.get_mut(key.as_str()) {
            Some(v) => { if wm > *v { *v = wm; } }
            None => { batch_max.insert(key.clone(), wm); }
        }
    }
    for (k, wm) in batch_max {
        let (key, lane) = k.rsplit_once(LANE_SEP).unwrap_or((k.as_str(), ""));
        tracker.update(key, lane, wm);
    }
}

/// Everything the flush ticker needs to run the downstream chain and sinks.
#[derive(Clone)]
struct FlushOutputs {
    executor: Arc<StageChainExecutor>,
    partition_count: Arc<std::sync::atomic::AtomicUsize>,
    pipeline_name: String,
    target_table: Option<String>,
    declared_columns: Arc<Vec<ColumnTypeSpec>>,
}

impl FlushOutputs {
    /// Run one window batch through the downstream chain and publish it to the
    /// merge collector, loopback and BQ. Returns the (table, schema) of every
    /// non-empty output.
    ///
    /// `completion` = this is the window's final emission. Early per-key
    /// emissions are data-only for the GCS merge so they never trip the
    /// window's quorum flush on their own.
    async fn emit(
        &self,
        ctx: &StageContext,
        wk: crate::engine::window::WindowKey,
        batch: RecordBatch,
        completion: bool,
    ) -> Vec<(String, arrow::datatypes::SchemaRef)> {
        let mut published = Vec::new();
        // Propagate target_table to flush output so downstream stages
        // with `target_table` filters see the aggregated batch.
        let sb = match self.target_table.as_ref() {
            Some(t) => StageBatch::named(t.clone(), batch, wk.start),
            None    => StageBatch::new(batch, wk.start),
        };
        let outputs = match self.executor.execute(sb, ctx).await {
            Ok(o) => o,
            Err(e) => {
                error!(error = %e, win_start = wk.start, "Downstream executor failed during flush");
                return published;
            }
        };

        debug!(output_count = outputs.len(), "Downstream executor produced outputs");
        for output in outputs {
            if output.batch.num_rows() == 0 {
                debug!("Output batch has 0 rows — skipping");
                continue;
            }
            let table_name = output.table_name.clone().unwrap_or_else(|| self.pipeline_name.clone());
            let batch = output.batch.clone();
            published.push((table_name.clone(), batch.schema()));

            // Submit to GCS merge collector
            self.submit_merge(ctx, wk, &table_name, batch.clone(), completion);

            // Loopback publish — Kafka only.
            if let Some(entries) = ctx.loopback_map.get(table_name.as_str())
                .or_else(|| ctx.loopback_map.get("__passthrough__"))
            {
                for (producer, filter) in entries {
                    let filtered_batch = if let Some(ref cf) = filter {
                        if let Ok(matching) = cf.matches_batch(&batch) {
                            if matching.len() == 0 { continue; }
                            if matching.len() == batch.num_rows() {
                                batch.clone()
                            } else if let Ok(taken) = arrow::compute::take_record_batch(&batch, &matching) {
                                taken
                            } else { continue; }
                        } else { continue; }
                    } else {
                        batch.clone()
                    };
                    if filtered_batch.num_rows() == 0 { continue; }
                    // Kafka publish (fire-and-forget)
                    let producer = Arc::clone(producer);
                    let table = table_name.clone();
                    let metrics = ctx.metrics.clone();
                    tokio::spawn(async move {
                        match producer.publish_batch(&filtered_batch).await {
                            Ok(published) => {
                                metrics.loopback_published.with_label_values(&[&table]).inc_by(published as u64);
                                info!(table = %table, published, "Loopback published cleanly from aggregate thread");
                            }
                            Err(e) => {
                                warn!(error = %e, table = %table, "Aggregator loopback publish failed");
                                metrics.warnings_total.with_label_values(&["aggregate_loopback_publish"]).inc();
                            }
                        }
                    });
                }
            }

            // BQ window write (on_window_flush L2 strategy).
            // Fires at the same time as loopback — immediately when a window closes
            // in the background ticker, before the shard-merge cycle.
            // Coerce Utf8 JSON-array columns (e.g. fl_reb_expected_speeds) to their
            // declared Arrow List types before the BQ writer sees the schema — BQ
            // rejects a non-repeated proto field for a REPEATED BQ column.
            if let Some(ref collector) = ctx.bq_window_collector {
                let bq_batch = match coerce_utf8_list_columns(&batch, &self.declared_columns) {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(error = %e, "coerce_utf8_list_columns failed for BQ — using raw batch");
                        batch.clone()
                    }
                };
                collector.submit(crate::sink::bq_writer::BqWindowBatch {
                    table_name: table_name.clone(),
                    batch: bq_batch,
                });
            }
        }
        published
    }

    /// Submit to the GCS merge collector. A completion submission sends one
    /// signal per partition (the ticker output IS the per-partition completion
    /// signal that drives the quorum flush). A data-only submission folds rows
    /// into the same window shard without advancing the quorum.
    fn submit_merge(
        &self,
        ctx: &StageContext,
        wk: crate::engine::window::WindowKey,
        table_name: &str,
        batch: RecordBatch,
        completion: bool,
    ) {
        let Some(ref collector) = ctx.merge_collector else { return };
        let n_partitions = if completion { self.partition_count.load(Ordering::Relaxed).max(1) } else { 1 };
        let row_count = batch.num_rows() as u32;
        for p in 0..n_partitions {
            let submit_batch = if p == 0 { batch.clone() } else { RecordBatch::new_empty(batch.schema()) };
            let merge_batch = MergeBatch {
                window_start: wk.start,
                shard_idx: 0,
                partition: p as i32,
                table_name: table_name.to_string(),
                batch: submit_batch,
                row_count: if p == 0 { row_count } else { 0 },
                is_completion_signal: completion,
            };
            let c = collector.clone();
            tokio::spawn(async move {
                if let Err(e) = c.submit(merge_batch).await {
                    warn!(error = %e, "Failed to submit flush batch to merge_collector");
                }
            });
        }
    }
}

/// A fully composable Aggregate Stage that bridges L1 row processing and L2 windowed aggregation.
///
/// It ingests rows, batches them into a global `SharedWindowStore`,
/// and runs a background ticker to flush closed windows into the `downstream_executor`.
pub struct AggregateStage {
    pub assigner: WindowAssigner,
    pub agg_plan: Arc<AggPlan>,
    pub store: Arc<SharedWindowStore>,
    /// Column names for group-by and aggregation — resolved fresh per batch.
    pub group_columns: Vec<String>,
    pub agg_columns: Vec<String>,
    pub timestamp_field: Option<String>,
    /// The downstream chain (join → derive → sink)
    pub downstream_executor: Arc<StageChainExecutor>,
    /// Live Kafka partition count — read by flush ticker to satisfy merge quorum.
    pub partition_count: Arc<std::sync::atomic::AtomicUsize>,
    pub pipeline_name: String,
    /// If set, only batches matching this table name are accumulated.
    /// Non-matching batches bypass the window store and are forwarded through
    /// `downstream_executor` unchanged.
    pub target_table: Option<String>,
    /// Declared output column specs (static + temporal). Used to coerce Utf8 list columns
    /// (e.g. fl_reb_expected_speeds: JSON string → List<Float64>) before BQ window writes.
    pub declared_columns: Arc<Vec<ColumnTypeSpec>>,

    /// Optional per-key closing (see `KeyWatermarkConfig`).
    pub key_watermark: Option<KeyWatermarkRuntime>,

    // Track if background ticker has been spawned globally.
    // We only spawn ONE background ticker per AggregateStage across all partition tasks.
    ticker_spawned: Arc<tokio::sync::OnceCell<()>>,
}

impl AggregateStage {
    pub fn new(
        assigner: WindowAssigner,
        agg_plan: Arc<AggPlan>,
        store: Arc<SharedWindowStore>,
        group_columns: Vec<String>,
        agg_columns: Vec<String>,
        timestamp_field: Option<String>,
        downstream_executor: Arc<StageChainExecutor>,
        partition_count: Arc<std::sync::atomic::AtomicUsize>,
        pipeline_name: String,
        target_table: Option<String>,
        declared_columns: Arc<Vec<ColumnTypeSpec>>,
    ) -> Self {
        Self {
            assigner,
            agg_plan,
            store,
            group_columns,
            agg_columns,
            timestamp_field,
            downstream_executor,
            partition_count,
            pipeline_name,
            target_table,
            declared_columns,
            key_watermark: None,
            ticker_spawned: Arc::new(tokio::sync::OnceCell::new()),
        }
    }

    /// Enable per-key closing. The store must carry a `KeyWatermarkTracker`.
    pub fn with_key_watermark(mut self, kw: KeyWatermarkRuntime) -> Self {
        self.key_watermark = Some(kw);
        self
    }

    /// Spawns the background flush loop safely, exactly once per AggregateStage.
    fn spawn_ticker(&self, ctx: StageContext) {
        let store = self.store.clone();
        let plan = self.agg_plan.clone();
        let out = FlushOutputs {
            executor: self.downstream_executor.clone(),
            partition_count: self.partition_count.clone(),
            pipeline_name: self.pipeline_name.clone(),
            target_table: self.target_table.clone(),
            declared_columns: self.declared_columns.clone(),
        };
        let emit_interval = self.key_watermark.as_ref()
            .filter(|_| store.key_watermarks().is_some())
            .map(|kw| kw.emit_interval);

        tokio::spawn(async move {
            info!(per_key_emit_interval_secs = ?emit_interval.map(|d| d.as_secs()), "AggregateStage background ticker spawned (500ms)");
            let mut interval = tokio::time::interval(Duration::from_millis(500));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut tick_count: u64 = 0;
            let mut last_key_emit = std::time::Instant::now();
            let mut last_key_late_drops: u64 = 0;
            // Tables already emitted early per window — each still needs a
            // completion signal when the window finally closes.
            let mut early_tables: std::collections::HashMap<
                crate::engine::window::WindowKey,
                std::collections::HashMap<String, arrow::datatypes::SchemaRef>,
            > = std::collections::HashMap::new();

            loop {
                interval.tick().await;
                let Some(_flush_guard) = store.flush_permit().await else {
                    info!("AggregateStage ticker stopped for shutdown; open windows go to the checkpoint");
                    break;
                };
                tick_count += 1;

                // Diagnostic logging every 10s
                if tick_count % 20 == 0 {
                    let wm = store.watermark();
                    let open = store.open_count();
                    let oldest_end = store.oldest_window_end();
                    let newest_end = store.newest_window_end();
                    let part_diag = store.partition_watermark_diagnostics();
                    let n_parts = part_diag.len();
                    let active_parts: Vec<_> = part_diag.iter().filter(|p| p.2).collect();
                    let inactive_parts: Vec<_> = part_diag.iter().filter(|p| !p.2).collect();
                    let flushed_wc = store.flushed_windows_count();
                    let flushed_dc = store.flushed_drops();
                    let key_late = store.key_late_drops();
                    let tracked_keys = store.key_watermarks().map(|t| t.len()).unwrap_or(0);
                    info!(
                        watermark = wm,
                        open_windows = open,
                        oldest_window_end = oldest_end,
                        newest_window_end = newest_end,
                        total_partitions = n_parts,
                        active_partitions = active_parts.len(),
                        inactive_partitions = inactive_parts.len(),
                        flushed_windows_tracked = flushed_wc,
                        late_data_drops = flushed_dc,
                        key_watermark_keys = tracked_keys,
                        key_late_drops = key_late,
                        "AggregateStage ticker diagnostic"
                    );
                    if key_late > last_key_late_drops {
                        ctx.metrics.warnings_total
                            .with_label_values(&["key_watermark_late_drop"])
                            .inc_by(key_late - last_key_late_drops);
                        last_key_late_drops = key_late;
                    }
                    // Log individual partition watermarks for debugging
                    for (pid, pwm, active) in &part_diag {
                        debug!(
                            partition = pid,
                            partition_watermark = pwm,
                            is_active = active,
                            "Partition watermark detail"
                        );
                    }
                }

                // 1. Per-key early emission: every group whose key is complete
                //    past its window end, all windows, once per emit_interval.
                if let Some(every) = emit_interval {
                    if last_key_emit.elapsed() >= every {
                        last_key_emit = std::time::Instant::now();
                        let ready = store.take_ready_groups();
                        let n_groups: usize = ready.iter().map(|(_, g)| g.len()).sum();
                        if n_groups > 0 {
                            info!(windows = ready.len(), groups = n_groups, "Ticker emitting per-key ready groups");
                        }
                        for (wk, groups) in ready {
                            let batch = match plan.groups_to_batch(groups, wk.start, wk.end) {
                                Ok(b) if b.num_rows() > 0 => b,
                                Ok(_) => continue,
                                Err(e) => {
                                    error!(error = %e, win_start = wk.start, "Failed to materialize per-key groups");
                                    continue;
                                }
                            };
                            let published = out.emit(&ctx, wk, batch, false).await;
                            let seen = early_tables.entry(wk).or_default();
                            for (t, schema) in published {
                                seen.entry(t).or_insert(schema);
                            }
                        }
                        if let Some(t) = store.key_watermarks() { t.evict_idle(); }
                    }
                }

                // 2. Flush closed & excess windows
                let mut closed = store.flush_closed();
                closed.extend(store.flush_excess());

                if closed.is_empty() {
                    continue;
                }

                info!(closed_windows = closed.len(), "Ticker flushing closed windows");

                // 3. Materialize what is left and publish it as the final emission
                for (wk, agg_state) in closed {
                    let early = early_tables.remove(&wk).unwrap_or_default();
                    let mut published: Vec<(String, arrow::datatypes::SchemaRef)> = Vec::new();
                    match plan.flush_shared_to_batch(&agg_state, wk.start, wk.end) {
                        Ok(b) if b.num_rows() > 0 => {
                            info!(
                                rows = b.num_rows(),
                                emitted_early = agg_state.emitted_count(),
                                win_start = wk.start,
                                win_end = wk.end,
                                "Flushing window to downstream executor"
                            );
                            published = out.emit(&ctx, wk, b, true).await;
                        }
                        Ok(_empty_b) => {
                            if early.is_empty() {
                                warn!(win_start = wk.start, win_end = wk.end, groups = agg_state.group_count(), "Materialized window has 0 rows — skipping");
                            }
                        }
                        Err(e) => {
                            error!(error = %e, win_start = wk.start, "Failed to materialize window");
                        }
                    }
                    // Tables that only had early (data-only) rows still need
                    // their completion signals, or their GCS shard waits for
                    // the merge timeout.
                    for (table, schema) in early {
                        if published.iter().any(|(t, _)| *t == table) { continue; }
                        out.submit_merge(&ctx, wk, &table, RecordBatch::new_empty(schema), true);
                    }
                }
            }
        });
    }
}

#[async_trait]
impl Stage for AggregateStage {
    async fn init(&self, ctx: &StageContext) -> Result<()> {
        // Initialize downstream (recursive)
        self.downstream_executor.init(ctx).await?;

        // Spawn background flush ticker ONLY ONCE globally across all partitions.
        // ctx is cheap to clone — all fields are Arc.
        let ticker_ctx = ctx.clone();
        self.ticker_spawned.get_or_init(|| async {
            self.spawn_ticker(ticker_ctx);
        }).await;

        Ok(())
    }

    async fn process(&self, input: StageBatch, ctx: &StageContext) -> Result<Vec<StageBatch>> {
        if input.num_rows() == 0 {
            return Ok(vec![]);
        }

        // Bypass: if target_table is configured and this batch is for a different
        // table, forward it through the downstream chain without accumulating.
        // Used when pre-aggregated data from a merge source needs to flow through
        // post-aggregation stages without re-entering the window store.
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                // Bypass returns post-aggregation batches SYNCHRONOUSLY (e.g. the mach3
                // pre-aggregated fold-in, split into fixed/mobile by route_by_field).
                // For windowed pipelines the per-batch BqSink is skipped in the sink
                // factory (all through-window rows flow via the flush ticker below), so
                // without this submit these synchronous batches would reach the Kafka
                // loopback but NEVER BigQuery. Route them to the same bq_window_collector
                // the ticker uses — mirrors the on_window_flush submit above and the
                // develop_rshaw main-loop submit. Disjoint from the ticker's aggregated
                // output (accumulated rows return []), so there is no double-write.
                let out = self.downstream_executor.execute(input, ctx).await?;
                if let Some(ref collector) = ctx.bq_window_collector {
                    for sb in &out {
                        if sb.num_rows() == 0 { continue; }
                        let table_name = sb.table_name.clone().unwrap_or_default();
                        let bq_batch = match coerce_utf8_list_columns(&sb.batch, &self.declared_columns) {
                            Ok(b) => b,
                            Err(e) => {
                                warn!(error = %e, "coerce_utf8_list_columns failed for BQ bypass — using raw batch");
                                sb.batch.clone()
                            }
                        };
                        collector.submit(crate::sink::bq_writer::BqWindowBatch {
                            table_name,
                            batch: bq_batch,
                        });
                    }
                }

                // GCS leg: fold these bypass rows into the SAME merged shard the
                // ticker writes, WITHOUT advancing the completion quorum. Group
                // rows by their tumbling window (from `timestamp_field`) and submit
                // DATA-ONLY MergeBatches keyed by (window_start, table_name). They
                // accumulate in the same accumulator as the ticker's through-window
                // rows and flush together into one fixed/mobile `.shd3` file — so
                // mach3 lands inside the existing shard, not a separate prefix/late
                // file. `is_completion_signal: false` means these never trip a
                // premature flush on their own; the ticker's per-partition signals
                // still drive the quorum.
                if let Some(ref collector) = ctx.merge_collector {
                    for sb in &out {
                        if sb.num_rows() == 0 { continue; }
                        let table_name = sb.table_name.clone().unwrap_or_default();
                        let schema = sb.batch.schema();
                        let ts_idx = self.timestamp_field.as_ref()
                            .and_then(|f| schema.index_of(f).ok());

                        // Bucket row indices by tumbling window_start (epoch seconds).
                        let mut by_window: std::collections::HashMap<i64, Vec<u32>> =
                            std::collections::HashMap::new();
                        match ts_idx {
                            Some(idx) => {
                                let col = sb.batch.column(idx);
                                for row in 0..sb.batch.num_rows() {
                                    let event_s = match epoch_seconds_at(col, row) {
                                        Some(s) => s,
                                        None => continue, // null/unsupported ts → can't window
                                    };
                                    let wk = self.assigner.assign_tumbling(event_s);
                                    by_window.entry(wk.start).or_default().push(row as u32);
                                }
                            }
                            None => {
                                // No resolvable timestamp column — fall back to batch epoch.
                                let event_s = if sb.epoch > 1_000_000_000_000 { sb.epoch / 1000 } else { sb.epoch };
                                let wk = self.assigner.assign_tumbling(event_s);
                                by_window.entry(wk.start).or_default()
                                    .extend(0..sb.batch.num_rows() as u32);
                            }
                        }

                        for (window_start, rows) in by_window {
                            if rows.is_empty() { continue; }
                            let idx_arr = arrow::array::UInt32Array::from(rows);
                            let win_batch = match arrow::compute::take_record_batch(&sb.batch, &idx_arr) {
                                Ok(b) => b,
                                Err(e) => {
                                    warn!(error = %e, "take_record_batch failed for bypass merge submit — skipping window");
                                    continue;
                                }
                            };
                            let row_count = win_batch.num_rows() as u32;
                            if row_count == 0 { continue; }
                            let merge_batch = MergeBatch {
                                window_start,
                                shard_idx: 0,
                                partition: ctx.partition,
                                table_name: table_name.clone(),
                                batch: win_batch,
                                row_count,
                                // DATA-ONLY: fold into the ticker's merged shard
                                // without advancing the completion quorum.
                                is_completion_signal: false,
                            };
                            if let Err(e) = collector.submit(merge_batch).await {
                                warn!(error = %e, table = %table_name, window_start, "Failed to submit bypass batch to merge_collector");
                            }
                        }
                    }
                }
                return Ok(out);
            }
        }

        // Resolve column indices fresh from the LIVE batch schema on every call.
        //
        // CRITICAL: do NOT cache these indices at init() time. The batch schema at
        // process() time differs from the raw Avro schema used at init() because
        // upstream stages like column_transform append derived columns (e.g.
        // service_broad, service_middle, service_specific), shifting every index
        // that follows. Caching stale init-time indices causes all group-by keys
        // to resolve to wrong columns (or usize::MAX sentinels), collapsing every
        // row into a single phantom group and producing zero output rows.
        let live_schema = input.batch.schema();

        let groups: Vec<usize> = self.group_columns.iter()
            .map(|c| live_schema.index_of(c).unwrap_or(usize::MAX))
            .collect();

        let aggs: Vec<usize> = self.agg_columns.iter()
            .map(|c| live_schema.index_of(c).unwrap_or(usize::MAX))
            .collect();

        let ts: Option<usize> = self.timestamp_field.as_ref()
            .and_then(|ts_col| live_schema.index_of(ts_col).ok());

        // Accumulate into the shared cross-partition window store.
        let max_tz = self.agg_plan.accumulate_batch_shared(
            &input.batch,
            &groups,
            &aggs,
            ts,
            &self.assigner,
            &self.store,
            ctx.partition as usize,
        );

        if let (Some(kw), Some(tracker)) = (self.key_watermark.as_ref(), self.store.key_watermarks()) {
            update_key_watermarks(&input.batch, kw, tracker);
        }

        let now_s = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let event_s = if max_tz > 1_000_000_000_000 {
            max_tz / 1000
        } else {
            max_tz
        };
        let skew_s = (now_s - event_s).max(0);
        ctx.metrics
            .event_time_skew_seconds
            .with_label_values(&[&ctx.partition.to_string()])
            .set(skew_s);

        Ok(vec![])
    }

    fn name(&self) -> &str {
        "aggregate"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::pipeline::AggregationSpec;
    use arrow::array::{Array, Float64Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    // Rows: (mac, bsid, octets, bucket_ts, record_ts). Tumbling 60s windows.
    fn batch(rows: &[(&str, i64, i64, i64, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("mac", DataType::Utf8, true),
            Field::new("bsid", DataType::Int64, true),
            Field::new("octets", DataType::Int64, true),
            Field::new("bucket_ts", DataType::Int64, false),
            Field::new("record_ts", DataType::Int64, true),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())),
        ]).unwrap()
    }

    struct Harness {
        plan: AggPlan,
        assigner: WindowAssigner,
        store: SharedWindowStore,
        kw: KeyWatermarkRuntime,
    }

    impl Harness {
        fn new(ready_delay_secs: u64) -> Self {
            let specs = vec![AggregationSpec {
                column: "octets".into(), function: "sum".into(), expr: None, output: None, weight_column: None,
            }];
            let plan = AggPlan::from_config(&["mac".to_string(), "bsid".to_string()], &specs);
            let store = SharedWindowStore::new(0, 10, 1, 300)
                .with_key_watermarks(KeyWatermarkTracker::new(vec![0, 1], ready_delay_secs, 3600));
            let kw = KeyWatermarkRuntime {
                columns: vec!["mac".into(), "bsid".into()],
                field: "record_ts".into(),
                lane_field: Some("stream".into()),
                emit_interval: Duration::from_secs(60),
            };
            Self { plan, assigner: WindowAssigner::tumbling(60), store, kw }
        }

        // Same order as AggregateStage::process: accumulate, then raise key watermarks.
        fn ingest(&self, b: &RecordBatch) {
            self.plan.accumulate_batch_shared(b, &[0, 1], &[2], Some(3), &self.assigner, &self.store, 0);
            update_key_watermarks(b, &self.kw, self.store.key_watermarks().unwrap());
        }

        fn ready(&self) -> Vec<(i64, String, i64, f64)> {
            let mut out = Vec::new();
            for (wk, groups) in self.store.take_ready_groups() {
                let b = self.plan.groups_to_batch(groups, wk.start, wk.end).unwrap();
                out.extend(rows_of(&b).into_iter().map(|(m, s, v)| (wk.start, m, s, v)));
            }
            out.sort_by(|a, b| a.partial_cmp(b).unwrap());
            out
        }
    }

    fn rows_of(b: &RecordBatch) -> Vec<(String, i64, f64)> {
        let mac = b.column_by_name("mac").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        let bsid = b.column_by_name("bsid").unwrap();
        let oct = b.column_by_name("octets").unwrap();
        (0..b.num_rows()).map(|i| {
            let s = bsid.as_any().downcast_ref::<Int64Array>().map(|a| a.value(i))
                .unwrap_or_else(|| bsid.as_any().downcast_ref::<StringArray>().unwrap().value(i).parse().unwrap());
            let v = oct.as_any().downcast_ref::<Int64Array>().map(|a| a.value(i) as f64)
                .unwrap_or_else(|| oct.as_any().downcast_ref::<Float64Array>().unwrap().value(i));
            (mac.value(i).to_string(), s, v)
        }).collect()
    }

    #[test]
    fn ready_key_emits_only_its_complete_windows() {
        let h = Harness::new(0);
        // m1 reported at 1080: buckets 960 and 1020 are complete for it.
        // m2 reported at 1019: window 960..1020 not yet complete.
        h.ingest(&batch(&[
            ("m1", 7, 10, 960, 1080),
            ("m1", 7, 20, 1020, 1080),
            ("m2", 7, 5, 960, 1019),
        ]));
        assert_eq!(h.ready(), vec![
            (960, "m1".to_string(), 7, 10.0),
            (1020, "m1".to_string(), 7, 20.0),
        ]);
        // Nothing new is ready on the next call.
        assert!(h.ready().is_empty());
    }

    #[test]
    fn late_row_after_emission_is_dropped_and_counted() {
        let h = Harness::new(0);
        h.ingest(&batch(&[("m1", 7, 10, 960, 1020)]));
        assert_eq!(h.ready().len(), 1);
        // A straggler for the already-sent group: dropped, not re-opened.
        h.ingest(&batch(&[("m1", 7, 99, 970, 1020)]));
        assert_eq!(h.store.key_late_drops(), 1);
        assert!(h.ready().is_empty());
        // The count survives the window closing.
        h.store.advance_watermark_for_partition(0, 9999);
        let closed = h.store.flush_closed();
        assert_eq!(closed.len(), 1);
        let rest = h.plan.flush_shared_to_batch(&closed[0].1, closed[0].0.start, closed[0].0.end).unwrap();
        assert_eq!(rest.num_rows(), 0);
        assert_eq!(h.store.key_late_drops(), 1);
    }

    #[test]
    fn global_close_still_sends_the_rest() {
        let h = Harness::new(0);
        h.ingest(&batch(&[
            ("m1", 7, 10, 960, 1020),
            ("m2", 7, 5, 960, 1000),
            ("m3", 8, 3, 960, 960),
        ]));
        assert_eq!(h.ready(), vec![(960, "m1".to_string(), 7, 10.0)]);
        h.store.advance_watermark_for_partition(0, 9999);
        let closed = h.store.flush_closed();
        assert_eq!(closed.len(), 1);
        let rest = h.plan.flush_shared_to_batch(&closed[0].1, closed[0].0.start, closed[0].0.end).unwrap();
        let mut rows = rows_of(&rest);
        rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(rows, vec![("m2".to_string(), 7, 5.0), ("m3".to_string(), 8, 3.0)]);
    }

    #[test]
    fn ready_delay_holds_back_fresh_watermark() {
        let h = Harness::new(3600);
        h.ingest(&batch(&[("m1", 7, 10, 960, 1080)]));
        // Watermark is brand new — not settled yet.
        assert!(h.ready().is_empty());
        h.store.advance_watermark_for_partition(0, 9999);
        assert_eq!(h.store.flush_closed().len(), 1);
    }

    #[test]
    fn key_watermark_is_per_carrier() {
        let h = Harness::new(0);
        // Same terminal, two carriers: only bsid 7 has reported past the window.
        h.ingest(&batch(&[
            ("m1", 7, 10, 960, 1020),
            ("m1", 8, 4, 960, 990),
        ]));
        assert_eq!(h.ready(), vec![(960, "m1".to_string(), 7, 10.0)]);
    }

    // Rows: (mac, bsid, octets, bucket_ts, record_ts, stream).
    fn lane_batch(rows: &[(&str, i64, i64, i64, i64, Option<&str>)]) -> RecordBatch {
        let base = batch(&rows.iter().map(|r| (r.0, r.1, r.2, r.3, r.4)).collect::<Vec<_>>());
        let mut fields: Vec<Field> = base.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(Field::new("stream", DataType::Utf8, true));
        let mut cols = base.columns().to_vec();
        cols.push(Arc::new(StringArray::from(rows.iter().map(|r| r.5).collect::<Vec<_>>())));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
    }

    #[test]
    fn key_waits_for_its_slowest_lane() {
        let h = Harness::new(0);
        // Stream "a" reported past the window end, stream "b" has not yet.
        h.ingest(&lane_batch(&[
            ("m1", 7, 10, 960, 1030, Some("a")),
            ("m1", 7, 4, 960, 1010, Some("b")),
        ]));
        assert!(h.ready().is_empty());
        // Once "b" passes the end too, the whole group goes out.
        h.ingest(&lane_batch(&[("m1", 7, 1, 1000, 1025, Some("b"))]));
        assert_eq!(h.ready(), vec![(960, "m1".to_string(), 7, 15.0)]);
    }

    #[test]
    fn null_lane_is_one_default_lane() {
        let h = Harness::new(0);
        // A source without the lane value behaves like no lanes at all.
        h.ingest(&lane_batch(&[
            ("m1", 7, 10, 960, 1030, None),
            ("m1", 7, 4, 960, 1010, None),
        ]));
        assert_eq!(h.ready(), vec![(960, "m1".to_string(), 7, 14.0)]);
        // A batch with no lane column at all also uses the default lane.
        h.ingest(&batch(&[("m2", 7, 3, 960, 1020)]));
        assert_eq!(h.ready(), vec![(960, "m2".to_string(), 7, 3.0)]);
    }

    #[test]
    fn quiet_lane_stops_holding_key_back() {
        let tracker = KeyWatermarkTracker::new(vec![0], 0, 3600).with_lane_idle(0);
        tracker.update("m1", "a", 1030);
        tracker.update("m1", "b", 1010);
        let now = std::time::Instant::now();
        assert_eq!(tracker.ready_watermark("m1", now), Some(1010));
        // lane_idle = 0: every lane but the freshest is dropped.
        tracker.update("m1", "a", 1090);
        tracker.evict_idle();
        assert_eq!(tracker.ready_watermark("m1", std::time::Instant::now()), Some(1090));
        assert_eq!(tracker.len(), 1);
    }
}
