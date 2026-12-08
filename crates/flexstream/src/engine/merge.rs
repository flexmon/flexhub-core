//! In-process partition merge — fan-in per-partition RecordBatches into a
//! single merged *Flex file per window.
//!
//! Each partition task sends its `RecordBatch` to the `MergeCollector` at
//! window close. The `merge_writer_loop` collects all partition contributions,
//! concatenates them (with a `_partition` metadata column for traceability),
//! encodes the merged batch as *Flex binary, and writes a single file to GCS.
//!
//! This design supports a future upgrade to distributed merge (Option B) where
//! per-partition batches are serialized as Arrow IPC to a Kafka merge topic.

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tracing::{debug, error, info, warn};

use crate::metrics::prometheus::FlexStreamMetrics;
use crate::sink::bq_writer::BqWriterPool;
use crate::sink::flex_encoder::{self, ShardOutput, ShardVersion};
use crate::sink::gcs_writer::GcsWriter;
use flex_format::encode::ColumnTypeSpec;
use flex_format::encode_transposer::{encode_multi_epoch_shard_as, TransposerCache};
use flex_format::schema::FlexSchema;

/// Payload sent from a partition task to the merge collector.
#[derive(Debug)]
pub struct MergeBatch {
    /// Window start timestamp (epoch seconds).
    pub window_start: i64,
    /// Shard index within the partition's lifecycle.
    pub shard_idx: u32,
    /// Source partition ID.
    pub partition: i32,
    /// Output table name (e.g., "rlqs", "flqs").
    pub table_name: String,
    /// The partition's RecordBatch for this window.
    pub batch: RecordBatch,
    /// Row count (for metrics).
    pub row_count: u32,
    /// Whether this submission counts toward the per-window completion quorum.
    ///
    /// `true` for the normal per-partition writes (flush ticker, passthrough
    /// sink) — one per partition, and the merge writer flushes the window once
    /// all partitions have reported. `false` for DATA-ONLY contributions that
    /// must be folded into the same merged shard WITHOUT advancing the quorum
    /// (the AggregateStage `target_table` bypass, e.g. mach3 pre-aggregated
    /// fold-in). Data-only rows accumulate in the same `(window_start,
    /// table_name)` accumulator and are written by the ticker's quorum flush,
    /// so mach3 lands in the SAME fixed/mobile `.shd3` file as every other
    /// source — no separate prefix or late file.
    pub is_completion_signal: bool,
}

/// Handle that partition tasks use to submit batches for merging.
/// Cheaply cloneable (wraps mpsc::Sender).
#[derive(Clone)]
pub struct MergeCollector {
    tx: mpsc::Sender<MergeBatch>,
}

impl MergeCollector {
    pub fn new(tx: mpsc::Sender<MergeBatch>) -> Self {
        Self { tx }
    }

    /// Submit a partition's batch for merge. Non-blocking if channel has capacity.
    pub async fn submit(&self, batch: MergeBatch) -> Result<()> {
        self.tx
            .send(batch)
            .await
            .map_err(|_| anyhow::anyhow!("Merge collector channel closed"))?;
        Ok(())
    }
}

/// Key for accumulating partition batches: (window_start, table_name).
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct WindowKey {
    window_start: i64,
    table_name: String,
}

/// Accumulator for one window+table's partition contributions.
struct WindowAccumulator {
    /// Non-empty batches only — zero-row signal batches are excluded here.
    batches: Vec<(i32, RecordBatch)>, // (partition_id, batch)
    /// Total partition completion signals received (includes zero-row partitions).
    /// This is the correct counter to compare against `expected`, NOT batches.len().
    signals: usize,
    /// First arrival of any kind. The timeout clock for non-`key_watermark`
    /// jobs, and for `key_watermark` jobs while only data-only rows have been
    /// seen (see `is_stale`).
    first_seen: Instant,
    /// First completion signal. The timeout clock for `key_watermark` jobs
    /// only: their data-only rows arrive minutes before the window closes,
    /// so they must not start it. Unused otherwise (see `is_stale`).
    first_signal: Option<Instant>,
    shard_idx: u32,
}

impl WindowAccumulator {
    /// Apply one submission to this accumulator.
    ///
    /// Completion signals advance the quorum counter (`signals`); data-only
    /// submissions (`is_completion_signal == false`, e.g. the AggregateStage
    /// bypass fold-in) contribute rows WITHOUT advancing it. Only non-empty
    /// batches are retained. Kept as a method so the gating rule is unit-tested
    /// independently of the GCS-writer-bound merge loop.
    fn apply(&mut self, is_completion_signal: bool, partition: i32, row_count: u32, batch: RecordBatch) {
        if is_completion_signal {
            self.signals += 1;
            self.first_signal.get_or_insert_with(Instant::now);
        }
        if row_count > 0 {
            self.batches.push((partition, batch));
        }
    }

    /// Timed out?
    ///
    /// `per_key == false` (no `key_watermark` window — every job that existed
    /// before per-key closing): the ORIGINAL rule, `timeout` from the first
    /// arrival of any kind. Keep this branch. Pipelines that use the
    /// AggregateStage bypass (data-only rows that arrive before the window's
    /// completion signals) flush on this exact timing today, and the
    /// `per_key` rule below would flush them up to `timeout` later. Do not
    /// "simplify" this to the `per_key` rule without a ticket that accepts
    /// that change for those pipelines.
    ///
    /// `per_key == true` (a `key_watermark` window): per-key early emission
    /// sends data-only rows up to a whole window before the completion
    /// signals. Timing from the first row would write the main shard early and
    /// split the rest into a `-late` shard (rows after the late shard were then
    /// lost). So `timeout` runs from the first completion signal, and windows
    /// with only data-only rows so far wait up to `data_only_timeout`.
    fn is_stale(&self, now: Instant, timeout: Duration, data_only_timeout: Duration, per_key: bool) -> bool {
        if !per_key {
            return now.duration_since(self.first_seen) > timeout;
        }
        match self.first_signal {
            Some(t) => now.duration_since(t) > timeout,
            None => now.duration_since(self.first_seen) > data_only_timeout,
        }
    }
}

/// Accumulator for late-arriving records for a given epoch.
/// Unlike WindowAccumulator, this does not track partition signals — late records
/// are inherently partial and are flushed by epoch boundary, not partition count.
struct LateAccumulator {
    batches: Vec<(i32, RecordBatch)>, // (partition_id, batch)
    first_seen: Instant,
}

// ─── Multi-epoch shards ─────────────────────────────────────────────────────
//
// GFB, MFB, H3F and DGF output with `shard_period` longer than `epoch_interval`
// (e.g. 60 s shards of 10 s epochs) and `merge_partitions: true` writes one
// file per shard holding every epoch, epoch-major (row `e × N + i` is entity
// `i` in epoch `e`), so a reader can step or interpolate across the shard's
// epochs.
//
// Per-window merging is unchanged: each epoch window still completes on its own
// partition quorum or timeout, with the same late handling. The assembler sits
// after it — a completed epoch goes to the assembler instead of straight to
// storage, and the assembler writes the shard once it is complete.

/// H3F's entity key when `entity_key` is unset: the cell every reader keys on.
const H3F_CELL_ID: &str = "h3_cell_id";

/// Configuration for multi-epoch shard assembly.
#[derive(Clone)]
pub struct MultiEpochShards {
    schema: FlexSchema,
    /// Coercion for an entity key the output config does not declare (H3F
    /// `h3_cell_id` → uint64, the type H3F readers require), applied with the
    /// declared columns before encoding.
    key_coercion: Vec<ColumnTypeSpec>,
    shard_period_secs: i64,
    epoch_interval_secs: i64,
}

impl MultiEpochShards {
    /// `Some` only when `OutputConfig::multi_epoch_shards` holds (GFB, MFB,
    /// H3F or DGF, several epochs per shard, `merge_partitions`); every other
    /// output keeps writing one file per window. The manifest uses the same predicate.
    pub fn from_output_config(output: &crate::config::pipeline::OutputConfig) -> Option<Self> {
        if !output.multi_epoch_shards() {
            return None;
        }
        // DGF's `_dg_cell_id` (uint64) is already among the output static columns.
        let mut static_columns = output.output_static_columns();
        let mut temporal_columns = output.temporal_columns.clone();
        let mut key_coercion = Vec::new();
        let entity_key = match output.format.as_str() {
            "h3f" => Some(output.entity_key.as_deref().unwrap_or(H3F_CELL_ID)),
            "dgf" => Some(crate::config::pipeline::DGF_CELL_ID),
            _ => output.entity_key.as_deref(),
        };
        // GFB stores the key in its own structural column. MFB, H3F and DGF
        // store it as a data column: static, so it is set in every epoch,
        // including those where the entity is silent. MFB's key is declared
        // (`validate`); H3F's `h3_cell_id` is added if the config leaves it out.
        if let Some(key) = entity_key.filter(|_| output.format != "gfb") {
            if let Some(i) = temporal_columns.iter().position(|c| c.name == key) {
                static_columns.insert(0, temporal_columns.remove(i));
            } else if output.format == "h3f" && !static_columns.iter().any(|c| c.name == key) {
                let spec = ColumnTypeSpec { name: key.to_string(), col_type: "uint64".into(), source: None };
                static_columns.insert(0, spec.clone());
                key_coercion.push(spec);
            }
        }
        Some(Self {
            schema: FlexSchema::from_output_config(
                &output.format,
                &static_columns,
                &temporal_columns,
                entity_key,
                output.geometry.as_ref(),
            ),
            key_coercion,
            shard_period_secs: output.shard_period_secs() as i64,
            epoch_interval_secs: output.epoch_interval_secs() as i64,
        })
    }

    fn epochs_per_shard(&self) -> usize {
        (self.shard_period_secs / self.epoch_interval_secs.max(1)).max(1) as usize
    }

    fn shard_start(&self, window_start: i64) -> i64 {
        window_start.div_euclid(self.shard_period_secs) * self.shard_period_secs
    }
}

/// Epochs collected so far for one shard, by epoch index within the shard.
struct PendingShard {
    epochs: std::collections::BTreeMap<usize, RecordBatch>,
    first_seen: Instant,
    /// When the shard's final epoch arrived. Epochs with no rows never reach the
    /// assembler, so a gap is only presumed empty after a grace period from here.
    final_seen: Option<Instant>,
}

enum EpochAdded {
    /// Buffered into the shard with this key.
    Buffered(WindowKey),
    /// The epoch belongs to a shard that has already been written.
    LateForWrittenShard,
}

/// Collects completed epoch windows into shards and encodes them multi-epoch.
struct ShardAssembler {
    cfg: MultiEpochShards,
    /// Last known position per entity, carried across shards so an entity that
    /// is silent at the start of a shard holds its previous position.
    cache: TransposerCache,
    pending: HashMap<WindowKey, PendingShard>,
    written: std::collections::HashSet<WindowKey>,
    /// Newest shard start written per table. Shards older than
    /// `newest - written_horizon_secs` are pruned from `written` and treated as
    /// late: once a key is forgotten we can no longer prove it was not written,
    /// and re-writing it would overwrite a complete shard at the same path.
    newest_written: HashMap<String, i64>,
    /// Shard file format to encode in.
    version: ShardVersion,
}

impl ShardAssembler {
    const WRITTEN_HORIZON_SHARDS: i64 = 64;

    fn new(cfg: MultiEpochShards) -> Self {
        Self {
            cfg,
            cache: TransposerCache::default(),
            pending: HashMap::new(),
            written: std::collections::HashSet::new(),
            newest_written: HashMap::new(),
            version: ShardVersion::default(),
        }
    }

    fn with_version(mut self, version: ShardVersion) -> Self {
        self.version = version;
        self
    }

    fn written_horizon_secs(&self) -> i64 {
        Self::WRITTEN_HORIZON_SHARDS * self.cfg.shard_period_secs
    }

    fn shard_key(&self, table_name: &str, window_start: i64) -> WindowKey {
        WindowKey { window_start: self.cfg.shard_start(window_start), table_name: table_name.to_string() }
    }

    fn is_written_or_too_old(&self, key: &WindowKey) -> bool {
        if self.written.contains(key) {
            return true;
        }
        self.newest_written
            .get(&key.table_name)
            .is_some_and(|newest| key.window_start < newest - self.written_horizon_secs())
    }

    fn mark_written(&mut self, key: &WindowKey) {
        let newest = self.newest_written.entry(key.table_name.clone()).or_insert(key.window_start);
        *newest = (*newest).max(key.window_start);
        let floor = *newest - self.written_horizon_secs();
        self.written.insert(key.clone());
        self.written.retain(|k| k.table_name != key.table_name || k.window_start >= floor);
    }

    fn add_epoch(&mut self, table_name: &str, window_start: i64, batch: RecordBatch) -> EpochAdded {
        let key = self.shard_key(table_name, window_start);
        if self.is_written_or_too_old(&key) {
            return EpochAdded::LateForWrittenShard;
        }
        let last = self.cfg.epochs_per_shard() - 1;
        let offset = window_start - key.window_start;
        if offset % self.cfg.epoch_interval_secs != 0 {
            warn!(table = %table_name, window_start, epoch_interval = self.cfg.epoch_interval_secs,
                  "Window start is not aligned to epoch_interval — epoch index rounded down");
        }
        let idx = ((offset / self.cfg.epoch_interval_secs) as usize).min(last);
        let shard = self.pending.entry(key.clone()).or_insert_with(|| PendingShard {
            epochs: std::collections::BTreeMap::new(),
            first_seen: Instant::now(),
            final_seen: None,
        });
        if idx == last && shard.final_seen.is_none() {
            shard.final_seen = Some(Instant::now());
        }
        if shard.epochs.insert(idx, batch).is_some() {
            warn!(table = %table_name, window_start, idx, "Two windows mapped to the same epoch — keeping the later one");
        }
        EpochAdded::Buffered(key)
    }

    /// Every epoch has arrived. A shard with gaps is not complete here, because
    /// windows are submitted from spawned tasks and can arrive out of order — the
    /// final epoch arriving says nothing about whether an earlier one is still in
    /// flight. Gapped shards are written by `stale` instead.
    fn is_complete(&self, key: &WindowKey) -> bool {
        let n = self.cfg.epochs_per_shard();
        self.pending.get(key).is_some_and(|s| s.epochs.len() >= n)
    }

    /// Shards to write now despite missing epochs: the final epoch arrived more
    /// than `grace` ago (gaps presumed empty) and no earlier epoch is still
    /// merging, or the shard has exceeded the hard `timeout`.
    fn stale(&self, now: Instant, grace: Duration, timeout: Duration, merging: &std::collections::HashSet<WindowKey>) -> Vec<WindowKey> {
        self.pending.iter()
            .filter(|(k, s)| {
                let hard = now.duration_since(s.first_seen) > timeout;
                let graced = s.final_seen.is_some_and(|t| now.duration_since(t) > grace) && !merging.contains(k);
                hard || graced
            })
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn pending_keys(&self) -> Vec<WindowKey> {
        self.pending.keys().cloned().collect()
    }

    /// Remove a shard and encode it: epochs in order, gaps as empty epochs.
    /// Returns (bytes, epochs with data, rows).
    fn take_and_encode(&mut self, key: &WindowKey, declared_columns: &[ColumnTypeSpec]) -> Result<Option<(bytes::Bytes, usize, usize)>> {
        let Some(shard) = self.pending.remove(key) else { return Ok(None) };
        let n = self.cfg.epochs_per_shard();
        let template = shard.epochs.values().next().map(|b| b.schema())
            .context("Shard has no epochs")?;
        let with_data = shard.epochs.len();
        let rows = shard.epochs.values().map(|b| b.num_rows()).sum();

        let coerce_to: Vec<ColumnTypeSpec> = declared_columns.iter().chain(&self.cfg.key_coercion).cloned().collect();
        let mut epochs = Vec::with_capacity(n);
        for i in 0..n {
            // An epoch with no data is written as zero rows here; the transposer
            // gives it every entity of the shard, with null temporal values,
            // static values repeated and GFB positions carried forward.
            let batch = shard.epochs.get(&i).cloned()
                .unwrap_or_else(|| RecordBatch::new_empty(template.clone()));
            // Same pre-encode steps as the single-window path: output-spec
            // renames, then coercion to the declared column types.
            let renamed = flex_encoder::apply_source_renames(&batch, declared_columns)?;
            flex_encoder::require_cell_id(&renamed, &self.cfg.schema.format)?;
            epochs.push(flex_format::coerce::coerce_batch_to_schema(&renamed, &coerce_to)?);
        }
        let bytes = encode_multi_epoch_shard_as(&epochs, &self.cfg.schema, &mut self.cache, self.version)?;

        self.mark_written(key);
        Ok(Some((bytes, with_data, rows)))
    }
}

/// Encode and write one assembled shard, named by the shard start.
async fn write_assembled_shard(
    asm: &mut ShardAssembler,
    key: &WindowKey,
    gcs_writer: &GcsWriter,
    output_format: &ShardOutput,
    pipeline_name: &str,
    metrics: &FlexStreamMetrics,
    declared_columns: &[ColumnTypeSpec],
) -> Result<()> {
    let encode_start = Instant::now();
    let Some((encoded, epochs_with_data, rows)) = asm.take_and_encode(key, declared_columns)? else {
        return Ok(());
    };
    metrics.encode_latency_ms.observe(encode_start.elapsed().as_millis() as f64);
    let size_bytes = encoded.len() as u64;

    let ext = output_format.extension().to_string();
    let prefix = crate::engine::pipeline::shard_file_prefix(pipeline_name, &key.table_name);
    let shard_path = GcsWriter::merged_filename(&prefix, key.window_start, 0, &ext);

    let gcs_start = Instant::now();
    gcs_writer.write(&shard_path, encoded).await?;
    metrics.gcs_write_latency_ms.observe(gcs_start.elapsed().as_millis() as f64);
    metrics.bytes_written.with_label_values(&[&key.table_name]).inc_by(size_bytes);
    metrics.shards_written.with_label_values(&[&key.table_name]).inc();

    info!(
        table = %key.table_name,
        shard = %shard_path,
        epochs = asm.cfg.epochs_per_shard(),
        epochs_with_data,
        rows,
        size = size_bytes,
        encode_ms = encode_start.elapsed().as_millis(),
        "Multi-epoch shard written"
    );
    Ok(())
}

/// Run the merge writer loop — receives partition batches, merges per window,
/// encodes to *Flex, and writes to GCS.
///
/// This task runs as a dedicated tokio task alongside the partition processing tasks.
pub async fn merge_writer_loop(
    mut rx: mpsc::Receiver<MergeBatch>,
    gcs_writer: Arc<GcsWriter>,
    output_format: ShardOutput,
    compress: bool,
    pipeline_name: String,
    partition_count: Arc<std::sync::atomic::AtomicUsize>,
    shard_period_secs: u64,
    metrics: Arc<FlexStreamMetrics>,
    bq_writer_pool: Option<Arc<tokio::sync::Mutex<BqWriterPool>>>,
    declared_columns: Vec<ColumnTypeSpec>,
    late_records_enabled: bool,
    data_only_timeout_secs: u64,
    multi_epoch: Option<MultiEpochShards>,
) {
    let mut pending: HashMap<WindowKey, WindowAccumulator> = HashMap::new();
    let mut assembler: Option<ShardAssembler> = multi_epoch.map(|cfg| ShardAssembler::new(cfg).with_version(output_format.version));
    let mut flushed_history: std::collections::VecDeque<WindowKey> = std::collections::VecDeque::with_capacity(200);
    // Per-epoch late record buffers. Flushed as a single file when the NEXT epoch's
    // normal flush completes (guaranteeing a full epoch of collection before writing).
    let mut late_buffers: HashMap<WindowKey, LateAccumulator> = HashMap::new();
    // Tracks which late epochs have already been written. Prevents the retry death loop:
    // after flush_late_window(W) fires and the write fails, new late batches for W
    // re-populate late_buffers[W] and the stale sweep would retry indefinitely.
    let mut flushed_late_history: std::collections::HashSet<WindowKey> = std::collections::HashSet::new();
    let mut manifest_columns_written: std::collections::HashSet<String> = std::collections::HashSet::new();
    // Merge windows are one epoch wide when multi-epoch shards are on, one shard
    // period otherwise. Per-window timeouts and the late-flush step use this.
    let window_secs = assembler
        .as_ref()
        .map(|a| a.cfg.epoch_interval_secs.max(1) as u64)
        .unwrap_or(shard_period_secs);
    let timeout = Duration::from_secs(window_secs * 2); // Safety timeout: 2× window
    // `data_only_timeout_secs > 0` only when the pipeline has a `key_watermark`
    // window (computed in engine/pipeline.rs; 0 on every other path). It is
    // the switch for ALL per-key merge behaviour below (`is_stale` and the
    // late-drop branch). The gating is deliberate: those changes fix per-key
    // closing but alter timing/logging for existing jobs, so jobs without
    // `key_watermark` must keep the original behaviour bit for bit. Do not
    // remove the gating without a ticket that accepts the change for them.
    let per_key = data_only_timeout_secs > 0;
    // key_watermark windows holding only data-only rows wait for their
    // completion signal up to this long (never less than `timeout`).
    let data_only_timeout = Duration::from_secs(data_only_timeout_secs).max(timeout);

    // Dedicated interval for stale-window sweeps. Fires every 5 s regardless of
    // channel throughput — fixes the bug where a busy channel (e.g. smac_stats)
    // prevents the sweep from ever running for a low-volume table (e.g. carrierd_slot).
    let mut sweep_interval = tokio::time::interval(Duration::from_secs(5));
    sweep_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // Consume the immediate first tick so the first real sweep is 5 s later.
    sweep_interval.tick().await;

    info!(
        pipeline = %pipeline_name,
        timeout_secs = timeout.as_secs(),
        per_key,
        data_only_timeout_secs = data_only_timeout.as_secs(),
        multi_epoch_shards = assembler.as_ref().map(|a| a.cfg.epochs_per_shard()),
        "Merge writer loop started"
    );
    // A shard's last epoch closes ~shard_period after its first; allow the
    // per-window timeout on top of that before writing a partial shard.
    let shard_timeout = Duration::from_secs(shard_period_secs) + timeout;
    if assembler.is_some() && late_records_enabled {
        warn!(pipeline = %pipeline_name, "late_records with multi-epoch shards: late records are written as single-epoch late files");
    }

    loop {
        // Race between an incoming batch and the periodic stale-window sweep.
        // tokio::select! guarantees the sweep fires on wall-clock time even when
        // the channel is saturated by other tables.
        let msg_opt = tokio::select! {
            biased; // prefer data messages over sweeps when both are ready
            msg = rx.recv() => Some(msg),
            _ = sweep_interval.tick() => None,
        };

        // None branch: sweep interval fired — check for stale windows below.
        if msg_opt.is_none() {
            let now = Instant::now();

            // Flush stale normal pending windows.
            let stale_keys: Vec<WindowKey> = pending
                .iter()
                .filter(|(_, acc)| acc.is_stale(now, timeout, data_only_timeout, per_key))
                .map(|(key, _)| key.clone())
                .collect();

            for key in stale_keys {
                let expected = partition_count.load(std::sync::atomic::Ordering::Relaxed);
                let received = pending.get(&key).map(|a| a.signals).unwrap_or(0);
                warn!(
                    table = %key.table_name,
                    window = key.window_start,
                    received,
                    expected,
                    "Merge timeout — flushing partial window"
                );
                if let Err(e) = flush_merged_window(
                    &key,
                    &mut pending,
                    &gcs_writer,
                    &output_format,
                    compress,
                    &pipeline_name,
                    &metrics,
                    &bq_writer_pool,
                    &mut manifest_columns_written,
                    &declared_columns,
                    &mut assembler,
                )
                .await
                {
                    error!(
                        table = %key.table_name,
                        window = key.window_start,
                        error = %e,
                        "Partial merge flush failed"
                    );
                } else {
                    if flushed_history.len() >= 200 {
                        flushed_history.pop_front();
                    }
                    flushed_history.push_back(key.clone());
                }
            }

            // Write gapped shards once their gaps are presumed empty, or on timeout.
            if let Some(asm) = assembler.as_mut() {
                let merging: std::collections::HashSet<WindowKey> = pending
                    .keys()
                    .map(|k| asm.shard_key(&k.table_name, k.window_start))
                    .collect();
                for key in asm.stale(now, timeout, shard_timeout, &merging) {
                    warn!(table = %key.table_name, shard = key.window_start, "Writing shard with missing epochs (written empty)");
                    if let Err(e) = write_assembled_shard(asm, &key, &gcs_writer, &output_format, &pipeline_name, &metrics, &declared_columns).await {
                        error!(table = %key.table_name, shard = key.window_start, error = %e, "Partial shard write failed");
                    }
                }
            }

            // Flush stale late buffers (safety valve — 2× shard period since first record).
            if late_records_enabled {
                let stale_late: Vec<WindowKey> = late_buffers
                    .iter()
                    .filter(|(_, acc)| now.duration_since(acc.first_seen) > timeout)
                    .map(|(key, _)| key.clone())
                    .collect();

                for key in stale_late {
                    if flushed_late_history.contains(&key) {
                        late_buffers.remove(&key);
                        debug!(table = %key.table_name, window = key.window_start, "Skipping stale late flush — epoch already written");
                        continue;
                    }
                    if let Some(acc) = late_buffers.remove(&key) {
                        warn!(
                            table = %key.table_name,
                            window = key.window_start,
                            batches = acc.batches.len(),
                            "Late buffer timeout — flushing partial late epoch"
                        );
                        if let Err(e) = flush_late_window(
                            &key, acc.batches, &gcs_writer, &output_format,
                            &pipeline_name, &metrics, &declared_columns,
                        ).await {
                            error!(table = %key.table_name, window = key.window_start, error = %e, "Late buffer timeout flush failed");
                        } else {
                            flushed_late_history.insert(key);
                        }
                    }
                }
            }

            continue;
        }

        let msg = match msg_opt.unwrap() {
            Some(batch) => Some(batch),
            None => None,
        };

        match msg {
            Some(batch) => {
                let key = WindowKey {
                    window_start: batch.window_start,
                    table_name: batch.table_name.clone(),
                };
                let shard_idx = batch.shard_idx;
                let partition = batch.partition;
                let row_count = batch.row_count;

                // Route: late records go to late_buffers; normal records go to pending.
                if flushed_history.contains(&key) {
                    if per_key && late_records_enabled && row_count > 0 && flushed_late_history.contains(&key) {
                        // key_watermark jobs only (see `per_key`). This epoch's
                        // late shard is already written; a second write would
                        // overwrite it. Drop, but count and log it.
                        //
                        // Non-key_watermark jobs deliberately keep the original
                        // path (the `else if` below): rows go to late_buffers and
                        // are skipped by the stale sweep, or written on shutdown.
                        // Changing that changes their metrics, logs and shutdown
                        // output, so it needs its own ticket. Do not drop the
                        // `per_key` condition here.
                        metrics
                            .records_produced
                            .with_label_values(&["late_dropped", &key.table_name])
                            .inc_by(row_count as u64);
                        warn!(
                            table = %key.table_name,
                            window = key.window_start,
                            partition,
                            rows = row_count,
                            "Late records dropped — late shard for this epoch already written"
                        );
                    } else if late_records_enabled && row_count > 0 {
                        let acc = late_buffers.entry(key.clone()).or_insert_with(|| LateAccumulator {
                            batches: Vec::new(),
                            first_seen: Instant::now(),
                        });
                        acc.batches.push((partition, batch.batch));
                        debug!(
                            table = %key.table_name,
                            window = key.window_start,
                            partition,
                            rows = row_count,
                            "Late record buffered"
                        );
                    } else if row_count > 0 {
                        // Off mode: drop, but never silently. Upstream counts this
                        // in its partition loop, which this tree's refactored
                        // `pipeline.rs` does not have — lateness is only knowable
                        // here, from `flushed_history`, so the metric lives here.
                        metrics
                            .records_produced
                            .with_label_values(&["late_dropped", &key.table_name])
                            .inc_by(row_count as u64);
                        debug!(
                            table = %key.table_name,
                            window = key.window_start,
                            partition,
                            rows = row_count,
                            "Late records dropped (late_records disabled)"
                        );
                    }
                    continue;
                }

                let acc = pending.entry(key.clone()).or_insert_with(|| WindowAccumulator {
                    batches: Vec::new(),
                    signals: 0,
                    first_seen: Instant::now(),
                    first_signal: None,
                    shard_idx,
                });

                // Count this partition's signal regardless of row count — but ONLY
                // for completion-signal submissions. Zero-row signals still advance
                // the completion counter so the merge writer can flush when all
                // partitions have reported, even those that produced no rows for this
                // table/window. Data-only submissions (is_completion_signal=false,
                // e.g. the AggregateStage bypass fold-in) contribute rows WITHOUT
                // advancing the quorum, so they ride into the ticker's quorum flush
                // rather than prematurely flushing the window on their own.
                acc.apply(batch.is_completion_signal, partition, row_count, batch.batch);

                let expected = partition_count.load(std::sync::atomic::Ordering::Relaxed);
                let received = acc.signals; // signals, not batches.len()

                debug!(
                    table = %key.table_name,
                    window = key.window_start,
                    partition,
                    rows = row_count,
                    received,
                    expected,
                    "Merge batch received"
                );

                // Flush when all partitions have reported (data or empty signal).
                if expected > 0 && received >= expected {
                    if let Err(e) = flush_merged_window(
                        &key,
                        &mut pending,
                        &gcs_writer,
                        &output_format,
                        compress,
                        &pipeline_name,
                        &metrics,
                        &bq_writer_pool,
                        &mut manifest_columns_written,
                        &declared_columns,
                        &mut assembler,
                    )
                    .await
                    {
                        error!(
                            table = %key.table_name,
                            window = key.window_start,
                            error = %e,
                            "Merge flush failed"
                        );
                    } else {
                        if flushed_history.len() >= 200 {
                            flushed_history.pop_front();
                        }
                        flushed_history.push_back(key.clone());

                        // Flush any late records accumulated for the PREVIOUS epoch.
                        // By the time epoch W+1 is fully committed, all late records for
                        // epoch W that arrived during W+1 processing are in late_buffers —
                        // writing them now guarantees a single file per epoch with a complete
                        // collection, and no overwrites on subsequent late arrivals.
                        if late_records_enabled {
                            let prev_key = WindowKey {
                                window_start: key.window_start - window_secs as i64,
                                table_name: key.table_name.clone(),
                            };
                            if !flushed_late_history.contains(&prev_key) {
                                if let Some(acc) = late_buffers.remove(&prev_key) {
                                    if !acc.batches.is_empty() {
                                        if let Err(e) = flush_late_window(
                                            &prev_key, acc.batches, &gcs_writer, &output_format,
                                            &pipeline_name, &metrics, &declared_columns,
                                        ).await {
                                            error!(table = %prev_key.table_name, window = prev_key.window_start, error = %e, "Late epoch flush failed");
                                        } else {
                                            flushed_late_history.insert(prev_key);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            None => {
                // Channel closed — flush all remaining normal windows and late buffers, then exit.
                info!("Merge channel closed, flushing remaining windows...");
                let keys: Vec<WindowKey> = pending.keys().cloned().collect();
                for key in keys {
                    if let Err(e) = flush_merged_window(
                        &key,
                        &mut pending,
                        &gcs_writer,
                        &output_format,
                        compress,
                        &pipeline_name,
                        &metrics,
                        &bq_writer_pool,
                        &mut manifest_columns_written,
                        &declared_columns,
                        &mut assembler,
                    )
                    .await
                    {
                        error!(
                            table = %key.table_name,
                            window = key.window_start,
                            error = %e,
                            "Final merge flush failed"
                        );
                    }
                }

                if let Some(asm) = assembler.as_mut() {
                    for key in asm.pending_keys() {
                        if let Err(e) = write_assembled_shard(asm, &key, &gcs_writer, &output_format, &pipeline_name, &metrics, &declared_columns).await {
                            error!(table = %key.table_name, shard = key.window_start, error = %e, "Final shard write failed");
                        }
                    }
                }

                if late_records_enabled {
                    let late_keys: Vec<WindowKey> = late_buffers.keys().cloned().collect();
                    for key in late_keys {
                        if let Some(acc) = late_buffers.remove(&key) {
                            if !acc.batches.is_empty() {
                                if let Err(e) = flush_late_window(
                                    &key, acc.batches, &gcs_writer, &output_format,
                                    &pipeline_name, &metrics, &declared_columns,
                                ).await {
                                    error!(table = %key.table_name, window = key.window_start, error = %e, "Final late epoch flush failed");
                                }
                            }
                        }
                    }
                }

                info!("Merge writer loop exiting");
                return;
            }
        }
    }
}

/// Flush a completed (or timed-out) window — concat all partition batches,
/// add `_partition` metadata column, encode, and write to GCS.
async fn flush_merged_window(
    key: &WindowKey,
    pending: &mut HashMap<WindowKey, WindowAccumulator>,
    gcs_writer: &GcsWriter,
    output_format: &ShardOutput,
    _compress: bool,
    pipeline_name: &str,
    metrics: &FlexStreamMetrics,
    bq_writer_pool: &Option<Arc<tokio::sync::Mutex<BqWriterPool>>>,
    manifest_columns_written: &mut std::collections::HashSet<String>,
    declared_columns: &[ColumnTypeSpec],
    assembler: &mut Option<ShardAssembler>,
) -> Result<()> {
    let acc = pending
        .remove(key)
        .context("Window not found in pending map")?;

    if acc.batches.is_empty() {
        return Ok(());
    }

    // ─── BQ batch: concat original partition batches WITHOUT _partition ───
    // _partition is an internal merge column used only by the GCS Flex encoder.
    // Passing it to BQ causes write rejection (column not in table schema).
    let mut total_rows: u64 = 0;
    let bq_schema = acc.batches[0].1.schema();
    let merged_for_bq = arrow::compute::concat_batches(
        &bq_schema,
        acc.batches.iter().map(|(_, b)| { total_rows += b.num_rows() as u64; b }),
    ).context("Failed to concat batches for BQ")?;

    let merged_rows = merged_for_bq.num_rows() as u32;

    if let Some(asm) = assembler.as_mut() {
        // Multi-epoch shards: this window is one epoch of a longer shard. Hand it
        // to the assembler; the shard is written once it is complete.
        metrics.records_produced.with_label_values(&["merged", &key.table_name]).inc_by(total_rows);
        match asm.add_epoch(&key.table_name, key.window_start, merged_for_bq.clone()) {
            EpochAdded::Buffered(shard_key) => {
                let earlier_epoch_merging = pending.keys().any(|k| {
                    k.table_name == shard_key.table_name && asm.shard_key(&k.table_name, k.window_start) == shard_key
                });
                if asm.is_complete(&shard_key) && !earlier_epoch_merging {
                    write_assembled_shard(asm, &shard_key, gcs_writer, output_format, pipeline_name, metrics, declared_columns).await?;
                }
            }
            EpochAdded::LateForWrittenShard => {
                metrics.records_produced.with_label_values(&["late_dropped", &key.table_name]).inc_by(total_rows);
                warn!(table = %key.table_name, window = key.window_start, rows = merged_rows,
                      "Epoch arrived after its shard was written — dropped");
            }
        }
    } else {
        // ─── GCS batch: add _partition to each batch, then concat ───
        let mut enriched_batches: Vec<RecordBatch> = Vec::with_capacity(acc.batches.len());

        for (partition_id, batch) in &acc.batches {
            let num_rows = batch.num_rows();

            // Create _partition column: Int32 array filled with partition_id
            let partition_array = Int32Array::from(vec![*partition_id; num_rows]);

            // Build new schema with _partition appended
            let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new("_partition", DataType::Int32, false)));
            let new_schema = Arc::new(Schema::new(fields));

            // Build new columns with _partition appended
            let mut columns: Vec<Arc<dyn Array>> = batch.columns().to_vec();
            columns.push(Arc::new(partition_array));

            let enriched = RecordBatch::try_new(new_schema, columns)
                .context("Failed to add _partition column")?;
            enriched_batches.push(enriched);
        }

        // Concat all enriched batches
        let merged_schema = enriched_batches[0].schema();
        let merged = arrow::compute::concat_batches(&merged_schema, &enriched_batches)
            .context("Failed to concat partition batches")?;

        let merged_rows = merged.num_rows() as u32;

        let encode_start = Instant::now();
        let encoded = encode_merged_batch(&merged, declared_columns, output_format)?;
        let size_bytes = encoded.len() as u64;
        metrics.encode_latency_ms.observe(encode_start.elapsed().as_millis() as f64);

        let ext = output_format.extension().to_string();
        let prefix = crate::engine::pipeline::shard_file_prefix(pipeline_name, &key.table_name);
        let shard_path = GcsWriter::merged_filename(&prefix, key.window_start, acc.shard_idx, &ext);

        let gcs_start = Instant::now();
        gcs_writer.write(&shard_path, encoded).await?;
        metrics.gcs_write_latency_ms.observe(gcs_start.elapsed().as_millis() as f64);
        metrics.bytes_written.with_label_values(&[&key.table_name]).inc_by(size_bytes);
        metrics.shards_written.with_label_values(&[&key.table_name]).inc();
        metrics.records_produced.with_label_values(&["merged", &key.table_name]).inc_by(total_rows);

        info!(
            table = %key.table_name,
            shard = %shard_path,
            rows = merged_rows,
            size = size_bytes,
            partitions = acc.batches.len(),
            encode_ms = encode_start.elapsed().as_millis(),
            gcs_ms = gcs_start.elapsed().as_millis(),
            "Merged shard written"
        );
    }

    // ─── Backfill manifest columns from batch schema (one-shot per table) ───
    if !manifest_columns_written.contains(&key.table_name) {
        let manifest_path = format!("{}.manifest.json", key.table_name);
        let orig_schema = acc.batches[0].1.schema();

        // Try to read existing per-table manifest
        let mut manifest_opt: Option<crate::sink::manifest::StreamingManifest> = None;
        if let Ok(existing_bytes) = gcs_writer.read_bytes(&manifest_path).await {
            if let Ok(mut m) = serde_json::from_slice::<crate::sink::manifest::StreamingManifest>(&existing_bytes) {
                // Also repairs a manifest written before the file patterns were
                // retargeted: its table name is right but its patterns are not.
                m.retarget_table(&key.table_name);
                manifest_opt = Some(m);
            }
        }

        // If no per-table manifest, try using the pipeline-level manifest as template
        if manifest_opt.is_none() {
            let pipeline_manifest_path = format!("{}.manifest.json", pipeline_name);
            if let Ok(existing_bytes) = gcs_writer.read_bytes(&pipeline_manifest_path).await {
                if let Ok(mut m) = serde_json::from_slice::<crate::sink::manifest::StreamingManifest>(&existing_bytes) {
                    // Clone from pipeline manifest, then point it at this table: the
                    // name AND the file patterns (`{pipeline}-{table}-w…`).
                    m.retarget_table(&key.table_name);
                    manifest_opt = Some(m);
                }
            }
        }

        if let Some(mut manifest) = manifest_opt {
            manifest.populate_columns_from_schema(orig_schema.as_ref(), &[]);
            if let Ok(json) = manifest.to_json() {
                if let Err(e) = gcs_writer.write(&manifest_path, bytes::Bytes::from(json)).await {
                    warn!(error = %e, table = %key.table_name, "Failed to backfill manifest columns");
                } else {
                    info!(table = %key.table_name, columns = manifest.columns.len(), "Manifest columns backfilled from batch schema");
                }
            }
        } else {
            warn!(table = %key.table_name, "Could not find or create manifest for column backfill");
        }
        manifest_columns_written.insert(key.table_name.clone());
    }

    // ─── BQ Storage Write API: append clean batch (no _partition) ───
    // Only reached for per_batch (L1) pipelines. For on_window_flush (L2)
    // pipelines, bq_pool is None and BQ writes are handled by bq_window_writer_loop.
    if let Some(ref bq_pool) = bq_writer_pool {
        let mut pool = bq_pool.lock().await;
        if let Err(e) = pool.register_table(&key.table_name, merged_for_bq.schema().as_ref()).await {
            warn!(error = ?e, table = %key.table_name, "BQ table registration failed");
        }
        if let Err(e) = pool.append_batch(&key.table_name, &merged_for_bq).await {
            warn!(error = ?e, table = %key.table_name, rows = merged_rows, "BQ append_batch failed — rows dropped");
        }
    }

    Ok(())
}

/// Encode the merged batch into the bytes that get written to storage.
///
/// This is the *whole* of the transformation between `concat_batches` and the
/// object body, and it is a named function purely so the merged path's
/// list-column behaviour is directly testable — see
/// `merged_path_preserves_string_int64_and_boolean_lists`.
///
/// Nothing here may flatten List columns. SHD3 encodes them natively for every
/// output format (GFB, MFB and H3F all go through `encode_shard_v3`). An
/// earlier version of this path converted lists to JSON strings first, on the
/// belief that MFB could not represent them; it can. That conversion silently
/// destroyed every element type except `list_int32` and `list_float64`, because
/// the reverse coercion in `coerce_utf8_list_columns` only covers those two —
/// the rest landed in the shard as Utf8 while the manifest still declared them
/// repeated, and readers returned empty rather than erroring.
fn encode_merged_batch(
    merged: &RecordBatch,
    declared_columns: &[ColumnTypeSpec],
    output: &ShardOutput,
) -> Result<bytes::Bytes> {
    let renamed = flex_encoder::apply_source_renames(merged, declared_columns)?;
    flex_encoder::require_cell_id(&renamed, &output.format)?;
    // GFB: `output.geometry`'s position columns become `longitude`/`latitude`,
    // as the multi-epoch transposer writes them; without that step the file
    // has no geometry and readers place every row at (0, 0).
    output.encode_one_epoch(&renamed, declared_columns)
}

/// Flush all accumulated late records for one epoch as a single `-late/` shard file.
/// Called once per epoch — either triggered by the NEXT epoch's normal flush, or by
/// the stale-window sweep after 2× shard period.
async fn flush_late_window(
    key: &WindowKey,
    batches: Vec<(i32, RecordBatch)>,
    gcs_writer: &GcsWriter,
    output_format: &ShardOutput,
    pipeline_name: &str,
    metrics: &FlexStreamMetrics,
    declared_columns: &[ColumnTypeSpec],
) -> Result<()> {
    if batches.is_empty() {
        return Ok(());
    }

    let mut enriched_batches: Vec<RecordBatch> = Vec::with_capacity(batches.len());
    let mut total_rows: u64 = 0;

    for (partition_id, batch) in &batches {
        total_rows += batch.num_rows() as u64;
        let num_rows = batch.num_rows();

        let partition_array = Int32Array::from(vec![*partition_id; num_rows]);
        let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("_partition", DataType::Int32, false)));
        let new_schema = Arc::new(Schema::new(fields));
        let mut columns: Vec<Arc<dyn Array>> = batch.columns().to_vec();
        columns.push(Arc::new(partition_array));

        enriched_batches.push(
            RecordBatch::try_new(new_schema, columns)
                .context("Failed to add _partition column to late batch")?,
        );
    }

    let merged_schema = enriched_batches[0].schema();
    let merged = arrow::compute::concat_batches(&merged_schema, &enriched_batches)
        .context("Failed to concat late partition batches")?;

    let encode_start = Instant::now();
    // Same encoder as the normal merged path — a late shard is read against the
    // same manifest, so it must get `apply_source_renames` too. Upstream calls
    // `encode_record_batch` directly here only because it has no rename step.
    let encoded = encode_merged_batch(&merged, declared_columns, output_format)?;
    let size_bytes = encoded.len() as u64;
    metrics.encode_latency_ms.observe(encode_start.elapsed().as_millis() as f64);

    let ext = output_format.extension().to_string();
    let prefix = crate::engine::pipeline::shard_file_prefix(pipeline_name, &key.table_name);
    let late_path = GcsWriter::late_filename(&prefix, key.window_start, &ext);

    gcs_writer.ensure_parent_dir(&late_path)
        .context("Failed to create late output directory")?;

    let gcs_start = Instant::now();
    gcs_writer.write(&late_path, encoded).await?;
    metrics.gcs_write_latency_ms.observe(gcs_start.elapsed().as_millis() as f64);
    metrics.bytes_written.with_label_values(&[&key.table_name]).inc_by(size_bytes);
    metrics.shards_written.with_label_values(&[&key.table_name]).inc();
    metrics.records_produced.with_label_values(&["late", &key.table_name]).inc_by(total_rows);

    info!(
        table = %key.table_name,
        shard = %late_path,
        rows = total_rows,
        size = size_bytes,
        partitions = batches.len(),
        encode_ms = encode_start.elapsed().as_millis(),
        gcs_ms = gcs_start.elapsed().as_millis(),
        "Late epoch shard written"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, ArrayRef, Float64Array, Int32Array, Int64Array, ListArray, StringArray, UInt64Array};
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use arrow::record_batch::RecordBatch;

    // ─── ShardAssembler ───

    fn geo_cfg() -> MultiEpochShards {
        let output: crate::config::pipeline::OutputConfig = serde_yaml::from_str(r#"
format: gfb
gcs_bucket: /unused
shard_period: 60s
epoch_interval: 10s
merge_partitions: true
entity_key: id
geometry:
  type: point
  has_altitude: false
  geom_is_temporal: true
  position_columns: { lon: lon, lat: lat }
static_columns: []
temporal_columns: []
"#).unwrap();
        MultiEpochShards::from_output_config(&output).unwrap()
    }

    fn geo_batch(ids: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("lon", DataType::Float64, false),
            Field::new("lat", DataType::Float64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(Float64Array::from(vec![-100.0; ids.len()])),
            Arc::new(Float64Array::from(vec![40.0; ids.len()])),
        ]).unwrap()
    }

    fn output(yaml: &str) -> crate::config::pipeline::OutputConfig {
        serde_yaml::from_str(yaml).unwrap()
    }

    /// GFB, MFB and H3F assemble when several epochs share a file and
    /// partitions are merged; everything else writes one file per window.
    #[test]
    fn multi_epoch_gate_by_format_epochs_and_merge() {
        let base = "gcs_bucket: /x\nentity_key: id\nstatic_columns: [{ name: id, type: string }]\ntemporal_columns: []\n";
        for (yaml, active) in [
            ("format: gfb\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: mfb\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: h3f\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: dgf\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: dgf\nshard_period: 10s\nepoch_interval: 10s\nmerge_partitions: true\n", false),
            ("format: csv\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", false),
            ("format: gfb\nshard_period: 10s\nepoch_interval: 10s\nmerge_partitions: true\n", false),
            ("format: mfb\nshard_period: 10s\nepoch_interval: 10s\nmerge_partitions: true\n", false),
            ("format: gfb\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: false\n", false),
            ("format: mfb\nshard_period: 60s\nepoch_interval: 10s\n", false),
        ] {
            let out = output(&format!("{yaml}{base}"));
            assert_eq!(out.multi_epoch_shards(), active, "{yaml}");
            assert_eq!(MultiEpochShards::from_output_config(&out).is_some(), active, "{yaml}");
        }
    }

    /// H3F keys on `h3_cell_id` by default and stores it (uint64) even when the
    /// config does not declare it; a temporal-declared key is stored static.
    #[test]
    fn non_gfb_entity_key_is_a_static_column() {
        let h3f = MultiEpochShards::from_output_config(&output(
            "format: h3f\ngcs_bucket: /x\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n\
             temporal_columns: [{ name: n, type: int64 }]\n")).unwrap();
        assert_eq!(h3f.schema.entity_key.as_ref().unwrap().name, "h3_cell_id");
        let key = h3f.schema.all_columns().iter().find(|c| c.name == "h3_cell_id").unwrap();
        assert!(!key.temporal && key.col_type == "uint64");
        assert_eq!(h3f.key_coercion.len(), 1);

        let mfb = MultiEpochShards::from_output_config(&output(
            "format: mfb\ngcs_bucket: /x\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\nentity_key: dev\n\
             temporal_columns: [{ name: dev, type: string }, { name: n, type: int64 }]\n")).unwrap();
        let key = mfb.schema.all_columns().iter().find(|c| c.name == "dev").unwrap();
        assert!(!key.temporal, "the key is set in every epoch, so it is static");
        assert!(mfb.key_coercion.is_empty());

        // DGF's `_dg_cell_id` is an output static column (uint64), never undeclared.
        let dgf = MultiEpochShards::from_output_config(&output(
            "format: dgf\ngcs_bucket: /x\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n\
             temporal_columns: [{ name: n, type: int64 }]\n")).unwrap();
        let ek = dgf.schema.entity_key.as_ref().unwrap();
        assert_eq!((ek.name.as_str(), ek.key_type.as_str()), ("_dg_cell_id", "uint64"));
        let key = dgf.schema.all_columns().iter().find(|c| c.name == "_dg_cell_id").unwrap();
        assert!(!key.temporal && key.col_type == "uint64");
        assert!(dgf.key_coercion.is_empty());
    }

    /// Every column of a shard file, decoded (SHD3 or SHD4).
    fn decode_columns(bytes: &[u8]) -> Vec<(String, arrow::array::ArrayRef)> {
        struct Mem(Vec<u8>);
        #[async_trait::async_trait]
        impl flex_format::decode_shard_v3::AsyncShardReader for Mem {
            async fn read_range(&self, _p: &str, off: u64, len: u64) -> anyhow::Result<Vec<u8>> {
                Ok(self.0[off as usize..(off + len) as usize].to_vec())
            }
        }
        let idx = futures::executor::block_on(flex_format::decode_shard_v3::read_shard_index(&Mem(bytes.to_vec()), "")).unwrap();
        let rows = idx.entity_count as usize * idx.epoch_count.max(1) as usize;
        idx.columns
            .iter()
            .map(|c| {
                let payload = bytes[c.offset as usize..c.offset as usize + c.compressed_len as usize].to_vec();
                (c.name.clone(), flex_format::decode_shard_v3::decode_column_payload(c, payload, rows).unwrap())
            })
            .collect()
    }

    #[test]
    fn shd4_assembled_shards_hold_the_same_columns_as_shd3() {
        let start = 29_833_334 * 60;
        let encode = |version| {
            let mut asm = ShardAssembler::new(geo_cfg()).with_version(version);
            let key = match asm.add_epoch("geo", start, geo_batch(&["a", "b"])) { EpochAdded::Buffered(k) => k, _ => panic!() };
            for e in 1..6 {
                asm.add_epoch("geo", start + 10 * e, geo_batch(&["a", "b", "c"]));
            }
            asm.take_and_encode(&key, &[]).unwrap().unwrap().0
        };
        let (v3, v4) = (encode(ShardVersion::Shd3), encode(ShardVersion::Shd4));
        assert_eq!(&v3[0..4], b"SHD3");
        assert_eq!(&v4[0..4], b"SHD4");
        let (a, b) = (decode_columns(&v3), decode_columns(&v4));
        assert_eq!(a.iter().map(|c| &c.0).collect::<Vec<_>>(), b.iter().map(|c| &c.0).collect::<Vec<_>>());
        for ((name, x), (_, y)) in a.iter().zip(&b) {
            assert_eq!(x.data_type(), y.data_type(), "{name}");
            // SHD3 has no null mask for scalars: compare values; SHD4 may add nulls.
            let strip = |arr: &arrow::array::ArrayRef| arr.to_data().into_builder().nulls(None).build().unwrap();
            if x.null_count() == 0 && y.null_count() == 0 {
                assert_eq!(x.to_data(), y.to_data(), "{name}");
            } else {
                assert_eq!(strip(x).len(), strip(y).len(), "{name}");
            }
        }
    }

    fn mfb_output(version: ShardVersion) -> ShardOutput {
        ShardOutput { format: flex_format::encode::FlexFormat::Mfb, version, geometry: None }
    }

    #[test]
    fn merged_batches_encode_in_the_configured_format() {
        let batch = geo_batch(&["a", "b"]);
        assert_eq!(&encode_merged_batch(&batch, &[], &mfb_output(ShardVersion::Shd4)).unwrap()[0..4], b"SHD4");
        assert_eq!(&encode_merged_batch(&batch, &[], &mfb_output(ShardVersion::Shd3)).unwrap()[0..4], b"SHD3");
    }

    /// GFB with one epoch per file (`shard_period == epoch_interval`) writes its
    /// positions: a window flush's nullable Float64 `lat`/`lon` (named by
    /// `position_columns`) become the `longitude`/`latitude` GFB readers look
    /// up. Regression: they were written only as `lat`/`lon`, so every
    /// position read back as (0, 0).
    #[test]
    fn single_epoch_gfb_writes_positions_from_position_columns() {
        let out = output(
            "format: gfb\ngcs_bucket: /x\nmerge_partitions: true\nshard_period: 60s\nepoch_interval: 60s\n\
             entity_key: alert_id\n\
             geometry: { type: point, has_altitude: false, geom_is_temporal: true, position_columns: { lon: lon, lat: lat } }\n\
             static_columns: [{ name: alert_id, type: enum32 }, { name: kind, type: enum32 }]\n\
             temporal_columns: [{ name: score, type: float64 }]\n",
        );
        assert!(MultiEpochShards::from_output_config(&out).is_none(), "one epoch per file: single-window path");
        let shard_output = ShardOutput::from_output_config(&out).unwrap();
        assert!(shard_output.geometry.is_some());

        let lons = [Some(4.35), None, Some(-70.125), Some(179.5)];
        let lats = [Some(51.95), None, Some(41.5), Some(-17.25)];
        let merged = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("alert_id", DataType::Utf8, true),
                Field::new("kind", DataType::Utf8, true),
                Field::new("score", DataType::Float64, true),
                Field::new("lat", DataType::Float64, true),
                Field::new("lon", DataType::Float64, true),
                Field::new("_partition", DataType::Int32, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a1", "a2", "a3", "a4"])),
                Arc::new(StringArray::from(vec!["loiter", "dark", "loiter", "lane"])),
                Arc::new(Float64Array::from(vec![0.9, 0.5, 0.7, 0.8])),
                Arc::new(Float64Array::from(lats.to_vec())),
                Arc::new(Float64Array::from(lons.to_vec())),
                Arc::new(Int32Array::from(vec![0, 0, 1, 1])),
            ],
        ).unwrap();

        let bytes = encode_merged_batch(&merged, &out.declared_columns(), &shard_output).unwrap();
        let cols: HashMap<String, ArrayRef> = decode_columns(&bytes).into_iter().collect();
        let lon = cols.get("longitude").expect("longitude written").as_any().downcast_ref::<arrow::array::Float32Array>().unwrap();
        let lat = cols.get("latitude").expect("latitude written").as_any().downcast_ref::<arrow::array::Float32Array>().unwrap();
        for i in 0..4 {
            match (lons[i], lats[i]) {
                (Some(x), Some(y)) => assert_eq!((lon.value(i), lat.value(i)), (x as f32, y as f32), "row {i}"),
                _ => assert!(lon.is_null(i) && lat.is_null(i), "row {i} has no position"),
            }
        }

        // The GFB reader (FlexDB) sees the same positions.
        let gfb = flex_format::gfb::read_gfb_base(&bytes).unwrap();
        let pos = gfb.static_positions.unwrap();
        assert_eq!((pos[0], pos[1]), (4.35f64 as f32, 51.95f64 as f32));
        assert_eq!((pos[6], pos[7]), (179.5, -17.25));
    }

    #[test]
    fn shard_format_config_is_validated() {
        let output = |extra: &str| -> crate::config::pipeline::OutputConfig {
            serde_yaml::from_str(&format!("format: mfb\ngcs_bucket: /x\nstatic_columns: []\ntemporal_columns: []\n{extra}")).unwrap()
        };
        assert_eq!(output("").shard_version().unwrap(), ShardVersion::Shd4);
        assert_eq!(output("shard_format: shd3\n").shard_version().unwrap(), ShardVersion::Shd3);
        assert_eq!(output("shard_format: shd4\n").shard_version().unwrap(), ShardVersion::Shd4);
        assert_eq!(output("shard_format: V4\n").shard_version().unwrap(), ShardVersion::Shd4);
        assert!(output("shard_format: parquet\n").shard_version().is_err());
    }

    fn no_merging() -> std::collections::HashSet<WindowKey> {
        std::collections::HashSet::new()
    }

    #[test]
    fn gapped_shard_is_written_after_grace_and_fills_gaps() {
        let mut asm = ShardAssembler::new(geo_cfg());
        let start = 29_833_334 * 60;
        // Epochs 0 and 5 only: not complete, but written once the final epoch's grace elapses.
        let key = match asm.add_epoch("geo", start, geo_batch(&["a"])) { EpochAdded::Buffered(k) => k, _ => panic!() };
        assert_eq!(key.window_start, start);
        asm.add_epoch("geo", start + 50, geo_batch(&["a", "b"]));
        assert!(!asm.is_complete(&key), "final epoch alone must not complete a gapped shard");

        let long = Duration::from_secs(3600);
        let now = Instant::now();
        assert!(asm.stale(now, long, long, &no_merging()).is_empty(), "inside grace: keep waiting");
        let later = now + Duration::from_secs(1);
        assert_eq!(asm.stale(later, Duration::ZERO, long, &no_merging()), vec![key.clone()]);
        let merging: std::collections::HashSet<_> = [key.clone()].into();
        assert!(asm.stale(later, Duration::ZERO, long, &merging).is_empty(),
            "an earlier epoch still merging blocks the grace write");

        let (bytes, with_data, rows) = asm.take_and_encode(&key, &[]).unwrap().unwrap();
        assert_eq!((with_data, rows), (2, 3));
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let header: serde_json::Value = serde_json::from_slice(&bytes[8..8 + len]).unwrap();
        assert_eq!(header["epoch_count"], 6, "gap epochs are written empty, so every shard has 6 epochs");
        assert_eq!(header["entity_count"], 2);
        // Empty epochs 1-4 hold both entities at their carried positions.
        let cols: HashMap<String, ArrayRef> = decode_columns(&bytes).into_iter().collect();
        let lon = cols[flex_format::encode_transposer::GFB_LON].as_any().downcast_ref::<arrow::array::Float32Array>().unwrap();
        assert_eq!(lon.len(), 12);
        assert!((0..12).all(|r| lon.value(r) == -100.0), "positions carried into empty epochs, not (0, 0)");
    }

    /// Assemble a 60 s shard of six 10 s epochs where epoch 4 has no data at all
    /// and entity `b` is silent in epoch 2; return the decoded columns.
    fn assemble_six_epochs(yaml: &str, key: &str, key_values: [ArrayRef; 2]) -> (HashMap<String, ArrayRef>, usize) {
        let out = output(yaml);
        out.validate().unwrap();
        let declared = out.declared_columns();
        let mut asm = ShardAssembler::new(MultiEpochShards::from_output_config(&out).unwrap());
        let start = 29_833_334 * 60;
        let schema = Arc::new(Schema::new(vec![
            Field::new(key, key_values[0].data_type().clone(), false),
            Field::new("bytes", DataType::Int64, true),
        ]));
        let mut shard = None;
        for e in [0i64, 1, 2, 3, 5] {
            let (keys, bytes) = if e == 2 {
                (key_values[0].slice(0, 1), Int64Array::from(vec![100 + e]))
            } else {
                (arrow::compute::concat(&[&key_values[0].slice(0, 1), &key_values[1].slice(0, 1)]).unwrap(),
                 Int64Array::from(vec![100 + e, 200 + e]))
            };
            let batch = RecordBatch::try_new(schema.clone(), vec![keys, Arc::new(bytes)]).unwrap();
            if let EpochAdded::Buffered(k) = asm.add_epoch("t", start + 10 * e, batch) { shard = Some(k) }
        }
        let shard = shard.unwrap();
        assert!(!asm.is_complete(&shard), "epoch 4 never arrived");
        let (bytes, with_data, _) = asm.take_and_encode(&shard, &declared).unwrap().unwrap();
        assert_eq!(with_data, 5);
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let header: serde_json::Value = serde_json::from_slice(&bytes[8..8 + len]).unwrap();
        assert_eq!(header["epoch_count"], 6, "the empty epoch is written, so the file has six epochs");
        let n = header["entity_count"].as_u64().unwrap() as usize;
        (decode_columns(&bytes).into_iter().collect(), n)
    }

    /// Every column has 6 × N rows, epoch-major; the silent sample is null; the
    /// empty epoch holds every entity with null values.
    fn assert_six_epoch_layout(cols: &HashMap<String, ArrayRef>, n: usize, key: &str, key_type: &DataType, keys: [&str; 2]) {
        assert_eq!(n, 2);
        let key_col = &cols[key];
        assert_eq!(key_col.data_type(), key_type, "{key} keeps its type");
        assert_eq!(key_col.null_count(), 0, "the key is set in every epoch");
        let key_str = arrow::compute::cast(key_col, &DataType::Utf8).unwrap();
        let key_str = key_str.as_any().downcast_ref::<StringArray>().unwrap();
        let bytes = arrow::compute::cast(&cols["bytes"], &DataType::Int64).unwrap();
        let bytes = bytes.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((key_str.len(), bytes.len()), (6 * n, 6 * n));
        for e in 0..6 {
            for (i, k) in keys.iter().enumerate() {
                let row = e * n + i;
                assert_eq!(key_str.value(row), *k, "row {row} is entity {i} of epoch {e}");
                if e == 4 || (e == 2 && i == 1) {
                    assert!(bytes.is_null(row), "missing sample at epoch {e} entity {k} is null");
                } else {
                    assert_eq!(bytes.value(row), [100, 200][i] + e as i64, "epoch {e} entity {k}");
                }
            }
        }
    }

    #[test]
    fn mfb_six_epoch_shard_decodes_epoch_major_with_nulls() {
        let (cols, n) = assemble_six_epochs(
            "format: mfb\ngcs_bucket: /x\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n\
             entity_key: device\nstatic_columns: [{ name: device, type: string }]\n\
             temporal_columns: [{ name: bytes, type: int64 }]\n",
            "device",
            [Arc::new(StringArray::from(vec!["a"])), Arc::new(StringArray::from(vec!["b"]))],
        );
        let dict16 = DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8));
        assert_six_epoch_layout(&cols, n, "device", &dict16, ["a", "b"]);
    }

    #[test]
    fn h3f_six_epoch_shard_decodes_epoch_major_with_nulls() {
        // `h3_cell_id` is not declared: it is the default key and stored as uint64.
        let (a, b) = (0x8a2a1072b59ffffu64, 0x8a2a1072b5bffffu64);
        let (cols, n) = assemble_six_epochs(
            "format: h3f\ngcs_bucket: /x\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n\
             temporal_columns: [{ name: bytes, type: int64 }]\n",
            "h3_cell_id",
            [Arc::new(UInt64Array::from(vec![a])), Arc::new(UInt64Array::from(vec![b]))],
        );
        let (a, b) = (a.to_string(), b.to_string());
        assert_six_epoch_layout(&cols, n, "h3_cell_id", &DataType::UInt64, [&a, &b]);
    }

    /// H3F keyed by a cell id a stage computed (`thermal_triangulate`), after a
    /// `window_assign` grouped on it: the key arrives as its decimal string and
    /// is stored as UInt64, in 10 s shards of ten 1 s epochs; `h3f.grid` is the
    /// manifest's `grid`, where viewers look for the cells' geometry.
    #[test]
    fn h3f_stage_cell_ids_ten_one_second_epochs() {
        let yaml = "format: h3f\ngcs_bucket: /x\nshard_period: 10s\nepoch_interval: 1s\nmerge_partitions: true\n\
                    h3f: { grid: ../grid/cells.manifest.json }\n\
                    temporal_columns: [{ name: delta_t_c, type: float64 }, { name: class, type: string }]\n";
        let out = output(yaml);
        out.validate().unwrap();
        let declared = out.declared_columns();
        let mut asm = ShardAssembler::new(MultiEpochShards::from_output_config(&out).unwrap());
        let (a, b) = (0x8c2a1072b59ffffu64, 0x8c2a1072b5bffffu64);
        let schema = Arc::new(Schema::new(vec![
            Field::new("h3_cell_id", DataType::Utf8, true),
            Field::new("delta_t_c", DataType::Float64, true),
            Field::new("class", DataType::Utf8, true),
        ]));
        let start = 179_000_000 * 10;
        let mut shard = None;
        for e in 0..10i64 {
            // Cell b only shows up in even epochs.
            let ids: Vec<String> = if e % 2 == 0 { vec![a.to_string(), b.to_string()] } else { vec![a.to_string()] };
            let n = ids.len();
            let batch = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(Float64Array::from((0..n).map(|i| e as f64 + 100.0 * i as f64).collect::<Vec<_>>())),
                Arc::new(StringArray::from(vec!["person"; n])),
            ]).unwrap();
            if let EpochAdded::Buffered(k) = asm.add_epoch("t", start + e, batch) { shard = Some(k) }
        }
        let shard = shard.unwrap();
        assert!(asm.is_complete(&shard), "ten 1 s epochs fill the 10 s shard");
        let (bytes, with_data, _) = asm.take_and_encode(&shard, &declared).unwrap().unwrap();
        assert_eq!(with_data, 10);
        let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        let header: serde_json::Value = serde_json::from_slice(&bytes[8..8 + len]).unwrap();
        assert_eq!((header["epoch_count"].as_u64(), header["entity_count"].as_u64()), (Some(10), Some(2)));
        let cols: HashMap<String, ArrayRef> = decode_columns(&bytes).into_iter().collect();
        let key = cols["h3_cell_id"].as_any().downcast_ref::<UInt64Array>().expect("h3_cell_id stored as UInt64");
        assert_eq!(key.len(), 20);
        assert!((0..10).all(|e| key.value(2 * e) == a && key.value(2 * e + 1) == b), "epoch-major, cell order kept");
        let dt = arrow::compute::cast(&cols["delta_t_c"], &DataType::Float64).unwrap();
        let dt = dt.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(dt.value(2 * 3), 3.0);
        assert!(dt.is_null(2 * 3 + 1), "cell b is silent in odd epochs");
        assert_eq!(dt.value(2 * 4 + 1), 104.0);

        let manifest = crate::sink::manifest::StreamingManifest::from_config(
            "hawk", "hawk", &out,
            &crate::config::pipeline::ManifestConfig {
                live_ttl: "2h".into(), merged_interval: "1h".into(), merged_ttl: "48h".into(), base: None,
            },
            None,
        );
        let json: serde_json::Value = serde_json::from_slice(&manifest.to_json().unwrap()).unwrap();
        assert_eq!(json["grid"], "../grid/cells.manifest.json");
        assert_eq!(json["live"]["shardEpochs"], 10);
    }

    #[test]
    fn dgf_six_epoch_shard_decodes_epoch_major_with_nulls() {
        // The cell id arrives as int64 `dg_cell_id`: renamed to `_dg_cell_id`, stored uint64.
        let (cols, n) = assemble_six_epochs(
            "format: dgf\ngcs_bucket: /x\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n\
             dgf: { cell_id_column: dg_cell_id }\ntemporal_columns: [{ name: bytes, type: int64 }]\n",
            "dg_cell_id",
            [Arc::new(Int64Array::from(vec![4021])), Arc::new(Int64Array::from(vec![17]))],
        );
        assert!(!cols.contains_key("dg_cell_id"), "the input column is renamed");
        assert_six_epoch_layout(&cols, n, "_dg_cell_id", &DataType::UInt64, ["4021", "17"]);
    }

    /// A DGF batch without its cell id is refused, not written with zero ids.
    #[test]
    fn dgf_without_cell_id_is_refused() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("bytes", DataType::Int64, true)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        ).unwrap();
        let dgf = ShardOutput { format: flex_format::encode::FlexFormat::Dgf, version: ShardVersion::Shd4, geometry: None };
        let err = encode_merged_batch(&batch, &[], &dgf).unwrap_err().to_string();
        assert!(err.contains("no '_dg_cell_id' column") && err.contains("cell_id_column"), "{err}");
        assert!(encode_merged_batch(&batch, &[], &mfb_output(ShardVersion::Shd4)).is_ok());
    }

    #[test]
    fn epoch_for_an_already_written_shard_is_late() {
        let mut asm = ShardAssembler::new(geo_cfg());
        let start = 29_833_334 * 60;
        let key = match asm.add_epoch("geo", start + 50, geo_batch(&["a"])) { EpochAdded::Buffered(k) => k, _ => panic!() };
        asm.take_and_encode(&key, &[]).unwrap();
        assert!(matches!(asm.add_epoch("geo", start + 20, geo_batch(&["a"])), EpochAdded::LateForWrittenShard));
        // The next shard is unaffected.
        assert!(matches!(asm.add_epoch("geo", start + 60, geo_batch(&["a"])), EpochAdded::Buffered(_)));
    }

    /// Windows are submitted from spawned tasks, so the final epoch can land
    /// before earlier ones. That must not write the shard early and drop them.
    #[test]
    fn out_of_order_final_epoch_does_not_complete_shard() {
        let mut asm = ShardAssembler::new(geo_cfg());
        let start = 29_833_334 * 60;
        let key = match asm.add_epoch("geo", start + 50, geo_batch(&["a"])) { EpochAdded::Buffered(k) => k, _ => panic!() };
        assert!(!asm.is_complete(&key));
        for e in 0..5 {
            assert!(matches!(asm.add_epoch("geo", start + e * 10, geo_batch(&["a"])), EpochAdded::Buffered(_)),
                "epoch {e} must be buffered, not dropped as late");
        }
        assert!(asm.is_complete(&key));
        let (_, with_data, _) = asm.take_and_encode(&key, &[]).unwrap().unwrap();
        assert_eq!(with_data, 6);
    }

    /// A shard evicted from the written set must still be refused, or a replayed
    /// epoch would rewrite — and overwrite — the complete shard at the same path.
    #[test]
    fn epoch_for_a_shard_older_than_the_written_horizon_is_late() {
        let mut asm = ShardAssembler::new(geo_cfg());
        let start = 29_833_334 * 60;
        let write = |asm: &mut ShardAssembler, ws: i64| {
            let k = match asm.add_epoch("geo", ws, geo_batch(&["a"])) { EpochAdded::Buffered(k) => k, _ => panic!("{ws} late") };
            asm.take_and_encode(&k, &[]).unwrap();
        };
        write(&mut asm, start + 50);
        for i in 1..=ShardAssembler::WRITTEN_HORIZON_SHARDS + 10 {
            write(&mut asm, start + i * 60 + 50);
        }
        assert!(!asm.written.contains(&asm.shard_key("geo", start)), "old key was pruned");
        assert!(asm.written.len() as i64 <= ShardAssembler::WRITTEN_HORIZON_SHARDS + 1, "written set stays bounded");
        assert!(matches!(asm.add_epoch("geo", start + 10, geo_batch(&["a"])), EpochAdded::LateForWrittenShard));
        // Other tables keep their own horizon.
        assert!(matches!(asm.add_epoch("other", start + 10, geo_batch(&["a"])), EpochAdded::Buffered(_)));
    }

    /// Build a realistic per-partition batch (no _partition column) simulating
    /// what the aggregator produces for one Kafka partition.
    fn make_partition_batch(partition_id: i32, value: i64) -> (i32, RecordBatch) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("airline",  DataType::Utf8,  true),
            Field::new("incoming_octets", DataType::Int64, true),
            Field::new("win_start", DataType::Int64, false),
            Field::new("win_end",   DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(StringArray::from(vec!["JetBlue", "Delta"])),
            Arc::new(Int64Array::from(vec![value, value * 2])),
            Arc::new(Int64Array::from(vec![1000i64, 1000])),
            Arc::new(Int64Array::from(vec![1060i64, 1060])),
        ]).unwrap();
        (partition_id, batch)
    }

    /// Simulate the GCS path: stamp each partition batch with `_partition`, then concat.
    fn build_gcs_merged_batch(batches: &[(i32, RecordBatch)]) -> RecordBatch {
        let mut enriched: Vec<RecordBatch> = Vec::new();
        for (partition_id, batch) in batches {
            let n = batch.num_rows();
            let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new("_partition", DataType::Int32, false)));
            let new_schema = Arc::new(Schema::new(fields));
            let mut cols: Vec<Arc<dyn arrow::array::Array>> = batch.columns().to_vec();
            cols.push(Arc::new(Int32Array::from(vec![*partition_id; n])));
            enriched.push(RecordBatch::try_new(new_schema, cols).unwrap());
        }
        let schema = enriched[0].schema();
        arrow::compute::concat_batches(&schema, &enriched).unwrap()
    }

    /// Simulate the new BQ path: concat original batches WITHOUT `_partition`.
    fn build_bq_merged_batch(batches: &[(i32, RecordBatch)]) -> RecordBatch {
        let schema = batches[0].1.schema();
        arrow::compute::concat_batches(&schema, batches.iter().map(|(_, b)| b)).unwrap()
    }

    // ─── Tests describing the DESIRED behaviour (currently failing) ───

    #[test]
    fn test_bq_batch_must_not_contain_partition_column() {
        let batches = vec![
            make_partition_batch(0, 1000),
            make_partition_batch(3, 2000),
        ];

        let bq_batch = build_bq_merged_batch(&batches);

        assert!(
            bq_batch.schema().field_with_name("_partition").is_err(),
            "BQ batch must not contain _partition — it is an internal merge column \
             that does not exist in the BQ table schema and causes write rejection"
        );
        // Data must all be present — both partitions' rows
        assert_eq!(bq_batch.num_rows(), 4);
    }

    #[test]
    fn test_gcs_batch_must_contain_partition_column() {
        let batches = vec![
            make_partition_batch(0, 1000),
            make_partition_batch(3, 2000),
        ];

        let gcs_batch = build_gcs_merged_batch(&batches);

        assert!(
            gcs_batch.schema().field_with_name("_partition").is_ok(),
            "_partition must be present in the GCS-bound merged batch"
        );

        let col = gcs_batch
            .column_by_name("_partition")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(col.values().contains(&0), "partition 0 must appear in _partition column");
        assert!(col.values().contains(&3), "partition 3 must appear in _partition column");
    }

    #[test]
    fn test_bq_and_gcs_batches_have_same_data_rows() {
        // Both paths must contain the same underlying data — only _partition differs.
        let batches = vec![
            make_partition_batch(0, 1000),
            make_partition_batch(3, 2000),
        ];

        let bq_batch  = build_bq_merged_batch(&batches);
        let gcs_batch = build_gcs_merged_batch(&batches);

        assert_eq!(bq_batch.num_rows(), gcs_batch.num_rows());
        assert_eq!(bq_batch.num_columns() + 1, gcs_batch.num_columns(),
            "GCS batch should have exactly one extra column (_partition)");
    }

    fn empty_accumulator() -> WindowAccumulator {
        WindowAccumulator {
            batches: Vec::new(),
            signals: 0,
            first_seen: Instant::now(),
            first_signal: None,
            shard_idx: 0,
        }
    }

    /// Data-only submissions (is_completion_signal=false) must contribute rows
    /// but NOT advance the quorum counter — otherwise the AggregateStage bypass
    /// fold-in (mach3) would prematurely flush the window into its own file
    /// instead of riding into the ticker's merged fixed/mobile shard.
    #[test]
    fn test_data_only_submission_does_not_advance_quorum() {
        let mut acc = empty_accumulator();

        // Three data-only bypass submissions (e.g. mach3 fixed rows across batches).
        for _ in 0..3 {
            let (p, b) = make_partition_batch(0, 500);
            acc.apply(/* is_completion_signal */ false, p, b.num_rows() as u32, b);
        }

        assert_eq!(acc.signals, 0,
            "data-only submissions must not advance the completion quorum");
        assert_eq!(acc.batches.len(), 3,
            "data-only rows must still be retained for the eventual merged flush");
    }

    /// Completion signals advance the quorum; zero-row signals still count but
    /// contribute no batch. With partition_count=2 the window becomes flushable
    /// after two completion signals, and any data-only rows submitted beforehand
    /// are carried into that same flush.
    #[test]
    fn test_completion_signals_drive_quorum_and_carry_data_only_rows() {
        let mut acc = empty_accumulator();

        // Bypass fold-in arrives first (real-time), before the window closes.
        let (p, b) = make_partition_batch(1, 700);
        acc.apply(false, p, b.num_rows() as u32, b); // 2 rows, no signal

        // Ticker completion: partition 0 with data, partition 1 empty signal.
        let (p0, b0) = make_partition_batch(0, 900);
        acc.apply(true, p0, b0.num_rows() as u32, b0); // 2 rows, +1 signal
        let empty = RecordBatch::new_empty(make_partition_batch(1, 0).1.schema());
        acc.apply(true, 1, 0, empty); // 0 rows, +1 signal

        let partition_count = 2usize;
        assert_eq!(acc.signals, 2, "two completion signals received");
        assert!(acc.signals >= partition_count, "quorum satisfied → window flushes");

        let total_rows: usize = acc.batches.iter().map(|(_, b)| b.num_rows()).sum();
        assert_eq!(total_rows, 4,
            "merged flush must include both the ticker rows and the data-only bypass rows");
        assert_eq!(acc.batches.len(), 2,
            "only the two non-empty batches are retained (empty signal adds none)");
    }

    /// Early data-only rows must not start the normal timeout: a window fed
    /// by per-key early emission waits for its completion signal (up to
    /// `data_only_timeout`), then times out `timeout` after that signal.
    #[test]
    fn data_only_rows_do_not_start_the_timeout() {
        let timeout = Duration::from_secs(120);
        let data_only = Duration::from_secs(840);
        let mut acc = empty_accumulator();
        let t0 = acc.first_seen;
        let (p, b) = make_partition_batch(0, 1);
        acc.apply(false, p, b.num_rows() as u32, b);

        assert!(!acc.is_stale(t0 + Duration::from_secs(300), timeout, data_only, true),
            "data-only window must outlive the normal timeout");
        assert!(acc.is_stale(t0 + Duration::from_secs(841), timeout, data_only, true),
            "data-only window still has a safety limit");

        let empty = RecordBatch::new_empty(make_partition_batch(0, 0).1.schema());
        acc.apply(true, 0, 0, empty);
        let sig = acc.first_signal.unwrap();
        assert!(!acc.is_stale(sig + Duration::from_secs(60), timeout, data_only, true));
        assert!(acc.is_stale(sig + Duration::from_secs(121), timeout, data_only, true),
            "after a completion signal the normal timeout applies");
    }

    /// Without key_watermark (`per_key == false`) the timeout must stay the
    /// original rule: `timeout` from the first arrival, even for data-only
    /// rows and regardless of when the completion signal comes. Guards the
    /// deliberate gating in `is_stale`; existing jobs depend on this timing.
    #[test]
    fn without_key_watermark_timeout_is_unchanged() {
        let timeout = Duration::from_secs(120);
        let mut acc = empty_accumulator();
        let t0 = acc.first_seen;
        let (p, b) = make_partition_batch(0, 1);
        acc.apply(false, p, b.num_rows() as u32, b);
        assert!(!acc.is_stale(t0 + Duration::from_secs(119), timeout, timeout, false));
        assert!(acc.is_stale(t0 + Duration::from_secs(121), timeout, timeout, false),
            "data-only rows start the timeout for non-key_watermark jobs");

        let empty = RecordBatch::new_empty(make_partition_batch(0, 0).1.schema());
        acc.apply(true, 0, 0, empty);
        assert!(acc.is_stale(t0 + Duration::from_secs(121), timeout, timeout, false),
            "a later completion signal must not restart the clock");
    }

    // ─── Merged-path list-column regression ──────────────────────────────────
    //
    // `flush_merged_window` used to flatten every List column to a JSON string
    // before encoding. The reverse coercion in `coerce_utf8_list_columns` only
    // covers list_int32/list_float64, so every other element type landed in the
    // shard as a Utf8 blob while the manifest still declared it a list — the
    // reader saw the type disagreement and returned empty instead of erroring.
    //
    // These tests run the *same* two calls `flush_merged_window` makes and then
    // assert on the DECODED shard, because the old bug was invisible upstream
    // of the write.

    /// Encode through the *production* merged path, then read the shard back.
    ///
    /// Calling `encode_merged_batch` rather than reimplementing it is the point:
    /// reintroducing a list-flattening step inside that function has to fail
    /// these tests. Asserting on the decoded shard rather than on the encoder's
    /// input is also the point — the original bug was invisible upstream of the
    /// write, which is why it shipped.
    fn encode_and_read_back(merged: &RecordBatch, declared: &[ColumnTypeSpec]) -> RecordBatch {
        let encoded = encode_merged_batch(merged, declared, &mfb_output(ShardVersion::Shd3)).unwrap();
        let names: Vec<String> =
            merged.schema().fields().iter().map(|f| f.name().clone()).collect();
        let data = flex_format::mfb::read_mfb_base_with_names(&encoded, Some(&names)).unwrap();
        flex_format::mfb::mfb_to_record_batch(&data, 0, 0, None, 0, 1, None, None).unwrap()
    }

    fn spec(name: &str, col_type: &str) -> ColumnTypeSpec {
        ColumnTypeSpec { name: name.to_string(), col_type: col_type.to_string(), source: None }
    }

    fn list_field(name: &str, elem: DataType) -> Field {
        Field::new(name, DataType::List(Arc::new(Field::new("item", elem, true))), true)
    }

    #[test]
    fn merged_path_preserves_string_int64_and_boolean_lists() {
        let ids = UInt32Array::from(vec![0u32, 1]);

        let mut sb = ListBuilder::new(StringBuilder::new());
        sb.values().append_value("alpha"); sb.values().append_value("beta"); sb.append(true);
        sb.values().append_value("gamma"); sb.append(true);

        let mut ib = ListBuilder::new(Int64Builder::new());
        ib.values().append_slice(&[10, 20]); ib.append(true);
        ib.values().append_slice(&[30]);     ib.append(true);

        let mut bb = ListBuilder::new(BooleanBuilder::new());
        bb.values().append_value(true); bb.values().append_value(false); bb.append(true);
        bb.values().append_value(true); bb.append(true);

        let schema = Arc::new(Schema::new(vec![
            Field::new("entity_id", DataType::UInt32, false),
            list_field("regions",   DataType::Utf8),
            list_field("counts",    DataType::Int64),
            list_field("flags",     DataType::Boolean),
        ]));
        let merged = RecordBatch::try_new(schema, vec![
            Arc::new(ids), Arc::new(sb.finish()), Arc::new(ib.finish()), Arc::new(bb.finish()),
        ]).unwrap();

        let declared = vec![
            spec("entity_id", "uint32"),
            spec("regions",   "list_string"),
            spec("counts",    "list_int64"),
            spec("flags",     "list_boolean"),
        ];
        let rb = encode_and_read_back(&merged, &declared);

        for (col, elem) in [
            ("regions", DataType::Utf8),
            ("counts",  DataType::Int64),
            ("flags",   DataType::Boolean),
        ] {
            let idx = rb.schema().index_of(col).unwrap_or_else(|_| panic!("{col} missing"));
            assert_eq!(
                rb.schema().field(idx).data_type(),
                &DataType::List(Arc::new(Field::new("item", elem, true))),
                "{col} must decode as a repeated column, not a JSON string",
            );
        }

        let regions = rb.column(rb.schema().index_of("regions").unwrap())
            .as_any().downcast_ref::<ListArray>().unwrap();
        let r0 = regions.value(0);
        let r0 = r0.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((r0.value(0), r0.value(1)), ("alpha", "beta"));

        let counts = rb.column(rb.schema().index_of("counts").unwrap())
            .as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(counts.value(0).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[10, 20]);

        let flags = rb.column(rb.schema().index_of("flags").unwrap())
            .as_any().downcast_ref::<ListArray>().unwrap();
        let f0 = flags.value(0);
        let f0 = f0.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(f0.value(0) && !f0.value(1));
    }

    #[test]
    fn merged_path_keeps_a_null_element_null() {
        // The old flattener's rescue used `unwrap_or(0)`, turning a null element
        // into a real 0 — indistinguishable from measured zero downstream.
        let mut ib = ListBuilder::new(Int32Builder::new());
        ib.values().append_value(1);
        ib.values().append_null();
        ib.values().append_value(3);
        ib.append(true);

        let schema = Arc::new(Schema::new(vec![list_field("speeds", DataType::Int32)]));
        let merged = RecordBatch::try_new(schema, vec![Arc::new(ib.finish())]).unwrap();

        let rb = encode_and_read_back(&merged, &[spec("speeds", "list_int32")]);

        let col = rb.column(rb.schema().index_of("speeds").unwrap())
            .as_any().downcast_ref::<ListArray>().unwrap();
        let row = col.value(0);
        let row = row.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(row.len(), 3);
        assert_eq!(row.value(0), 1);
        assert!(row.is_null(1), "null element must stay null, not become 0");
        assert_eq!(row.value(2), 3);
    }
}
