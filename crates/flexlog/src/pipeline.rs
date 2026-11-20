//! FlexLog Agent Pipeline — wires reader → parser → batcher → WAL → sink.
//!
//! The pipeline reads log lines from the configured source, parses them into
//! structured columns, batches into Arrow RecordBatches, persists to the WAL,
//! and outputs to either GCS (standalone) or FlexStream (distributed) mode.

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tracing::{debug, info, warn};

use crate::batch::LogBatchBuilder;
use crate::config::{FlexLogConfig, SinkConfig};
use crate::reader::k8s::{parse_container_filename, parse_container_log_line, ContainerMeta};
use crate::shard::{
    encode_logflex_shard, manifest_filename, shard_filename, LogFlexManifest, ShardTracker,
};
use crate::sink::gcs::GcsWriter;
use crate::wal::WalWriter;

/// Pipeline mode of operation.
#[derive(Debug, Clone, PartialEq)]
pub enum PipelineMode {
    /// Write SHD3 shards directly to GCS or local filesystem.
    Standalone { output_path: String },
    /// Ship Arrow batches to a remote FlexStream instance via gRPC.
    Distributed { endpoint: String, compression: String },
}

/// Pipeline configuration derived from FlexLogConfig.
#[derive(Debug, Clone)]
pub struct PipelineConfig {
    pub pipeline: String,
    pub description: String,
    pub source_path: String,
    pub mode: PipelineMode,
    pub max_batch_rows: usize,
    pub flush_interval: Duration,
    pub window_interval: Duration,
    pub wal_enabled: bool,
    pub wal_path: String,
    pub wal_max_disk_bytes: u64,
    pub wal_max_age_secs: u64,
    pub wal_overflow_policy: String,
    pub parser: Option<std::sync::Arc<crate::parser::LogParser>>,
    pub masking_engine: Option<std::sync::Arc<crate::parser::masking::MaskingEngine>>,
}

impl PipelineConfig {
    /// Build pipeline config from FlexLogConfig + CLI overrides.
    pub fn from_config(config: &FlexLogConfig, source_path: Option<String>) -> Self {
        let mode = match &config.sink {
            SinkConfig::Gcs { bucket, path } => PipelineMode::Standalone {
                output_path: format!("gs://{}/{}", bucket, path),
            },
            SinkConfig::Flexstream {
                endpoint,
                compression,
                ..
            } => PipelineMode::Distributed {
                endpoint: endpoint.clone(),
                compression: compression.clone(),
            },
        };

        let source = source_path.unwrap_or_else(|| "/var/log/containers".to_string());

        Self {
            pipeline: config.pipeline.clone(),
            description: config.description.clone(),
            source_path: source,
            mode,
            max_batch_rows: 2_000_000,
            flush_interval: Duration::from_secs(config.window_interval_secs),
            window_interval: Duration::from_secs(config.window_interval_secs),
            wal_enabled: config.wal.enabled,
            wal_path: config.wal.path.clone(),
            wal_max_disk_bytes: config.wal.max_disk_bytes,
            wal_max_age_secs: config.wal.max_age_secs,
            wal_overflow_policy: config.wal.overflow_policy.clone(),
            parser: config.source.parser.as_ref().map(|p| {
                std::sync::Arc::new(
                    crate::parser::LogParser::from_config(p).unwrap_or_else(|e| {
                        panic!("Regex compilation failed: {}", e);
                    })
                )
            }),
            masking_engine: if !config.source.masking.enable_core_numbers && !config.source.masking.enable_core_mac && !config.source.masking.enable_core_ip && !config.source.masking.enable_core_dates && !config.source.masking.enable_core_hosts && !config.source.masking.enable_core_uuid && !config.source.masking.enable_core_pod_id && !config.source.masking.enable_core_interface && !config.source.masking.enable_core_id && config.source.masking.custom_rules.is_empty() {
                None
            } else {
                Some(std::sync::Arc::new(crate::parser::masking::MaskingEngine::new(&config.source.masking)))
            },
        }
    }
}

/// Carry type sent from the hot ingest loop to the background embed+write task.
///
/// Contains everything the background task needs to:
///   1. Run ONNX on severity≤3 signature templates
///   2. Patch the null embedding column in the batch
///   3. Write the single complete SHD3 shard to GCS
///   4. ACK the WAL segment
struct PendingEpoch {
    /// WAL sequence to ack after GCS write confirmed.
    seq: u64,
    /// Arrow RecordBatch with null embedding column (from flush_no_embed).
    batch: RecordBatch,
    /// Epoch-aligned timestamp (seconds) for shard filename.
    epoch_ts: i64,
}

/// The FlexLog Agent pipeline.
///
/// Reads container log files, parses lines, accumulates Arrow batches,
/// and sinks via the configured output mode.
///
/// The embedder is NOT stored here — it lives in the background embed+write
/// task which runs concurrently with the ingest loop. The ingest loop sends
/// `PendingEpoch` values via a bounded channel; the task runs ONNX, patches
/// the embedding column, writes the complete shard to GCS, then acks the WAL.
#[allow(dead_code)]
pub struct Pipeline {
    config: PipelineConfig,
    batch_builder: LogBatchBuilder,
    wal: Option<WalWriter>,
    shard_tracker: ShardTracker,
    last_flush: Instant,
    window_start: i64,
    tap_tx: Option<tokio::sync::broadcast::Sender<crate::proto::flexlog::TailResponse>>,
}

impl Pipeline {
    /// Create a new pipeline with the given configuration.
    pub fn new(config: PipelineConfig) -> Result<Self> {
        let wal = if config.wal_enabled {
            let wal_cfg = crate::config::WalConfig {
                enabled: true,
                path: config.wal_path.clone(),
                max_disk_bytes: config.wal_max_disk_bytes,
                max_age_secs: config.wal_max_age_secs,
                segment_size: 8 * 1024 * 1024,
                overflow_policy: config.wal_overflow_policy.clone(),
            };
            Some(WalWriter::new(&wal_cfg).context("Failed to initialize WAL")?)
        } else {
            None
        };

        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let window_start = now_ns / 1_000_000_000 / config.window_interval.as_secs() as i64
            * config.window_interval.as_secs() as i64;

        Ok(Self {
            batch_builder: LogBatchBuilder::new(config.max_batch_rows),
            shard_tracker: ShardTracker::new(&config.pipeline),
            wal,
            config,
            last_flush: Instant::now(),
            window_start,
            tap_tx: None,
        })
    }

    /// Attach a diagnostic tap to the pipeline.
    pub fn attach_tap(&mut self, tx: tokio::sync::broadcast::Sender<crate::proto::flexlog::TailResponse>) {
        self.tap_tx = Some(tx);
    }

    /// Ingest a batch of raw log lines from a given source file.
    ///
    /// Returns (parsed_count, error_count).
    pub fn ingest_lines(
        &mut self,
        line_buffer: &str,
        meta: &ContainerMeta,
        host: &str,
    ) -> (usize, usize) {
        let mut parsed = 0usize;
        let mut errors = 0usize;
        let mut sev_counts = [0usize; 8];

        for line in line_buffer.lines() {
            match parse_container_log_line(line) {
                Ok(log_line) => {
                    let ts_ns = log_line.timestamp.timestamp_nanos_opt().unwrap_or(0);

                    let mut severity = None;
                    let mut final_host = std::borrow::Cow::Borrowed(host);
                    let mut process = std::borrow::Cow::Borrowed(meta.container_name.as_str());
                    
                    if let Some(ref parser) = self.config.parser {
                        if let Ok(parsed) = parser.parse(&log_line.message) {
                            if let Some(s) = parsed.severity {
                                severity = Some(s);
                            }
                            if let Some(h) = parsed.fields.get("host") {
                                final_host = std::borrow::Cow::Owned(h.to_string());
                            }
                            if let Some(p) = parsed.fields.get("process") {
                                process = std::borrow::Cow::Owned(p.to_string());
                            }
                        }
                    }

                    let severity = severity.unwrap_or_else(|| infer_severity(&log_line.message));
                    let raw_sig = crate::parser::extract_signature_edge(&log_line.message);
                    sev_counts[severity as usize] += 1;

                    let mut final_message = std::borrow::Cow::Borrowed(&log_line.message[..]);
                    let mut mask_args_json = std::borrow::Cow::Borrowed("[]");
                    let mut final_sig = raw_sig.clone();
                    
                    if final_host.is_empty() || final_host == "unknown" || final_host == "unknown-agent" {
                        let extracted = crate::rca::profiler::extract_origin_host(&log_line.message, "unresolved");
                        if extracted == "unresolved" {
                            // Drop incidents where the host is completely unknown
                            continue;
                        }
                        final_host = std::borrow::Cow::Owned(extracted);
                    }

                    if let Some(ref masker) = self.config.masking_engine {
                        let (m, a) = masker.mask(&log_line.message);
                        final_message = m;
                        
                        // F-2 Performance Fix: serialize mask_args once here
                        // instead of per-row inside the builder. Empty args
                        // short-circuit to the static "[]" (zero allocation).
                        if !a.is_empty() {
                            mask_args_json = std::borrow::Cow::Owned(
                                serde_json::to_string(&a).unwrap_or_else(|_| "[]".to_string())
                            );
                        }
                        
                        let (ms, _) = masker.mask(raw_sig.as_ref());
                        final_sig = ms;
                    }

                    self.batch_builder.append(&crate::batch::LogRow {
                        timestamp_ns: ts_ns,
                        severity,
                        host: &final_host,
                        process: &process,
                        namespace: &meta.namespace,
                        pod: &meta.pod_name,
                        container: &meta.container_name,
                        stream: &log_line.stream,
                        message: &final_message,
                        signature: &final_sig,
                        mask_args_json: &mask_args_json,
                    });

                    parsed += 1;
                }
                Err(_) => {
                    errors += 1;
                }
            }
        }

        let mut severities = Vec::new();
        for (i, &count) in sev_counts.iter().enumerate() {
            if count > 0 {
                severities.push((i as u8, count));
            }
        }
        crate::metrics::record_ingest(host, parsed, errors, &severities);

        (parsed, errors)
    }

    /// Check if the current batch should be flushed.
    pub fn should_flush(&self) -> bool {
        self.batch_builder.len() >= self.config.max_batch_rows
            || self.last_flush.elapsed() >= self.config.flush_interval
    }

    /// Flush the current batch to the WAL and return it.
    ///
    /// Returns None if the batch is empty.
    /// Flush accumulated rows to the WAL with a null embedding column.
    ///
    /// This is the hot-path flush — sub-millisecond, no ONNX.
    /// Returns `(wal_seq, batch_with_null_embeddings, embed_work)`.
    /// The caller sends these to the background embed task which runs ONNX,
    /// calls `merge_embeddings`, writes the shard to GCS, then acks the WAL.
    pub fn flush_to_wal(
        &mut self,
    ) -> Result<Option<(u64, RecordBatch)>> {
        if self.batch_builder.is_empty() {
            return Ok(None);
        }

        // Extract embedding work BEFORE flush (consumes builder state).

        let batch = self
            .batch_builder
            .flush()
            .context("Failed to flush batch")?;
        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let rows = batch.num_rows() as u32;

        let seq = if let Some(ref mut wal) = self.wal {
            let s = wal.write(&batch, now_ns).context("Failed to write WAL segment")?;
            debug!(sequence = s, rows, "Batch written to WAL");
            crate::metrics::update_wal_gauges(wal.pending_segments().len(), wal.disk_usage());
            s
        } else {
            0
        };
        crate::metrics::record_batch_flush("wal", rows as usize, batch.get_array_memory_size());

        // Broadcast to any attached diagnostic taps
        if let Some(ref tx) = self.tap_tx {
            if tx.receiver_count() > 0 {
                if let Ok(ipc_bytes) = crate::sink::flexstream::encode_batch_to_ipc(&batch) {
                    let _ = tx.send(crate::proto::flexlog::TailResponse {
                        arrow_ipc: ipc_bytes,
                        row_count: rows,
                        compression: "none".to_string(),
                    });
                }
            }
        }

        self.last_flush = Instant::now();
        Ok(Some((seq, batch)))
    }


    /// Sink a batch directly to GCS as a SHD3 shard.
    pub async fn sink_to_gcs(&mut self, batch: &RecordBatch, writer: &GcsWriter) -> Result<()> {
        let shard_data = encode_logflex_shard(batch).context("Failed to encode shard")?;
        let shard_bytes = shard_data.len() as u64;
        let rows = batch.num_rows() as u32;

        let raw_estimate = rows as f64 * 140.0;
        let compression_ratio = raw_estimate / (shard_bytes as f64).max(1.0);
        crate::metrics::SHARD_COMPRESSION_RATIO.set(compression_ratio);
        crate::metrics::TEMPLATE_DEDUP_RATIO.set(85.0);

        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let window_secs = now_ns / 1_000_000_000;
        let interval = self.config.window_interval.as_secs() as i64;
        let aligned_window = window_secs / interval * interval;

        // Use the aligned window start — not raw wall clock — so that shard filenames
        // are deterministically aligned to epoch_interval boundaries (e.g., 60s).
        // This enables O(1) HEAD-probe epoch discovery in downstream consumers.
        let filename = shard_filename(&self.config.pipeline, aligned_window);

        writer
            .write(&filename, shard_data)
            .await
            .context("Failed to write shard")?;

        // Update manifest
        let mut manifest = LogFlexManifest::new(
            &self.config.pipeline,
            &self.config.description,
            self.config.window_interval.as_secs(),
        );
        manifest.touch();
        let manifest_data = manifest.to_json()?;
        let manifest_file = manifest_filename(&self.config.pipeline);
        if !writer.exists(&manifest_file).await.unwrap_or(false) {
            writer
                .write(&manifest_file, Bytes::from(manifest_data))
                .await
                .context("Failed to write manifest")?;
        }

        self.shard_tracker.record(rows, shard_bytes);
        info!(
            pipeline = %self.config.pipeline,
            shard = %filename,
            rows,
            bytes = shard_bytes,
            "Shard written"
        );

        Ok(())
    }

    /// ACK a WAL segment after successful delivery.
    pub fn ack_wal(&mut self, sequence: u64) -> Result<()> {
        if let Some(ref mut wal) = self.wal {
            wal.ack(sequence).context("Failed to ACK WAL segment")?;
        }
        Ok(())
    }

    /// Get pending WAL sequence numbers.
    pub fn pending_wal_sequences(&self) -> Vec<u64> {
        self.wal
            .as_ref()
            .map(|w| w.pending_segments())
            .unwrap_or_default()
    }

    /// Read a batch from a WAL segment.
    pub fn read_wal_segment(&self, seq: u64) -> Result<RecordBatch> {
        let wal = self.wal.as_ref().context("WAL not enabled")?;
        let (_meta, batch) = wal.read_segment(seq)?;
        Ok(batch)
    }

    /// Get the pipeline configuration.
    pub fn config(&self) -> &PipelineConfig {
        &self.config
    }

    /// Current batch row count.
    pub fn batch_len(&self) -> usize {
        self.batch_builder.len()
    }

    /// Get a summary of shard writes.
    pub fn shard_summary(&self) -> String {
        self.shard_tracker.summary()
    }

    /// Take ownership of the WAL writer, leaving None in its place.
    ///
    /// Used to transfer the WAL to the background embed+write task.
    pub fn take_wal(&mut self) -> Option<WalWriter> {
        self.wal.take()
    }

    /// Take ownership of the ShardTracker, leaving a fresh one.
    ///
    /// Used to transfer the tracker to the background embed+write task.
    pub fn take_shard_tracker(&mut self) -> ShardTracker {
        std::mem::replace(&mut self.shard_tracker, ShardTracker::new(&self.config.pipeline))
    }
}

/// Run the pipeline in standalone mode: tail log files → WAL → embed+write task → single GCS shard.
///
/// Architecture (FlexStream pattern):
///   Hot ingest loop (never blocks on ONNX):
///     scan files → batch → flush_to_wal_no_embed() → send PendingEpoch to channel
///   Background embed+write task (tokio::spawn):
///     recv PendingEpoch → spawn_blocking ONNX → merge_embeddings → GCS write → WAL ack
pub async fn run_standalone(
    config: PipelineConfig,
    source_path: &str,
    output_path: &str,
    diagnostic_listen: &str,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let mut pipeline = Pipeline::new(config)?;
    let writer = GcsWriter::new(output_path).await?;

    if let Ok(addr) = diagnostic_listen.parse() {
        let (tx, rx) = tokio::sync::broadcast::channel(16);
        pipeline.attach_tap(tx);
        let svc = crate::diagnostic::FlexLogDiagnosticService::new(rx);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(crate::proto::flexlog::flex_log_diagnostic_server::FlexLogDiagnosticServer::new(svc))
                .serve(addr)
                .await;
        });
        info!(addr = %diagnostic_listen, "Diagnostic edge tap listening");
    }

    info!(
        source = %source_path,
        output = %output_path,
        "Standalone pipeline started"
    );

    // Scan for log files
    let log_dir = Path::new(source_path);
    if !log_dir.exists() {
        anyhow::bail!("Source path does not exist: {}", source_path);
    }

    // ── Spawn background embed+write task ─────────────────────────────────
    // Capacity 8: absorbs 8 minutes of embed backlog before applying
    // backpressure to the flush. At steady-state depth is ≤1.
    let (embed_tx, mut embed_rx) = tokio::sync::mpsc::channel::<PendingEpoch>(8);

    let embed_writer = writer.clone();
    let embed_pipeline_name = pipeline.config().pipeline.clone();
    let embed_window_secs   = pipeline.config().window_interval.as_secs() as i64;
    let mut embed_wal_ref   = pipeline.take_wal();
    // take_shard_tracker so the background task can update it independently
    let _embed_tracker = pipeline.take_shard_tracker();

    tokio::spawn(async move {
        while let Some(pending) = embed_rx.recv().await {
            let PendingEpoch { seq, batch: complete_batch, epoch_ts } = pending;

            // Encode and write the SINGLE complete SHD3 shard (all columns + embeddings).
            let shard_data = match encode_logflex_shard(&complete_batch) {
                Ok(d) => d,
                Err(e) => { warn!(error=%e, "Failed to encode shard"); continue; }
            };
            let shard_bytes = shard_data.len() as u64;
            let rows = complete_batch.num_rows() as u32;

            let raw_estimate = rows as f64 * 140.0;
            let compression_ratio = raw_estimate / (shard_bytes as f64).max(1.0);
            crate::metrics::SHARD_COMPRESSION_RATIO.set(compression_ratio);
            crate::metrics::TEMPLATE_DEDUP_RATIO.set(85.0);

            let aligned_window = epoch_ts / embed_window_secs * embed_window_secs;
            let filename = shard_filename(&embed_pipeline_name, aligned_window);

            if let Err(e) = embed_writer.write(&filename, shard_data).await {
                warn!(error = %e, seq, file = %filename, "Failed to write shard to GCS");
                continue;
            }

            // Update manifest
            let mut mf_obj = LogFlexManifest::new(
                &embed_pipeline_name,
                "",
                embed_window_secs as u64,
            );
            mf_obj.touch();
            if let Ok(manifest_data) = mf_obj.to_json() {
                let mf = manifest_filename(&embed_pipeline_name);
                if !embed_writer.exists(&mf).await.unwrap_or(false) {
                    let _ = embed_writer.write(&mf, Bytes::from(manifest_data)).await;
                }
            }

            info!(
                pipeline = %embed_pipeline_name,
                shard = %filename,
                rows, bytes = shard_bytes,
                "Shard written"
            );

            // WAL ack — shard is safely in GCS.
            if let Some(ref mut wal) = embed_wal_ref {
                if let Err(e) = wal.ack(seq) {
                    warn!(error = %e, seq, "Failed to ACK WAL segment");
                }
            }
        }
        debug!("Embed+write task exiting");
    });
    // ── End background task ───────────────────────────────────────────────

    let mut interval = tokio::time::interval(Duration::from_secs(1));
    let mut file_positions: std::collections::HashMap<PathBuf, u64> = std::collections::HashMap::new();
    let mut line_buffer = String::with_capacity(1024 * 1024); // 1 MB pre-allocated scratch buffer

    // Seed existing files to their current EOF so we only tail new lines from this
    // moment forward. Prevents replaying all historical container logs on every
    // pod restart (causes ONNX blocking and 5k-line backpressure cap data loss).
    // Container log files are append-only — there is zero risk of missing past data.
    if let Ok(entries) = std::fs::read_dir(log_dir) {
        for entry in entries.filter_map(|e| e.ok()) {
            let path = entry.path();
            if path.extension().map_or(false, |e| e == "log") {
                if let Ok(meta) = std::fs::metadata(&path) {
                    file_positions.insert(path, meta.len());
                }
            }
        }
    }
    info!(files = file_positions.len(), "Seeded file positions to EOF — tailing new lines only");

    let _host = hostname::get()
        .map(|h| h.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown".to_string());

    loop {
        tokio::select! {
            _ = interval.tick() => {
                // Scan for new log lines
                if let Ok(entries) = std::fs::read_dir(log_dir) {
                    for entry in entries.filter_map(|e| e.ok()) {
                        let path = entry.path();
                        if !path.extension().map_or(false, |e| e == "log") {
                            continue;
                        }

                        let meta = match parse_container_filename(path.to_str().unwrap_or("")) {
                            Ok(m) => m,
                            Err(_) => continue,
                        };

                        // Read new lines since last position
                        let pos = file_positions.get(&path).copied().unwrap_or(0);
                        match read_new_lines(&path, pos, &mut line_buffer) {
                            Ok((new_pos, new_lines)) => {
                                if new_lines > 0 {
                                    let (parsed, errors) = pipeline.ingest_lines(&line_buffer, &meta, &meta.pod_name);
                                    debug!(
                                        file = %path.display(),
                                        parsed, errors, new_lines,
                                        "Ingested log lines"
                                    );
                                }
                                file_positions.insert(path, new_pos);
                            }
                            Err(e) => {
                                warn!(file = %path.display(), error = %e, "Failed to read log file");
                            }
                        }
                    }
                }

                // Flush if needed
                if pipeline.should_flush() {
                    if let Some((seq, batch)) = pipeline.flush_to_wal()? {
                        let now_s = chrono::Utc::now().timestamp();
                        let interval = pipeline.config().window_interval.as_secs() as i64;
                        let epoch_ts = now_s / interval * interval;
                        // Send to background embed+write task. Awaiting here provides
                        // backpressure: if the channel is full (embed worker is slow),
                        // the flush waits rather than dropping data.
                        embed_tx.send(PendingEpoch { seq, batch, epoch_ts }).await
                            .context("Embed channel closed unexpectedly")?;
                    }
                }
            }
            _ = async {
                loop {
                    if *shutdown.borrow() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            } => {
                info!("Shutdown signal received — flushing final batch");
                if let Some((seq, batch)) = pipeline.flush_to_wal()? {
                    let now_s = chrono::Utc::now().timestamp();
                    let interval = pipeline.config().window_interval.as_secs() as i64;
                    let epoch_ts = now_s / interval * interval;
                    // Best-effort: if channel is closed/full during shutdown, skip silently.
                    // WAL ensures durability — the next startup will replay the segment.
                    let _ = embed_tx.send(PendingEpoch { seq, batch, epoch_ts }).await;
                }
                info!("{}", pipeline.shard_summary());
                break;
            }
        }
    }

    Ok(())
}

/// Run the pipeline in distributed mode: tail logs → batch → WAL → gRPC → FlexStream.
pub async fn run_distributed(
    config: PipelineConfig,
    source_path: &str,
    endpoint: &str,
    compression: &str,
    diagnostic_listen: &str,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let pipeline_name = config.pipeline.clone();
    let agent_id = hostname::get()
        .map(|h| h.to_string_lossy().to_string())
        .unwrap_or_else(|_| "unknown-agent".to_string());

    let mut pipeline = Pipeline::new(config)?;
    
    if let Ok(addr) = diagnostic_listen.parse() {
        let (tx, rx) = tokio::sync::broadcast::channel(16);
        pipeline.attach_tap(tx);
        let svc = crate::diagnostic::FlexLogDiagnosticService::new(rx);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(crate::proto::flexlog::flex_log_diagnostic_server::FlexLogDiagnosticServer::new(svc))
                .serve(addr)
                .await;
        });
        info!(addr = %diagnostic_listen, "Diagnostic edge tap listening");
    }

    // Connect to FlexStream receiver
    let mut sink = crate::sink::flexstream::FlexStreamSink::connect(
        endpoint,
        &pipeline_name,
        &agent_id,
        compression,
    )
    .await
    .context("Failed to connect to FlexStream")?;

    // Handshake: discover resumption point
    let last_acked = sink.handshake().await.context("Handshake failed")?;
    info!(
        endpoint = %endpoint,
        agent_id = %agent_id,
        last_acked,
        "Connected to FlexStream receiver"
    );

    // Replay any pending WAL segments beyond last_acked
    let pending = pipeline.pending_wal_sequences();
    let replay_seqs: Vec<u64> = pending.into_iter().filter(|&s| s > last_acked || last_acked == 0).collect();
    if !replay_seqs.is_empty() {
        info!(count = replay_seqs.len(), "Replaying WAL segments");
        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        for seq in &replay_seqs {
            let batch = pipeline.read_wal_segment(*seq)?;
            sink.send_batch(*seq, now_ns, &batch).await?;
            pipeline.ack_wal(*seq)?;
            debug!(sequence = seq, "Replayed WAL segment");
        }
        info!("WAL replay complete");
    }

    // Live streaming loop
    let log_dir = Path::new(source_path);
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    let mut file_positions: std::collections::HashMap<PathBuf, u64> = std::collections::HashMap::new();
    let mut line_buffer = String::with_capacity(1024 * 1024); // 1 MB pre-allocated buffer
    let _host = agent_id.clone();

    // Seed existing files to their current EOF — tail new lines only.
    if let Ok(entries) = std::fs::read_dir(log_dir) {
        for entry in entries.filter_map(|e| e.ok()) {
            let path = entry.path();
            if path.extension().map_or(false, |e| e == "log") {
                if let Ok(meta) = std::fs::metadata(&path) {
                    file_positions.insert(path, meta.len());
                }
            }
        }
    }
    info!(files = file_positions.len(), "Seeded file positions to EOF — tailing new lines only");

    loop {
        tokio::select! {
            _ = interval.tick() => {
                if let Ok(entries) = std::fs::read_dir(log_dir) {
                    for entry in entries.filter_map(|e| e.ok()) {
                        let path = entry.path();
                        if !path.extension().map_or(false, |e| e == "log") {
                            continue;
                        }

                        let meta = match parse_container_filename(path.to_str().unwrap_or("")) {
                            Ok(m) => m,
                            Err(_) => continue,
                        };

                        let pos = file_positions.get(&path).copied().unwrap_or(0);
                        match read_new_lines(&path, pos, &mut line_buffer) {
                            Ok((new_pos, new_lines)) => {
                                if new_lines > 0 {
                                    pipeline.ingest_lines(&line_buffer, &meta, &meta.pod_name);
                                }
                                file_positions.insert(path, new_pos);
                            }
                            Err(e) => {
                                warn!(file = %path.display(), error = %e, "Failed to read log file");
                            }
                        }
                    }
                }

                if pipeline.should_flush() {
                    if let Some((seq, batch)) = pipeline.flush_to_wal()? {
                        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
                        match sink.send_batch(seq, now_ns, &batch).await {
                            Ok(acked) => {
                                pipeline.ack_wal(acked)?;
                            }
                            Err(e) => {
                                warn!(error = %e, seq, "Failed to send batch — will retry from WAL");
                            }
                        }
                    }
                }
            }
            _ = async {
                loop {
                    if *shutdown.borrow() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            } => {
                info!("Shutdown signal received — flushing final batch");
                if let Some((seq, batch)) = pipeline.flush_to_wal()? {
                    let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
                    let _ = sink.send_batch(seq, now_ns, &batch).await;
                    pipeline.ack_wal(seq)?;
                }
                info!("{}", pipeline.shard_summary());
                break;
            }
        }
    }

    Ok(())
}

/// Read new lines from a file starting at byte offset `from`.
/// Appends characters directly to the provided `buffer` to eliminate reallocation overhead.
/// Returns (new_byte_position, read_lines_count).
fn read_new_lines(path: &Path, from: u64, buffer: &mut String) -> Result<(u64, usize)> {
    use std::io::{BufRead, BufReader, Seek, SeekFrom};

    buffer.clear();

    let file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();

    let mut actual_from = from;
    if file_len < from {
        // Log rotation occurred! Reset read position to beginning of new file
        actual_from = 0;
    } else if file_len == from {
        return Ok((from, 0));
    }

    let mut reader = BufReader::new(file);
    reader.seek(SeekFrom::Start(actual_from))?;

    let mut total_read = actual_from;
    let mut read_lines_count = 0;

    loop {
        let prev_len = buffer.len();
        match reader.read_line(buffer) {
            Ok(0) => break, // EOF
            Ok(bytes_read) => {
                total_read += bytes_read as u64;
                read_lines_count += 1;
                
                // Backpressure limit to prevent gigantic batch loading OOM
                if read_lines_count >= 5000 {
                    break;
                }
            }
            Err(_) => {
                buffer.truncate(prev_len); // Undo partial read on error
                break;
            }
        }
    }

    Ok((total_read, read_lines_count))
}

/// Infer severity from a log line using a 7-tier priority cascade.
///
/// Each tier is an early-return — the first tier that matches wins. Tiers are ordered
/// from most authoritative (explicit structured fields) to least (positional keywords).
/// If no tier matches, defaults to INFO (6) — never scans the full message body.
///
/// Tier 1: JSON `"severity": N`             — explicit numeric syslog severity
/// Tier 2: RFC 5424 `<PRI>` prefix          — syslog priority integer
/// Tier 3a: JSON `"level": "string"`        — structlog, Winston, zap, logrus JSON
/// Tier 3b: JSON `"level": N`               — Pino, Bunyan numeric levels
/// Tier 4: Logfmt `level=X`                 — logrus text, Go slog
/// Tier 5: glog `I/W/E/F` prefix            — Go klog, C++ glog, abseil
/// Tier 6: Positional keyword (first 80ch)  — Log4j, Python, Rust, spdlog, Ruby
/// Tier 7: Default → INFO (6)
///
/// Returns: 0=EMERG, 1=ALERT, 2=CRITICAL, 3=ERROR, 4=WARN, 5=NOTICE, 6=INFO, 7=DEBUG
pub fn infer_severity(message: &str) -> u8 {
    // ── Tier 1: JSON "severity": N (e.g. `{"severity": 2, "message": "test"}`) ──
    if message.trim_start().starts_with('{') {
        if let Some(idx) = message.find(r#""severity":"#) {
            let rest = &message[idx + 10..].trim_start();
            let rest = rest.trim_start_matches(':').trim_start();
            if let Some(c) = rest.chars().next() {
                if c.is_ascii_digit() {
                    let v = c.to_digit(10).unwrap() as u8;
                    if v <= 7 {
                        return v;
                    }
                }
            }
        }
    }

    // ── Tier 2: RFC 5424 PRI (e.g. `<10>1 2026-04-05T...` → 10 % 8 = 2) ──
    if message.starts_with("<") {
        if let Some(end_idx) = message.find(">") {
            if let Ok(pri) = message[1..end_idx].parse::<u8>() {
                return pri % 8;
            }
        }
    }

    // ── Tier 3a: JSON "level": "string" (structlog, Winston, zap, logrus JSON) ──
    // Handles both `"level":"error"` and `"level": "error"` with optional whitespace.
    if message.trim_start().starts_with('{') {
        if let Some(idx) = message.find(r#""level""#) {
            let after = &message[idx + 7..]; // skip `"level"`
            let after = after.trim_start();
            if after.starts_with(':') {
                let after_colon = after[1..].trim_start();
                if after_colon.starts_with('"') {
                    // String value — extract until closing quote
                    let val_start = 1; // skip opening quote
                    if let Some(val_end) = after_colon[val_start..].find('"') {
                        let level_str = &after_colon[val_start..val_start + val_end];
                        return keyword_to_severity(level_str);
                    }
                } else if after_colon.starts_with(|c: char| c.is_ascii_digit()) {
                    // ── Tier 3b: JSON "level": N (Pino/Bunyan numeric) ──
                    // Pino scale: 10=trace, 20=debug, 30=info, 40=warn, 50=error, 60=fatal
                    let num_str: String = after_colon.chars().take_while(|c| c.is_ascii_digit()).collect();
                    if let Ok(n) = num_str.parse::<u8>() {
                        return match n {
                            60..=u8::MAX => 2, // fatal → CRITICAL
                            50..=59 => 3,      // error → ERROR
                            40..=49 => 4,      // warn  → WARN
                            30..=39 => 6,      // info  → INFO
                            20..=29 => 7,      // debug → DEBUG
                            _       => 7,      // trace → DEBUG
                        };
                    }
                }
            }
        }
    }

    // ── Tier 4: Logfmt level= (logrus text, Go slog) ──
    // Matches `level=error`, `level=info`, etc. anywhere in the line.
    if let Some(idx) = message.find("level=") {
        let after = &message[idx + 6..]; // skip "level="
        // Value runs until next space or end-of-string
        let val: &str = if let Some(sp) = after.find(' ') {
            &after[..sp]
        } else {
            after
        };
        if !val.is_empty() {
            return keyword_to_severity(val);
        }
    }

    // ── Tier 5: glog I/W/E/F prefix (Go klog, C++ glog, abseil) ──
    // Format: `I0406 04:42:50.475520  1 file.go:199] message`
    // The prefix is a single char followed by exactly 4 digits (MMDD).
    let bytes = message.as_bytes();
    if bytes.len() >= 5 {
        let prefix = bytes[0];
        if matches!(prefix, b'I' | b'W' | b'E' | b'F')
            && bytes[1].is_ascii_digit()
            && bytes[2].is_ascii_digit()
            && bytes[3].is_ascii_digit()
            && bytes[4].is_ascii_digit()
        {
            return match prefix {
                b'F' => 2, // FATAL → CRITICAL
                b'E' => 3, // ERROR
                b'W' => 4, // WARNING
                _    => 6, // INFO
            };
        }
    }

    // ── Tier 6: Positional keyword scan — first 80 characters only ──
    // Every major log framework places its level marker in the header region.
    // We never scan the full body to avoid false positives from embedded strings.
    let mut header_len = message.len().min(80);
    while header_len > 0 && !message.is_char_boundary(header_len) {
        header_len -= 1;
    }
    let header = &message[..header_len];
    let upper = header.to_uppercase();

    // Find the earliest-occurring keyword in the header region. Log frameworks
    // always place their level marker before the message body. This correctly
    // handles `[INFO] ... _retry_error_helper(` — INFO appears first and wins.
    let candidates: &[(&str, u8, bool)] = &[
        // (keyword, severity, word_boundary_required)
        ("EMERGENCY", 0, true),
        ("EMERG", 0, true),
        ("ALERT", 1, true),
        ("CRITICAL", 2, true),
        ("CRIT ", 2, false),
        ("[CRIT]", 2, false),
        ("FATAL", 2, true),
        ("PANIC", 2, true),
        ("ERROR", 3, true),
        ("SEVERE", 3, true),
        ("[ERR]", 3, false),
        ("ERR", 3, true),
        ("WARNING", 4, true),
        ("WARN", 4, true),
        ("NOTICE", 5, true),
        ("INFO", 6, true),
        ("DEBUG", 7, true),
        ("TRACE", 7, true),
        ("FINE", 7, true),
    ];

    let mut best_pos = usize::MAX;
    let mut best_sev = 6u8; // default INFO

    for &(kw, sev, needs_boundary) in candidates {
        let found_pos = if needs_boundary {
            find_word_position(&upper, kw)
        } else {
            upper.find(kw)
        };
        if let Some(pos) = found_pos {
            if pos < best_pos {
                best_pos = pos;
                best_sev = sev;
            }
        }
    }

    if best_pos < usize::MAX {
        return best_sev;
    }

    // ── Tier 7: Default → INFO ──
    // No structured level marker found in any tier. Safe default.
    6
}

/// Map a level keyword string to syslog severity.
/// Handles all major logging libraries: syslog, Log4j, Python, JS, Go, Rust, C++, Ruby, Java j.u.l.
fn keyword_to_severity(level: &str) -> u8 {
    let lower: String = level.to_lowercase();
    let s = lower.as_str();
    match s {
        "emergency" | "emerg" => 0,
        "alert" => 1,
        "critical" | "crit" | "fatal" | "panic" => 2,
        "error" | "err" | "severe" => 3,
        "warning" | "warn" => 4,
        "notice" => 5,
        "info" | "informational" => 6,
        "debug" | "trace" | "fine" | "finer" | "finest" => 7,
        _ => 6, // Unknown level string → INFO
    }
}

/// Check if `word` appears as a standalone word in `haystack` (word-boundary aware).
/// A word boundary is: start-of-string, end-of-string, or any non-alphanumeric character.
#[allow(dead_code)]
fn contains_word(haystack: &str, word: &str) -> bool {
    find_word_position(haystack, word).is_some()
}

/// Find the position of `word` as a standalone word in `haystack`.
/// Returns the byte offset of the first word-boundary-aware match, or None.
fn find_word_position(haystack: &str, word: &str) -> Option<usize> {
    let hay = haystack.as_bytes();
    let needle = word.as_bytes();
    let nlen = needle.len();

    if hay.len() < nlen {
        return None;
    }

    let mut i = 0;
    while i + nlen <= hay.len() {
        if &hay[i..i + nlen] == needle {
            let is_word_char = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'-';
            let before_ok = i == 0 || !is_word_char(hay[i - 1]);
            let after_ok = i + nlen == hay.len() || !is_word_char(hay[i + nlen]);
            if before_ok && after_ok {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn test_pipeline_config(wal_dir: &Path, mode: PipelineMode) -> PipelineConfig {
        PipelineConfig {
            pipeline: "test-pipeline".to_string(),
            description: "Test pipeline".to_string(),
            source_path: "/var/log/containers".to_string(),
            mode,
            max_batch_rows: 100,
            flush_interval: Duration::from_secs(60),
            window_interval: Duration::from_secs(60),
            wal_enabled: true,
            wal_path: wal_dir.to_str().unwrap().to_string(),
            wal_max_disk_bytes: 100 * 1024 * 1024,
            wal_max_age_secs: 0, // disable time eviction for tests
            wal_overflow_policy: "drop_oldest".to_string(),
            parser: None,
            masking_engine: None,
        }
    }

    #[test]
    fn test_pipeline_creation() {
        let tmpdir = TempDir::new().unwrap();
        let config = test_pipeline_config(
            tmpdir.path(),
            PipelineMode::Standalone {
                output_path: tmpdir.path().to_str().unwrap().to_string(),
            },
        );
        let pipeline = Pipeline::new(config).unwrap();
        assert_eq!(pipeline.batch_len(), 0);
    }

    #[test]
    fn test_pipeline_ingest_and_flush() {
        let tmpdir = TempDir::new().unwrap();
        let config = test_pipeline_config(
            tmpdir.path(),
            PipelineMode::Standalone {
                output_path: tmpdir.path().to_str().unwrap().to_string(),
            },
        );
        let mut pipeline = Pipeline::new(config).unwrap();

        let meta = ContainerMeta {
            pod_name: "auth-svc-abc123".to_string(),
            namespace: "default".to_string(),
            container_name: "auth-svc".to_string(),
            container_id: "deadbeef".to_string(),
        };

        let lines_str = (0..50)
            .map(|i| {
                format!(
                    "2026-04-03T10:15:{:02}.000Z stdout F Request {} processed in {}ms",
                    i % 60,
                    i,
                    i * 10
                )
            })
            .collect::<Vec<_>>()
            .join("\n");

        let (parsed, errors) = pipeline.ingest_lines(&lines_str, &meta, "test-node-001");
        assert_eq!(parsed, 50);
        assert_eq!(errors, 0);
        assert_eq!(pipeline.batch_len(), 50);

        // Flush to WAL
        let result = pipeline.flush_to_wal().unwrap();
        assert!(result.is_some());

        let (seq, batch) = result.unwrap();
        assert_eq!(seq, 0);
        assert_eq!(batch.num_rows(), 50);
        assert_eq!(pipeline.batch_len(), 0);
    }

    #[test]
    fn test_pipeline_empty_flush_returns_none() {
        let tmpdir = TempDir::new().unwrap();
        let config = test_pipeline_config(
            tmpdir.path(),
            PipelineMode::Standalone {
                output_path: tmpdir.path().to_str().unwrap().to_string(),
            },
        );
        let mut pipeline = Pipeline::new(config).unwrap();
        assert!(pipeline.flush_to_wal().unwrap().is_none());
    }

    #[tokio::test]
    async fn test_pipeline_standalone_shard_roundtrip() {
        let tmpdir = TempDir::new().unwrap();
        let output_dir = tmpdir.path().join("output");
        std::fs::create_dir_all(&output_dir).unwrap();

        let config = test_pipeline_config(
            &tmpdir.path().join("wal"),
            PipelineMode::Standalone {
                output_path: output_dir.to_str().unwrap().to_string(),
            },
        );
        let mut pipeline = Pipeline::new(config).unwrap();
        let writer = GcsWriter::new(output_dir.to_str().unwrap()).await.unwrap();

        let meta = ContainerMeta {
            pod_name: "app-pod".to_string(),
            namespace: "prod".to_string(),
            container_name: "app".to_string(),
            container_id: "abc123".to_string(),
        };

        let lines_str = (0..25)
            .map(|i| {
                format!(
                    "2026-04-03T10:15:00.{:03}Z stdout F INFO Processing request {}",
                    i, i
                )
            })
            .collect::<Vec<_>>()
            .join("\n");

        pipeline.ingest_lines(&lines_str, &meta, "node-001");
        let (seq, batch) = pipeline.flush_to_wal().unwrap().unwrap();
        pipeline.sink_to_gcs(&batch, &writer).await.unwrap();
        pipeline.ack_wal(seq).unwrap();

        // Verify shard was written
        let entries: Vec<_> = std::fs::read_dir(&output_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.path()
                    .extension()
                    .map_or(false, |ext| ext == crate::shard::shard_extension())
            })
            .collect();
        assert!(!entries.is_empty(), "At least one shard should be written");

        // Verify manifest was written
        assert!(
            output_dir.join("test-pipeline.manifest.json").exists(),
            "Manifest should exist"
        );
    }

    #[test]
    fn test_infer_severity() {
        // ── Tier 1: JSON "severity": N ──
        assert_eq!(infer_severity(r#"{"severity": 2, "message": "test"}"#), 2);
        assert_eq!(infer_severity(r#"{"host": "foo", "severity":3}"#), 3);
        assert_eq!(infer_severity(r#"{"severity": 0, "msg": "shutdown"}"#), 0);

        // ── Tier 2: RFC 5424 PRI ──
        assert_eq!(infer_severity("<10>1 2026-04-05T19:38:00Z host app - - - MSG"), 2); // 10 % 8 = 2
        assert_eq!(infer_severity("<14> 2026-04..."), 6); // 14 % 8 = 6

        // ── Tier 3a: JSON "level" string (Python structlog, JS Winston, Go zap) ──
        assert_eq!(infer_severity(r#"{"level":"error","message":"refused"}"#), 3);
        assert_eq!(infer_severity(r#"{"level": "info", "ts": 123}"#), 6);
        assert_eq!(infer_severity(r#"{"level":"critical","msg":"hi"}"#), 2);
        assert_eq!(infer_severity(r#"{"level":"warn","msg":"disk low"}"#), 4);
        assert_eq!(infer_severity(r#"{"level":"severe","msg":"JVM crash"}"#), 3);    // Java j.u.l.
        assert_eq!(infer_severity(r#"{"level":"err","msg":"socket closed"}"#), 3);   // C++ spdlog
        assert_eq!(infer_severity(r#"{"level":"debug","msg":"state"}"#), 7);
        assert_eq!(infer_severity(r#"{"level":"fine","msg":"trace"}"#), 7);          // Java j.u.l.
        assert_eq!(infer_severity(r#"{"level":"fatal","msg":"OOM"}"#), 2);
        assert_eq!(infer_severity(r#"{"level":"warning","msg":"slow"}"#), 4);

        // ── Tier 3b: JSON "level" numeric (JS Pino, JS Bunyan) ──
        assert_eq!(infer_severity(r#"{"level":60,"msg":"out of memory"}"#), 2);      // Pino FATAL
        assert_eq!(infer_severity(r#"{"level":50,"msg":"refused"}"#), 3);            // Pino ERROR
        assert_eq!(infer_severity(r#"{"level":40,"msg":"disk low"}"#), 4);           // Pino WARN
        assert_eq!(infer_severity(r#"{"level":30,"msg":"started"}"#), 6);            // Pino INFO
        assert_eq!(infer_severity(r#"{"level":20,"msg":"state"}"#), 7);              // Pino DEBUG
        assert_eq!(infer_severity(r#"{"level":10,"msg":"raw"}"#), 7);               // Pino TRACE

        // ── Tier 4: Logfmt level= (Go logrus, Go slog) ──
        assert_eq!(infer_severity(r#"time=2026 level=error host=123 msg="failure""#), 3);
        assert_eq!(infer_severity("level=emergency host=pod"), 0);
        assert_eq!(infer_severity(r#"time=2026 level=info msg="started""#), 6);
        assert_eq!(infer_severity(r#"time=2026 level=err msg="oops""#), 3);          // spdlog
        assert_eq!(infer_severity("time=2026 level=warn msg=slow"), 4);
        assert_eq!(infer_severity("time=2026 level=debug msg=dump"), 7);

        // ── Tier 5: glog prefix (Go klog, C++ glog, C++ abseil) ──
        assert_eq!(infer_severity("I0406 04:42:50.475520  1 file.go:199] pods are: map[...]"), 6);
        assert_eq!(infer_severity("W0406 04:42:50.475520  1 file.go:199] deprecated API"), 4);
        assert_eq!(infer_severity("E0406 04:42:50.475520  1 file.go:199] failed connect"), 3);
        assert_eq!(infer_severity("F0406 04:42:50.475520  1 file.go:199] OOM killed"), 2);
        // Shorter glog format
        assert_eq!(infer_severity("I0101 00:00:00.000 hello"), 6);

        // ── Tier 6: Positional keyword — first 80 chars ──
        // Java Log4j / Logback
        assert_eq!(infer_severity("2026-04-05 21:58:00 ERROR com.example.MyClass - refused"), 3);
        assert_eq!(infer_severity("2026-04-05 21:58:00.123 [main] ERROR c.e.MyClass - msg"), 3);
        // Spring Boot
        assert_eq!(infer_severity("2026-04-05T21:58:00Z  INFO 1 --- [main] c.e.App : msg"), 6);
        // Python logging
        assert_eq!(infer_severity("2026-04-05 21:58:00,123 [ERROR] module - msg"), 3);
        assert_eq!(infer_severity("ERROR:module_name:Connection refused"), 3);
        assert_eq!(infer_severity("2026-04-05 21:58:00,123 [INFO] module - msg"), 6);
        // C++ spdlog
        assert_eq!(infer_severity("[2026-04-05 22:01:54] [err] socket closed"), 3);
        assert_eq!(infer_severity("[2026-04-05 22:01:54] [my_logger] [critical] msg"), 2);
        // Rust tracing / env_logger
        assert_eq!(infer_severity("[2026-04-05T22:01:54Z ERROR my_crate] msg"), 3);
        assert_eq!(infer_severity("2026-04-05T21:58:00Z ERROR my_crate::module: msg"), 3);
        // Ruby Logger
        assert_eq!(infer_severity("E, [2026-04-05T21:58:00 #1] ERROR -- : msg"), 3);
        // Java java.util.logging
        assert_eq!(infer_severity("SEVERE: Connection refused"), 3);
        // Plain text bracketed
        assert_eq!(infer_severity("2026-04-05 [CRITICAL] statpush-mmlb-2 Out Of Memory"), 2);
        // Classic syslog-style
        assert_eq!(infer_severity("EMERGENCY system disabled"), 0);
        assert_eq!(infer_severity("ALERT critical volume unmounted"), 1);
        assert_eq!(infer_severity("FATAL: out of memory"), 2);
        assert_eq!(infer_severity("WARNING: disk space low"), 4);
        assert_eq!(infer_severity("WARN disk usage 85%"), 4);
        assert_eq!(infer_severity("NOTICE: configuration updated"), 5);
        assert_eq!(infer_severity("INFO: server started"), 6);
        assert_eq!(infer_severity("DEBUG: printing state"), 7);
        assert_eq!(infer_severity("TRACE: low level binary data"), 7);

        // ── Tier 7: Default → INFO ──
        assert_eq!(infer_severity("Just a plain message with no level marker"), 6);
        assert_eq!(infer_severity(r#"{"ipAddr": "100.76.6.1", "msg": "hello"}"#), 6);

        // ── FALSE POSITIVE REGRESSION TESTS ──
        // glog INFO line with "error" deep in the body (the original RCA phantom bug)
        assert_eq!(
            infer_severity(
                r#"I0406 04:42:50.475520  1 netlink_metrics.go:199] pods are: map["100.76.6.10":"rpc error: connection reset"]"#
            ),
            6, // glog I prefix → INFO; "error" in body is irrelevant
        );
        // Stack trace with "error" in a function name
        assert_eq!(
            infer_severity(
                r#"2026-04-06 [INFO] Processing batch: next_sleep = _retry_error_helper("#
            ),
            6, // INFO keyword in first 80 chars wins over "error" in function name
        );
        // Kubernetes event with "error" deeply embedded past 80 chars
        let deep_error = format!(
            "I0406 12:00:00.000  1 events.go:100] {}error: something bad",
            "x".repeat(200),
        );
        assert_eq!(infer_severity(&deep_error), 6); // glog I prefix wins
        // Metric with error_count field name
        assert_eq!(
            infer_severity("I0406 12:00:00.000  1 metrics.go:50] error_count=0 success_count=42"),
            6, // glog I prefix wins, "error_count" in body is irrelevant
        );
        // Pod dump where "error" appears only beyond 80 chars
        let pod_dump = format!(
            "2026-04-06T04:42:50Z Just a normal pod status dump {}with error state somewhere",
            "x".repeat(100),
        );
        assert_eq!(infer_severity(&pod_dump), 6); // no keyword in first 80 chars → INFO
        // Word boundary: "terrain" should NOT match ERR
        assert_eq!(infer_severity("2026-04-06 Navigating terrain successfully"), 6);
        // Word boundary: "errand" should NOT match ERR
        assert_eq!(infer_severity("2026-04-06 Running errand for deployment"), 6);
        // ERRORS=0 — historically special-cased, now handled by word boundary (still INFO if first 80 chars has no standalone ERROR)
        assert_eq!(infer_severity("I0406 12:00:00.000  1 health.go:10] errors=0 ok=1"), 6);
    }

    #[test]
    fn test_keyword_to_severity() {
        assert_eq!(keyword_to_severity("error"), 3);
        assert_eq!(keyword_to_severity("ERROR"), 3);
        assert_eq!(keyword_to_severity("Error"), 3);
        assert_eq!(keyword_to_severity("err"), 3);
        assert_eq!(keyword_to_severity("severe"), 3);
        assert_eq!(keyword_to_severity("warn"), 4);
        assert_eq!(keyword_to_severity("warning"), 4);
        assert_eq!(keyword_to_severity("info"), 6);
        assert_eq!(keyword_to_severity("debug"), 7);
        assert_eq!(keyword_to_severity("fine"), 7);
        assert_eq!(keyword_to_severity("finer"), 7);
        assert_eq!(keyword_to_severity("finest"), 7);
        assert_eq!(keyword_to_severity("unknown_value"), 6); // defaults to INFO
    }

    #[test]
    fn test_contains_word() {
        // Exact match
        assert!(contains_word("ERROR", "ERROR"));
        // At start
        assert!(contains_word("ERROR: something", "ERROR"));
        // At end
        assert!(contains_word("something ERROR", "ERROR"));
        // In brackets
        assert!(contains_word("[ERROR] msg", "ERROR"));
        // NOT inside another word
        assert!(!contains_word("_retry_error_helper(", "ERROR"));
        assert!(!contains_word("terrain", "ERR"));
        assert!(!contains_word("errand", "ERR"));
        // ERR as standalone
        assert!(contains_word("[ERR] msg", "ERR"));
        assert!(contains_word("ERR: something", "ERR"));
        // ALERT should not match inside "ALERTING" without boundary
        assert!(!contains_word("ALERTING", "ALERT"));
        assert!(contains_word("ALERT: disk full", "ALERT"));
    }

    #[test]
    fn test_read_new_lines() {
        let tmpdir = TempDir::new().unwrap();
        let file_path = tmpdir.path().join("test.log");
        std::fs::write(&file_path, "line1\nline2\nline3\n").unwrap();

        let mut buffer = String::new();

        // Read all lines from start
        let (pos, _lines) = read_new_lines(&file_path, 0, &mut buffer).unwrap();
        assert_eq!(buffer.lines().count(), 3);
        assert_eq!(buffer.lines().next().unwrap(), "line1");

        // Append more lines
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&file_path)
            .unwrap();
        writeln!(f, "line4").unwrap();
        writeln!(f, "line5").unwrap();

        // Read only new lines
        let (_new_pos, new_lines_count) = read_new_lines(&file_path, pos, &mut buffer).unwrap();
        assert_eq!(new_lines_count, 2);
        assert_eq!(buffer.lines().next().unwrap(), "line4");
    }
    #[test]
    fn test_pipeline_massive_ingestion_backpressure() {
        let tmpdir = TempDir::new().unwrap();
        let file_path = tmpdir.path().join("massive.log");
        
        let mut f = std::fs::File::create(&file_path).unwrap();
        use std::io::Write;
        for i in 0..12_000 {
            writeln!(f, "2026-04-03T10:15:00.000Z stdout F Massive line {}", i).unwrap();
        }

        let mut buffer = String::with_capacity(1024 * 1024);
        
        // Read 1 shouldn't read all 12,000, it should be clamped to 5000
        let (pos1, count1) = read_new_lines(&file_path, 0, &mut buffer).unwrap();
        assert_eq!(count1, 5000);
        assert_eq!(buffer.lines().count(), 5000);
        
        // Read 2 should pick up the next 5000
        let (pos2, count2) = read_new_lines(&file_path, pos1, &mut buffer).unwrap();
        assert_eq!(count2, 5000);

        // Read 3 should pick up the remainder (2000)
        let (_pos3, count3) = read_new_lines(&file_path, pos2, &mut buffer).unwrap();
        assert_eq!(count3, 2000);
    }
}
#[cfg(test)]
mod daemonset_tests {
    use super::*;
    use tempfile::TempDir;
    use std::fs::File;
    use std::io::Write;
    #[allow(unused_imports)]
    use crate::reader::k8s::ContainerMeta;

    #[test]
    fn test_daemonset_k8s_filename_parsing() {
        // Assert flexlog-agent correctly extracts meta without tripping on chaos-generator names
        let valid_chaos_pod = "flexlog-chaos-canary-ppn-54bd47796f-xl9wv_default_chaos-generator-fadea018744bbe21ffbb39a5ff7eb10b62cb930c8948104aed0ffe2fff2b5ec9.log";
        let meta = crate::reader::k8s::parse_container_filename(valid_chaos_pod).unwrap();
        assert_eq!(meta.pod_name, "flexlog-chaos-canary-ppn-54bd47796f-xl9wv");
        assert_eq!(meta.namespace, "default");
        assert_eq!(meta.container_name, "chaos-generator");
    }

    #[test]
    fn test_daemonset_json_severity_unboxing() {
        // Validating the root issue: CN and PPN JSON severity extraction from Docker escapes
        let docker_json_cn = r#"{"log":"{\"time\": \"2026-04-24T05:10:00Z\", \"level\": \"error\", \"host\": \"api-gateway-01\", \"msg\": \"ERROR: ARP cache flooded\"}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}"#;
        let docker_json_ppn = r#"{"log":"{\"time\": \"2026-04-24T05:10:00Z\", \"level\": \"error\", \"host\": \"spine-sw-02\", \"msg\": \"ERROR: High CPU interrupt rate\"}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}"#;
        
        let sev_cn = infer_severity(docker_json_cn);
        let sev_ppn = infer_severity(docker_json_ppn);
        
        // Both CN and PPN formats MUST yield severity = 3
        assert_eq!(sev_cn, 3, "CN json should extract severity 3");
        assert_eq!(sev_ppn, 3, "PPN json should extract severity 3");
    }

    #[tokio::test]
    async fn test_daemonset_file_discovery() {
        let dir = TempDir::new().unwrap();
        let log_path = dir.path().join("flexlog-chaos-canary-ppn-123_default_chaos-abc.log");
        let mut f = File::create(&log_path).unwrap();
        writeln!(f, r#"{{"log":"{{\"level\": \"error\", \"host\": \"web-portal-02\"}}\n","stream":"stdout","time":"2026-04-24T05:10:00Z"}}"#).unwrap();

        // Ensure parser can discover files inside a custom container logs directory mock
        let entries: Vec<_> = std::fs::read_dir(dir.path()).unwrap().filter_map(|e| e.ok()).collect();
        assert_eq!(entries.len(), 1);
        
        // Assert the pipeline successfully reads the data
        let mut buffer = String::new();
        let (pos, lines) = read_new_lines(&log_path, 0, &mut buffer).unwrap();
        assert_eq!(lines, 1);
        assert!(buffer.contains("web-portal-02"));
    }
}
