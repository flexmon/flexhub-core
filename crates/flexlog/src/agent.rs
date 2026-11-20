//! FlexLog Agent entrypoint logic, exposed as a library function.
//!
//! The `flexlog-agent` binary is a thin wrapper around [`run_agent`]. Keeping
//! the logic here (rather than in `main.rs`) lets deployment overlays provide
//! their own binary that performs extra startup wiring — e.g. registering a
//! [`crate::rca::topology::TopologyHydrator`] factory — before delegating to
//! [`run_agent`].
//!
//! ## Modes
//!
//! - `standalone`: Read logs → parse → batch → SHD3 shards → GCS
//! - `distributed`: Read logs → parse → batch → WAL → gRPC → FlexStream
//! - `receiver`: Run as a standalone gRPC receiver (for testing)

use clap::Parser;
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};

#[derive(Parser)]
#[command(name = "flexlog-agent", about = "FlexLog — AI-native log collection agent")]
struct Cli {
    /// Path to the FlexLog config JSON file.
    #[arg(long, default_value = "/etc/flexlog/config.json")]
    config: String,

    /// Deployment mode: "standalone", "distributed", "receiver", "rca", or "forensics".
    #[arg(long, default_value = "standalone")]
    mode: String,

    /// Source path override (file or directory to tail).
    /// For K8s: "/var/log/containers"
    #[arg(long)]
    source: Option<String>,

    /// Output path override for standalone mode.
    /// Supports "gs://bucket/path/" or local paths.
    #[arg(long)]
    output: Option<String>,

    /// FlexStream gRPC endpoint override (distributed mode).
    #[arg(long)]
    endpoint: Option<String>,

    /// Compression for distributed mode (none, zstd, gzip).
    #[arg(long, default_value = "zstd")]
    compression: String,

    /// gRPC listen address (receiver mode).
    #[arg(long, default_value = "0.0.0.0:50051")]
    listen: String,

    /// GCS/local path for receiver to write shards.
    #[arg(long)]
    sink_path: Option<String>,

    /// Diagnostic gRPC listen address (for live tailing).
    #[arg(long, default_value = "0.0.0.0:9091")]
    diagnostic_listen: String,
}

/// Run the FlexLog agent: parse CLI, initialize tracing, and dispatch to the
/// selected mode. Blocks until the selected mode returns or the process exits.
pub async fn run_agent() {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    // `engine` is this workspace's version, compiled in. `product` is the
    // release number of the distribution that packaged this binary, passed in
    // by the image build because the merged build workspace roots at this repo
    // and the compiler never sees it. Empty for a plain build here.
    info!(
        config = %cli.config,
        mode = %cli.mode,
        source = ?cli.source,
        engine = env!("CARGO_PKG_VERSION"),
        product = %std::env::var("FLEXHUB_PRODUCT_VERSION").unwrap_or_default(),
        "FlexLog Agent starting"
    );

    // Graceful shutdown via Ctrl-C
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        info!("Ctrl-C received — initiating graceful shutdown");
        shutdown_tx.send(true).ok();
    });

    // Start Prometheus metrics + health server
    let metrics_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        crate::metrics::start_metrics_server("0.0.0.0:9090", metrics_shutdown).await;
    });

    match cli.mode.as_str() {
        "standalone" => run_standalone_mode(cli, shutdown_rx).await,
        "distributed" => run_distributed_mode(cli, shutdown_rx).await,
        "receiver" => run_receiver_mode(cli, shutdown_rx).await,
        "rca" => {
            let config = match crate::config::FlexLogConfig::from_file(&cli.config) {
                Ok(c) => c,
                Err(e) => {
                    error!(error = %e, config = %cli.config, "Failed to load configuration");
                    std::process::exit(1);
                }
            };
            crate::rca::run_rca_mode(config.rca.expect("RCA configuration missing from manifest"), config.source.masking, shutdown_rx).await
        },
        "forensics" => {
            let config = match crate::config::FlexLogConfig::from_file(&cli.config) {
                Ok(c) => c,
                Err(e) => {
                    error!(error = %e, config = %cli.config, "Failed to load configuration");
                    std::process::exit(1);
                }
            };
            crate::forensics::run_forensics_mode(config.rca.expect("RCA configuration missing from manifest"), shutdown_rx).await
        },
        other => {
            error!(mode = %other, "Unknown mode. Use 'standalone', 'distributed', 'receiver', 'rca', or 'forensics'.");
            std::process::exit(1);
        }
    }
}

async fn run_standalone_mode(cli: Cli, shutdown_rx: watch::Receiver<bool>) {
    let config = match crate::config::FlexLogConfig::from_file(&cli.config) {
        Ok(c) => c,
        Err(e) => {
            error!(error = %e, config = %cli.config, "Failed to load configuration");
            std::process::exit(1);
        }
    };

    let pipeline_config = crate::pipeline::PipelineConfig::from_config(&config, cli.source.clone());

    let source_path = cli
        .source
        .unwrap_or_else(|| "/var/log/containers".to_string());

    let output_path = cli.output.unwrap_or_else(|| match &config.sink {
        crate::config::SinkConfig::Gcs { bucket, path } => format!("gs://{}/{}", bucket, path),
        _ => "./output".to_string(),
    });

    info!(
        pipeline = %config.pipeline,
        source = %source_path,
        output = %output_path,
        "Standalone mode — direct-to-GCS"
    );

    if let Err(e) =
        crate::pipeline::run_standalone(pipeline_config, &source_path, &output_path, &cli.diagnostic_listen, shutdown_rx)
            .await
    {
        error!(error = %e, "Pipeline failed");
        std::process::exit(1);
    }
}

async fn run_distributed_mode(cli: Cli, shutdown_rx: watch::Receiver<bool>) {
    let config = match crate::config::FlexLogConfig::from_file(&cli.config) {
        Ok(c) => c,
        Err(e) => {
            error!(error = %e, config = %cli.config, "Failed to load configuration");
            std::process::exit(1);
        }
    };

    let pipeline_config = crate::pipeline::PipelineConfig::from_config(&config, cli.source.clone());

    let source_path = cli
        .source
        .unwrap_or_else(|| "/var/log/containers".to_string());

    let endpoint = cli.endpoint.unwrap_or_else(|| match &config.sink {
        crate::config::SinkConfig::Flexstream { endpoint, .. } => endpoint.clone(),
        _ => "http://localhost:50051".to_string(),
    });

    info!(
        pipeline = %config.pipeline,
        source = %source_path,
        endpoint = %endpoint,
        compression = %cli.compression,
        "Distributed mode — shipping to FlexStream"
    );

    if let Err(e) = crate::pipeline::run_distributed(
        pipeline_config,
        &source_path,
        &endpoint,
        &cli.compression,
        &cli.diagnostic_listen,
        shutdown_rx,
    )
    .await
    {
        error!(error = %e, "Pipeline failed");
        std::process::exit(1);
    }
}

async fn run_receiver_mode(cli: Cli, shutdown_rx: watch::Receiver<bool>) {
    info!(
        listen = %cli.listen,
        "Receiver mode — accepting gRPC connections from FlexLog Agents"
    );

    let (batch_tx, mut batch_rx) = mpsc::channel::<crate::receiver::ReceivedBatch>(256);
    let receiver_svc = crate::receiver::FlexLogReceiverService::new(batch_tx);

    let (diagnostic_tx, diagnostic_rx) = tokio::sync::broadcast::channel(16);
    let diagnostic_svc = crate::diagnostic::FlexLogDiagnosticService::new(diagnostic_rx);

    // Optionally sink received batches to GCS
    let sink_path = cli.sink_path.clone();

    // Load window interval from config for epoch-aligned shard filenames
    let window_interval_secs: i64 = match crate::config::FlexLogConfig::from_file(&cli.config) {
        Ok(cfg) => cfg.window_interval_secs as i64,
        Err(_) => 60, // default: 1 minute epochs
    };

    // Background task: consume received batches and write shards
    let mut shutdown_rx_bg = shutdown_rx.clone();
    tokio::spawn(async move {
        let writer = if let Some(path) = sink_path {
            match crate::sink::gcs::GcsWriter::new(&path).await {
                Ok(w) => {
                    info!(path = %path, "Receiver sink initialized");
                    Some(w)
                }
                Err(e) => {
                    error!(error = %e, "Failed to initialize sink — batches will be logged only");
                    None
                }
            }
        } else {
            info!("No --sink-path specified — received batches will be logged only");
            None
        };

        let mut shard_tracker = crate::shard::ShardTracker::new("receiver");
        let mut epoch_buffers: std::collections::HashMap<i64, (String, Vec<arrow::record_batch::RecordBatch>)> = std::collections::HashMap::new();
        let mut manifested: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut flush_interval = tokio::time::interval(std::time::Duration::from_secs(10));

        loop {
            tokio::select! {
                _ = flush_interval.tick() => {
                    if writer.is_none() || epoch_buffers.is_empty() { continue; }
                    let now_sec = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs() as i64;

                    let mut to_flush = Vec::new();
                    for &epoch_ts in epoch_buffers.keys() {
                        // 45 seconds jitter buffer after the window closes to prevent squashing
                        if now_sec > epoch_ts + window_interval_secs + 45 {
                            to_flush.push(epoch_ts);
                        }
                    }

                    for epoch_ts in to_flush {
                        let writer_ref = writer.as_ref().unwrap();

                        if let Some((pipeline, batches)) = epoch_buffers.remove(&epoch_ts) {
                            if batches.is_empty() { continue; }

                            let schema = batches[0].schema();
                            let batch_refs: Vec<&arrow::record_batch::RecordBatch> = batches.iter().collect();

                            let merged_batch = match arrow::compute::concat_batches(&schema, batch_refs.into_iter()) {
                                Ok(m) => m,
                                Err(e) => {
                                    error!(error = %e, epoch = epoch_ts, "Failed to concatenate Arrow batches for epoch");
                                    continue;
                                }
                            };

                            match crate::shard::encode_logflex_shard(&merged_batch) {
                                Ok(shard_data) => {
                                    let filename = crate::shard::shard_filename(&pipeline, epoch_ts);
                                    let shard_len = shard_data.len() as u64;
                                    if let Err(e) = writer_ref.write(&filename, shard_data).await {
                                        error!(error = %e, "Failed to write merged shard configuration to GCS");
                                    } else {
                                        shard_tracker.record(merged_batch.num_rows() as u32, shard_len);
                                        info!(
                                            epoch = epoch_ts,
                                            rows = merged_batch.num_rows(),
                                            pipeline = %pipeline,
                                            "Merged mathematical epoch flushed safely to GCS"
                                        );

                                        // FlexDB skips a table with no manifest, so the
                                        // receiver writes one beside the first shard. Retried
                                        // on the next flush until it succeeds.
                                        if !manifested.contains(&pipeline) {
                                            match writer_ref
                                                .ensure_manifest(&pipeline, "", window_interval_secs as u64)
                                                .await
                                            {
                                                Ok(created) => {
                                                    if created {
                                                        info!(pipeline = %pipeline, "Manifest written");
                                                    }
                                                    manifested.insert(pipeline.clone());
                                                }
                                                Err(e) => warn!(error = %e, pipeline = %pipeline, "Failed to write manifest — will retry on next flush"),
                                            }
                                        }
                                    }
                                }
                                Err(e) => error!(error = %e, "Failed to encode merged mathematical shard"),
                            }
                        }
                    }
                }
                Some(received) = batch_rx.recv() => {
                    info!(
                        agent_id = %received.agent_id,
                        pipeline = %received.pipeline,
                        sequence = received.sequence,
                        rows = received.batch.num_rows(),
                        "Batch received & buffered"
                    );

                    if diagnostic_tx.receiver_count() > 0 {
                        if let Ok(ipc_bytes) = crate::sink::flexstream::encode_batch_to_ipc(&received.batch) {
                            let _ = diagnostic_tx.send(crate::proto::flexlog::TailResponse {
                                arrow_ipc: ipc_bytes,
                                row_count: received.batch.num_rows() as u32,
                                compression: "none".to_string(),
                            });
                        }
                    }

                    if writer.is_some() {
                        let window_secs = received.timestamp_ns / 1_000_000_000;
                        let interval = window_interval_secs as i64;
                        let aligned_window = window_secs / interval * interval;

                        let entry = epoch_buffers.entry(aligned_window).or_insert_with(|| {
                            (received.pipeline.clone(), Vec::new())
                        });
                        entry.1.push(received.batch.clone());
                    }
                }
                _ = async {
                    loop {
                        if *shutdown_rx_bg.borrow() { return; }
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                } => {
                    info!("{}", shard_tracker.summary());
                    break;
                }
            }
        }
    });

    // Start gRPC server
    let addr = cli.listen.parse().unwrap_or_else(|_| {
        error!("Invalid listen address: {}", cli.listen);
        std::process::exit(1);
    });

    let server = tonic::transport::Server::builder()
        .add_service(receiver_svc.into_server())
        .add_service(crate::proto::flexlog::flex_log_diagnostic_server::FlexLogDiagnosticServer::new(diagnostic_svc))
        .serve_with_shutdown(addr, async move {
            loop {
                if *shutdown_rx.borrow() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        });

    info!(address = %addr, "gRPC receiver listening");

    if let Err(e) = server.await {
        error!(error = %e, "gRPC server failed");
        std::process::exit(1);
    }
}
