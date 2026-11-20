use anyhow::Result;
use bytes::Bytes;
use clap::Parser;
use flexlog::batch::{LogBatchBuilder, LogRow};
use flexlog::shard::{encode_logflex_shard, manifest_filename, shard_filename, LogFlexManifest};
use flexlog::sink::gcs::GcsWriter;
use serde::Deserialize;
use std::borrow::Cow;
use std::fs;
use std::path::PathBuf;
use tracing::info;

#[derive(Parser)]
struct Args {
    /// The local folder containing the JSON extracted files
    #[arg(long)]
    source: String,
    /// The GCS bucket path to write the flexlog files (e.g. YOUR_BUCKET/data/my-incident)
    #[arg(long)]
    gcs: String,
}

#[derive(Deserialize)]
struct SmacLog {
    timestamp_ns: Option<String>,
    host: Option<String>,
    severity: Option<String>,
    #[serde(alias = "msg")]
    message: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    // Ensure the GCS path starts with gs://
    let gcs_path = if args.gcs.starts_with("gs://") {
        args.gcs.clone()
    } else {
        format!("gs://{}", args.gcs)
    };

    // Ensure it ends with a slash
    let gcs_path = if gcs_path.ends_with('/') {
        gcs_path
    } else {
        format!("{}/", gcs_path)
    };

    let pipeline_name = args.gcs
        .trim_end_matches('/')
        .split('/')
        .last()
        .unwrap_or("smac_incident");

    let mut builder = LogBatchBuilder::new(100_000);
    let writer = GcsWriter::new(&gcs_path).await?;

    let masker = flexlog::parser::masking::MaskingEngine::new(&flexlog::config::MaskingConfig::default());

    info!("Starting SMAC flexlog encoding from {} to {}", args.source, gcs_path);

    let paths = fs::read_dir(&args.source)?;
    let mut files: Vec<PathBuf> = paths.filter_map(|e| e.ok().map(|e| e.path())).collect();
    files.retain(|p| p.extension().map_or(false, |e| e == "json"));
    files.sort();

    let mut all_logs = Vec::new();

    for path in files {
        let content = fs::read_to_string(&path)?;
        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Ok(log) = serde_json::from_str::<SmacLog>(line) {
                let ts_ns = log
                    .timestamp_ns
                    .as_ref()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                
                if ts_ns > 0 {
                    all_logs.push((ts_ns, log));
                }
            }
        }
    }

    info!("Loaded {} logs into memory. Sorting chronologically...", all_logs.len());
    all_logs.sort_by_key(|(ts, _)| *ts);

    let mut current_epoch: Option<i64> = None;
    let mut total_shards = 0;

    for (ts_ns, log) in all_logs {
        // Group by 1-minute epoch
        let epoch = (ts_ns / 1_000_000_000) / 60 * 60;

        if let Some(curr) = current_epoch {
            if epoch != curr {
                let batch = builder.flush()?;
                let shard_data = encode_logflex_shard(&batch)?;
                let filename = shard_filename(pipeline_name, curr);
                writer.write(&filename, shard_data).await?;
                total_shards += 1;
                info!("Wrote shard {} for epoch {}", filename, curr);
            }
        }
        
        current_epoch = Some(epoch);

        let message = log.message.unwrap_or_else(|| "".into());

        let mut severity = log.severity.as_deref().and_then(|s| match s.to_uppercase().as_str() {
            "EMERGENCY" => Some(0u8),
            "ALERT" => Some(1),
            "CRITICAL" => Some(2),
            "ERROR" => Some(3),
            "WARNING" => Some(4),
            "NOTICE" => Some(5),
            "INFO" => Some(6),
            "DEBUG" => Some(7),
            other => other.parse::<u8>().ok(),
        }).unwrap_or_else(|| flexlog::pipeline::infer_severity(&message));

        // SMAC RCA Backfill Fix: Promote INFO-level network errors to ERROR (3)
        // so the anomaly detection engine doesn't filter them out.
        let msg_lower = message.to_lowercase();
        if msg_lower.contains("heartbeat failure") || msg_lower.contains("connection reset") {
            severity = 3;
        }

        let mut host: Cow<'_, str> = Cow::Owned(log.host.unwrap_or_else(|| "unknown".into()));
        
        // SMAC host resolution check (re-implementing the backfill.rs logic)
        if host.is_empty() || host.as_ref() == "unknown" || host.as_ref() == "unknown-agent" {
            let extracted = flexlog::rca::profiler::extract_origin_host(&message, "unresolved");
            if extracted != "unresolved" {
                host = Cow::Owned(extracted);
            }
        }

        let process = Cow::Borrowed("smac-daemon");
        let namespace = Cow::Borrowed("abbp-vs3");
        let pod = Cow::Borrowed("smac");
        let container = Cow::Borrowed("smac-agent");
        let stream = Cow::Borrowed("stdout");

        let (final_message, mask_args) = masker.mask(&message);
        let raw_sig = flexlog::parser::extract_signature_edge(&final_message);
        let mask_args_json = Cow::Owned(serde_json::to_string(&mask_args).unwrap_or_else(|_| "[]".to_string()));

        builder.append(&LogRow {
            timestamp_ns: ts_ns,
            severity,
            host: &host,
            process: &process,
            namespace: &namespace,
            pod: &pod,
            container: &container,
            stream: &stream,
            message: &final_message,
            signature: &raw_sig,
            mask_args_json: &mask_args_json,
        });
    }

    if let Some(curr) = current_epoch {
        if builder.len() > 0 {
            let batch = builder.flush()?;
            let shard_data = encode_logflex_shard(&batch)?;
            let filename = shard_filename(pipeline_name, curr);
            writer.write(&filename, shard_data).await?;
            total_shards += 1;
            info!("Wrote final shard {} for epoch {}", filename, curr);
        }
    }

    // Write the primary manifest
    let mut manifest = LogFlexManifest::new(pipeline_name, "SMAC ABBP-VS3 Logs", 60);
    manifest.touch();
    let mf_data = manifest.to_json()?;
    writer
        .write(&manifest_filename(pipeline_name), Bytes::from(mf_data))
        .await?;

    info!("SMAC Backfill complete! Wrote {} individual 1-minute shards to {}.", total_shards, gcs_path);
    Ok(())
}
