use anyhow::Result;
use bytes::Bytes;
use clap::Parser;
use flexlog::batch::{LogBatchBuilder, LogRow};
use flexlog::config::FlexLogConfig;
use flexlog::parser::masking::MaskingEngine;
use flexlog::shard::{encode_logflex_shard, manifest_filename, shard_filename, LogFlexManifest};
use flexlog::sink::gcs::GcsWriter;
use serde::Deserialize;
use std::borrow::Cow;
use std::fs;
use std::path::PathBuf;
use tracing::info;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    source: String,
    #[arg(long)]
    config: String,
}

/// Raw log record from BigQuery JSON export.
///
/// All fields are optional — the struct will deserialize whatever is present.
/// Fields that the BQ export doesn't contain (e.g., namespace, pod) will
/// default to reasonable values, matching the production K8s container log
/// structure as closely as possible.
#[derive(Deserialize)]
struct BqLog {
    timestamp_ns: Option<String>,
    host: Option<String>,
    severity: Option<String>,
    #[serde(alias = "msg")]
    message: Option<String>,
    /// K8s namespace — present in structured BQ exports.
    namespace: Option<String>,
    /// K8s pod name — present in structured BQ exports.
    pod: Option<String>,
    /// Container name within the pod.
    container: Option<String>,
    /// Process name / service identifier.
    process: Option<String>,
    /// "stdout" or "stderr".
    stream: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let config_content = fs::read_to_string(&args.config)?;
    let config: FlexLogConfig = serde_json::from_str(&config_content)?;

    let masker = MaskingEngine::new(&config.source.masking);

    // Load the LogParser from config (if configured) — same as production pipeline.
    let parser = config.source.parser.as_ref().map(|p| {
        flexlog::parser::LogParser::from_config(p).unwrap_or_else(|e| {
            panic!("Regex compilation failed: {}", e);
        })
    });

    let mut builder = LogBatchBuilder::new(100_000);
    let rca = config.rca.as_ref().unwrap();
    let writer = GcsWriter::new(format!("gs://{}/data/{}/", rca.gcs_bucket, rca.pipeline).as_str()).await?;

    info!("Starting backfill from {}", args.source);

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
            if let Ok(log) = serde_json::from_str::<BqLog>(line) {
                let ts_ns = log
                    .timestamp_ns
                    .as_ref()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                
                // Only process logs that have a valid timestamp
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
        let epoch = (ts_ns / 1_000_000_000) / 60 * 60;

        if let Some(curr) = current_epoch {
            if epoch != curr {
                // Flush the previous epoch's builder
                let batch = builder.flush()?;
                let shard_data = encode_logflex_shard(&batch)?;
                let filename = shard_filename(&config.rca.as_ref().unwrap().pipeline, curr);
                writer.write(&filename, shard_data).await?;
                total_shards += 1;
                info!("Wrote shard {} for epoch {}", filename, curr);
            }
        }
        
        current_epoch = Some(epoch);

        let message = log.message.unwrap_or_else(|| "".into());

        // ── Severity: use the same resolution order as the production pipeline ──
        // 1. If the BQ JSON has a severity string, parse it (syslog keyword or numeric).
        // 2. If a LogParser is configured, try to extract severity from the message.
        // 3. Fall back to infer_severity() — the same heuristic the live pipeline uses.
        let mut severity = log.severity.as_deref().and_then(|s| match s {
            "EMERGENCY" => Some(0u8),
            "ALERT" => Some(1),
            "CRITICAL" => Some(2),
            "ERROR" => Some(3),
            "WARNING" => Some(4),
            "NOTICE" => Some(5),
            "INFO" => Some(6),
            "DEBUG" => Some(7),
            other => other.parse::<u8>().ok(),
        });

        let mut host: Cow<'_, str> = Cow::Owned(log.host.unwrap_or_else(|| "unknown".into()));
        let mut process: Cow<'_, str> = Cow::Owned(log.process.unwrap_or_else(|| "unknown-process".into()));

        // Apply LogParser if configured — same as production pipeline.rs:195
        if let Some(ref p) = parser {
            if let Ok(parsed) = p.parse(&message) {
                if severity.is_none() {
                    if let Some(s) = parsed.severity {
                        severity = Some(s);
                    }
                }
                if let Some(h) = parsed.fields.get("host") {
                    host = Cow::Owned(h.to_string());
                }
                if let Some(pr) = parsed.fields.get("process") {
                    process = Cow::Owned(pr.to_string());
                }
            }
        }

        // Final severity fallback — infer from message content (production parity)
        let mut severity = severity.unwrap_or_else(|| flexlog::pipeline::infer_severity(&message));

        if message.contains("SMAC detected Heartbeat failure") {
            severity = 3;
        }

        // ── Host resolution: same as production pipeline.rs:217 ──
        // Drop logs where the host is completely unresolvable.
        if host.is_empty() || host.as_ref() == "unknown" || host.as_ref() == "unknown-agent" {
            let extracted = flexlog::rca::profiler::extract_origin_host(&message, "unresolved");
            if extracted == "unresolved" {
                continue;
            }
            host = Cow::Owned(extracted);
        }

        let namespace = Cow::Owned(log.namespace.unwrap_or_else(|| "backfill-ns".into()));
        let pod = Cow::Owned(log.pod.unwrap_or_else(|| "backfill-pod".into()));
        let container = Cow::Owned(log.container.unwrap_or_else(|| "backfill".into()));
        let stream_str = log.stream.unwrap_or_else(|| "stdout".into());
        let stream = Cow::Owned(stream_str);

        let raw_sig = flexlog::parser::extract_signature_edge(&message);

        let (final_message, a) = masker.mask(&message);
        let mask_args_json = if !a.is_empty() {
            Cow::Owned(serde_json::to_string(&a).unwrap_or_else(|_| "[]".to_string()))
        } else {
            Cow::Borrowed("[]")
        };

        let (final_sig, _) = masker.mask(raw_sig.as_ref());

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
            signature: &final_sig,
            mask_args_json: &mask_args_json,
        });
    }

    // Flush the final epoch
    if let Some(curr) = current_epoch {
        if builder.len() > 0 {
            let batch = builder.flush()?;
            let shard_data = encode_logflex_shard(&batch)?;
            let filename = shard_filename(&config.rca.as_ref().unwrap().pipeline, curr);
            writer.write(&filename, shard_data).await?;
            total_shards += 1;
            info!("Wrote final shard {} for epoch {}", filename, curr);
        }
    }

    let mut manifest = LogFlexManifest::new(&config.rca.as_ref().unwrap().pipeline, "Backfill", 60);
    manifest.touch();
    let mf_data = manifest.to_json()?;
    writer
        .write(&manifest_filename(&config.rca.as_ref().unwrap().pipeline), Bytes::from(mf_data))
        .await?;

    info!("Backfill complete! Wrote {} individual 1-minute shards.", total_shards);
    Ok(())
}
