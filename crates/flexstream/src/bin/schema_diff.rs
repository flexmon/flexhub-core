//! Schema-diff: compare local .avsc files against the registered Schema Registry
//! schemas for all loopback topics declared in a pipeline YAML.
//!
//! Why this exists: the L1 loopback producer encodes Avro bytes per the LOCAL
//! .avsc file but stamps each Kafka record with a `schema_id` fetched from the
//! Schema Registry's latest version. If the two schemas have ANY field type
//! mismatch (e.g. local says `long`, registry says `string`), consumers fetch
//! the registry schema, try to decode the bytes per that layout, and fail
//! silently for records where the differing field is non-null. This tool
//! catches that class of bug before it reaches production.
//!
//! Usage:
//!     KAFKA_SVC_USER=... KAFKA_SVC_PASSWORD=... \
//!     cargo run --release --bin schema-diff -- \
//!         --pipeline pipelines/level1-smac-flmac-scheduler-cid-mach3.yaml
//!
//! Or check every loopback in every pipeline:
//!     cargo run --release --bin schema-diff -- --all
//!
//! Exit code 0 = all schemas match. Non-zero = at least one mismatch (which
//! makes this safe to call from CI / pre-deploy hooks).

use anyhow::{Context, Result};
use apache_avro::Schema as AvroSchema;
use clap::Parser;
use flexstream_kafka_client::{kafka_auth_provider, secret_resolver, KafkaRole, KafkaTarget};
#[allow(unused_imports)]
use flexstream::config::pipeline::PipelineConfig;
use flexstream::source::schema_registry::{value_subject, SchemaRegistryClient};
use serde_json::Value;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "schema-diff",
    about = "Diff local .avsc files vs registered Schema Registry schemas for loopback topics"
)]
struct Args {
    /// Path to one pipeline YAML to check. Mutually exclusive with --all.
    #[arg(long, conflicts_with = "all")]
    pipeline: Option<PathBuf>,

    /// Check every pipeline under pipelines/*.yaml.
    #[arg(long, conflicts_with = "pipeline")]
    all: bool,

    /// Directory containing pipeline YAMLs (used with --all).
    #[arg(long, default_value = "pipelines")]
    pipelines_dir: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    // Optional service credentials, passed through to the registered provider so it
    // can discover the schema-registry URL. The generic provider ignores them and
    // reads KAFKA_SCHEMA_REGISTRY_URL instead.
    let username = std::env::var("KAFKA_SVC_USER").ok();
    let password = match std::env::var("KAFKA_SVC_PASSWORD") {
        Ok(p) if !p.is_empty() => Some(p),
        _ => match std::env::var("KAFKA_PASSWORD_SECRET") {
            Ok(secret) => secret_resolver().get_secret(&secret).await.ok(),
            Err(_) => None,
        },
    };

    let pipelines: Vec<PathBuf> = if args.all {
        std::fs::read_dir(&args.pipelines_dir)
            .with_context(|| format!("read_dir {}", args.pipelines_dir.display()))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().map_or(false, |x| x == "yaml" || x == "yml"))
            .collect()
    } else {
        vec![args.pipeline.context("--pipeline or --all is required")?]
    };

    let mut total_loopbacks = 0usize;
    let mut total_mismatches = 0usize;
    let mut total_errors = 0usize;

    for pipeline_path in &pipelines {
        let cfg = match PipelineConfig::from_file(&pipeline_path.to_string_lossy()) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("✗ {}: failed to parse pipeline YAML: {}", pipeline_path.display(), e);
                total_errors += 1;
                continue;
            }
        };

        for lb in &cfg.loopback {
            total_loopbacks += 1;
            let avro_path = match lb.avro_schema_path.as_deref() {
                Some(p) => p,
                None => {
                    // Loopback without an explicit schema uses the auto-generated one — skip.
                    continue;
                }
            };

            let result = check_loopback(
                pipeline_path,
                &lb.topic_id,
                &lb.topic_name,
                &lb.env,
                username.as_deref(),
                password.as_deref(),
                avro_path,
            )
            .await;

            match result {
                Ok(Verdict::Match) => {
                    println!(
                        "✓ {} → {}: schemas match",
                        pipeline_path.file_name().unwrap().to_string_lossy(),
                        lb.topic_name
                    );
                }
                Ok(Verdict::Mismatch(diffs)) => {
                    total_mismatches += 1;
                    println!(
                        "✗ {} → {}: {} field mismatch(es)",
                        pipeline_path.file_name().unwrap().to_string_lossy(),
                        lb.topic_name,
                        diffs.len()
                    );
                    for d in diffs {
                        println!("    {}: local={} registry={}", d.name, d.local, d.registry);
                    }
                }
                Err(e) => {
                    total_errors += 1;
                    println!(
                        "! {} → {}: error checking schema: {}",
                        pipeline_path.file_name().unwrap().to_string_lossy(),
                        lb.topic_name,
                        e
                    );
                }
            }
        }
    }

    println!();
    println!(
        "Summary: {} loopback(s) checked, {} mismatch(es), {} error(s)",
        total_loopbacks, total_mismatches, total_errors
    );

    if total_mismatches > 0 || total_errors > 0 {
        std::process::exit(1);
    }
    Ok(())
}

enum Verdict {
    Match,
    Mismatch(Vec<FieldDiff>),
}

struct FieldDiff {
    name: String,
    local: String,
    registry: String,
}

async fn check_loopback(
    pipeline_path: &Path,
    topic_id: &str,
    topic_name: &str,
    env: &str,
    username: Option<&str>,
    password: Option<&str>,
    avro_schema_rel_path: &str,
) -> Result<Verdict> {
    // Resolve local .avsc path. Pipelines reference schemas via either:
    //   1. A repo-relative path: "pipelines/schemas/foo-sink.avsc"
    //   2. The in-container absolute path: "/etc/flexstream/schemas/foo-sink.avsc"
    // For (2), the local equivalent is "pipelines/schemas/foo-sink.avsc".
    let repo_root = pipeline_path
        .parent()
        .and_then(|p| p.parent())
        .unwrap_or(Path::new("."));
    let local_avsc_path = if let Some(rest) = avro_schema_rel_path.strip_prefix("/etc/flexstream/") {
        repo_root.join("pipelines").join(rest)
    } else if Path::new(avro_schema_rel_path).is_absolute() {
        PathBuf::from(avro_schema_rel_path)
    } else {
        repo_root.join(avro_schema_rel_path)
    };

    let local_text = std::fs::read_to_string(&local_avsc_path)
        .with_context(|| format!("read local avsc {}", local_avsc_path.display()))?;
    let local_json: Value =
        serde_json::from_str(&local_text).context("parse local avsc as JSON")?;
    // Validate it's a parseable Avro schema (catches malformed local files early).
    AvroSchema::parse_str(&local_text).context("parse local avsc as Avro")?;

    // Resolve the schema-registry URL via the registered provider.
    let target = KafkaTarget {
        role: Some(KafkaRole::Loopback),
        env: env.to_string(),
        stream_id: Some(topic_id.to_string()),
        topic: Some(topic_name.to_string()),
        username: username.map(|s| s.to_string()),
        password: password.map(|s| s.to_string()),
    };
    let conn = kafka_auth_provider().resolve(&target).await?;
    let registry_url = conn
        .schema_registry_url
        .as_deref()
        .context("no schema-registry URL available; register a KafkaAuthProvider or set KAFKA_SCHEMA_REGISTRY_URL")?;

    let client = SchemaRegistryClient::new(registry_url)?;
    let subject = value_subject(topic_id);
    let cached = client
        .get_latest_schema(&subject)
        .await
        .with_context(|| format!("fetch registry schema for subject {}", subject))?;
    let registry_json: Value =
        serde_json::from_str(&cached.schema_json).context("parse registry schema as JSON")?;

    let diffs = diff_record_fields(&local_json, &registry_json);
    if diffs.is_empty() {
        Ok(Verdict::Match)
    } else {
        Ok(Verdict::Mismatch(diffs))
    }
}

/// Diff the `fields` of two Avro record schemas. Reports mismatches for:
/// - Type differences for fields present in both (compared as normalized JSON,
///   so `["null", "long"]` differs from `["long", "null"]` — union variant
///   order is significant in Avro).
/// - Fields present in only one side.
/// - **Field POSITION differences** even when names+types all match. This is
///   critical because Avro encoding is positional: the encoder writes fields
///   in local-schema order, and the decoder reads them in registry-schema
///   order. If the orders differ, every field after the first re-ordering
///   ends up at the wrong wire position and decoding silently corrupts.
fn diff_record_fields(local: &Value, registry: &Value) -> Vec<FieldDiff> {
    let local_list = field_list(local);
    let registry_list = field_list(registry);
    let local_map: std::collections::HashMap<&str, &Value> =
        local_list.iter().map(|(n, t)| (n.as_str(), t)).collect();
    let registry_map: std::collections::HashMap<&str, &Value> =
        registry_list.iter().map(|(n, t)| (n.as_str(), t)).collect();
    let mut diffs = Vec::new();

    // Type mismatches and fields-in-local-only.
    for (name, local_type) in &local_list {
        if let Some(reg_type) = registry_map.get(name.as_str()) {
            if normalize(local_type) != normalize(reg_type) {
                diffs.push(FieldDiff {
                    name: name.clone(),
                    local: local_type.to_string(),
                    registry: reg_type.to_string(),
                });
            }
        } else {
            diffs.push(FieldDiff {
                name: name.clone(),
                local: local_type.to_string(),
                registry: "<missing in registry>".to_string(),
            });
        }
    }
    // Fields-in-registry-only.
    for (name, reg_type) in &registry_list {
        if !local_map.contains_key(name.as_str()) {
            diffs.push(FieldDiff {
                name: name.clone(),
                local: "<missing in local avsc>".to_string(),
                registry: reg_type.to_string(),
            });
        }
    }
    // Field position mismatches. Only report fields that exist in both
    // schemas (positional drift is what matters for encoding correctness).
    for (local_pos, (name, _)) in local_list.iter().enumerate() {
        if let Some(reg_pos) = registry_list.iter().position(|(n, _)| n == name) {
            if local_pos != reg_pos {
                diffs.push(FieldDiff {
                    name: name.clone(),
                    local: format!("position {}", local_pos),
                    registry: format!("position {}", reg_pos),
                });
            }
        }
    }
    diffs.sort_by(|a, b| a.name.cmp(&b.name));
    diffs
}

/// Return the schema's fields as an ordered list of (name, type).
/// Used for both presence/type diffs AND positional ordering diffs.
fn field_list(schema: &Value) -> Vec<(String, Value)> {
    let mut v = Vec::new();
    if let Some(fields) = schema.get("fields").and_then(|f| f.as_array()) {
        for f in fields {
            if let (Some(name), Some(ty)) = (
                f.get("name").and_then(|n| n.as_str()),
                f.get("type"),
            ) {
                v.push((name.to_string(), ty.clone()));
            }
        }
    }
    v
}

/// Normalize a type JSON for comparison: serialize back to a canonical compact string.
fn normalize(v: &Value) -> String {
    serde_json::to_string(v).unwrap_or_default()
}
