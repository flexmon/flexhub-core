//! Schema verification consumer for multi-producer Kafka topics.
//!
//! Consumes from `latest` offset, decodes each message's Confluent wire header
//! to extract schema_id, decodes the Avro payload to extract the `source` field,
//! then reports per-source schema consistency.
//!
//! Connection details (bootstrap servers, auth, schema registry) are resolved
//! through the registered [`flexstream_kafka_client::KafkaAuthProvider`]. With no
//! provider registered, set the `KAFKA_*` environment variables (see the generic
//! provider docs) to point at your broker.
//!
//! Usage:
//!   KAFKA_SVC_USER=your-service-account \
//!   SCHEMA_PATH=schemas/mmlb-rl-metrics-sink.avsc \
//!   cargo run --bin kafka-schema-verify -- \
//!     --topic-id 806f7f045319e85536b83f6e0f057ea9029e47b22dff1674bac9294f6c104e71 \
//!     --expected-schema-id 2404 \
//!     --duration-secs 120 \
//!     --env PROD

use anyhow::{Context, Result};
use clap::Parser;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::TopicPartitionList;
use rdkafka::Offset;
use flexstream_kafka_client::{
    build_consumer_config, kafka_auth_provider, secret_resolver, KafkaConsumerConfig, KafkaRole,
    KafkaTarget, OAuthContext,
};
use std::collections::HashMap;
use std::time::Duration;

#[derive(Parser)]
#[command(
    name = "kafka-schema-verify",
    about = "Verify that all producers on a multi-producer topic use the same Avro schema"
)]
struct Args {
    /// Topic ID (the identifier used as the Kafka topic name)
    #[arg(long)]
    topic_id: String,

    /// Expected Confluent Schema Registry schema_id (all messages should match)
    #[arg(long)]
    expected_schema_id: u32,

    /// How long to collect messages (seconds)
    #[arg(long, default_value = "120")]
    duration_secs: u64,

    /// Opaque environment string passed through to the registered KafkaAuthProvider.
    #[arg(long, default_value = "PROD")]
    env: String,

    /// Path to Avro schema for decoding (to extract `source` field)
    #[arg(long, default_value = "")]
    schema_path: String,

    /// Number of partitions to consume (assign 0..N-1 from End offset)
    #[arg(long, default_value = "1")]
    partitions: i32,
}

#[derive(Default)]
struct SourceStats {
    correct_schema: u64,
    wrong_schema: u64,
    no_confluent_prefix: u64,
    decode_ok: u64,
    decode_err: u64,
    schema_ids_seen: HashMap<u32, u64>,
    last_offset: i64,
}

fn extract_source(payload: &[u8], schema: &apache_avro::Schema) -> Option<String> {
    if payload.len() < 5 || payload[0] != 0x00 {
        return Some("<no-confluent-prefix>".to_string());
    }
    let datum = &payload[5..];
    let value = apache_avro::from_avro_datum(schema, &mut &datum[..], None).ok()?;
    if let apache_avro::types::Value::Record(fields) = value {
        for (name, val) in &fields {
            if name == "source" {
                return Some(match val {
                    apache_avro::types::Value::Union(_, inner) => match inner.as_ref() {
                        apache_avro::types::Value::String(s) => s.clone(),
                        apache_avro::types::Value::Null => "<null-source>".to_string(),
                        _ => "<non-string-source>".to_string(),
                    },
                    apache_avro::types::Value::String(s) => s.clone(),
                    apache_avro::types::Value::Null => "<null-source>".to_string(),
                    _ => "<non-string-source>".to_string(),
                });
            }
        }
    }
    None
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt().with_env_filter("warn").with_target(false).init();

    // ─── Credentials ───
    let username = std::env::var("KAFKA_SVC_USER")
        .context("KAFKA_SVC_USER env var required")?;
    let password = std::env::var("KAFKA_SVC_PASSWORD").unwrap_or_default();

    // Resolve password via the secret resolver if not set directly.
    let password = if password.is_empty() {
        let secret_name = std::env::var("KAFKA_PASSWORD_SECRET")
            .context("KAFKA_PASSWORD_SECRET env var required when KAFKA_SVC_PASSWORD is unset")?;
        eprintln!("Fetching password from secret: {}", secret_name);
        secret_resolver().get_secret(&secret_name).await?
    } else {
        password
    };

    // ─── Avro schema ───
    let schema_path = if args.schema_path.is_empty() {
        std::env::var("SCHEMA_PATH").unwrap_or_else(|_| "schemas/mmlb-rl-metrics-sink.avsc".to_string())
    } else {
        args.schema_path.clone()
    };
    let schema_json = std::fs::read_to_string(&schema_path)
        .with_context(|| format!("Cannot read schema from: {}", schema_path))?;
    let schema = apache_avro::Schema::parse_str(&schema_json)
        .context("Failed to parse Avro schema")?;

    // ─── Resolve the connection via the registered provider ───
    let target = KafkaTarget {
        role: Some(KafkaRole::Source),
        env: args.env.clone(),
        stream_id: Some(args.topic_id.clone()),
        topic: None,
        username: Some(username),
        password: Some(password),
    };
    let mut conn = kafka_auth_provider().resolve(&target).await?;

    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║          FlexStream Schema Verification Consumer             ║");
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!("  Topic:           {}", &args.topic_id[..16]);
    println!("  Expected schema: {}", args.expected_schema_id);
    println!("  Duration:        {}s", args.duration_secs);
    println!("  Schema file:     {}", schema_path);
    println!();
    println!("  Bootstrap servers: {}", conn.bootstrap_servers);

    let oauth = conn.build_context();

    // ─── Build consumer ───
    let mut extra = HashMap::new();
    extra.insert("enable.auto.commit".to_string(), "false".to_string());
    let config = build_consumer_config(
        &conn.connection_config,
        &KafkaConsumerConfig {
            group_id: "kafka-schema-verify-diag".to_string(),
            auto_offset_reset: "latest".to_string(),
            extra,
            ..Default::default()
        },
    );

    let consumer: BaseConsumer<OAuthContext> = config
        .create_with_context(oauth)
        .context("Failed to create Kafka consumer")?;

    // Assign partitions directly from End (latest) — avoids fetch_metadata broker TCP requirement
    let mut tpl = TopicPartitionList::new();
    for p in 0..args.partitions {
        tpl.add_partition_offset(&args.topic_id, p, Offset::End)?;
    }
    consumer.assign(&tpl)?;

    println!("  Partitions: {} (use --partitions N to cover more)", args.partitions);
    println!("\n  Consuming from LATEST for {}s — waiting for messages from all sources...\n", args.duration_secs);

    // ─── Collect ───
    let deadline = std::time::Instant::now() + Duration::from_secs(args.duration_secs);
    let mut per_source: HashMap<String, SourceStats> = HashMap::new();
    let mut total = 0u64;
    let mut unknown_source = 0u64;

    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() { break; }

        match consumer.poll(remaining.min(Duration::from_secs(2))) {
            None => continue,
            Some(Err(e)) => { eprintln!("Poll error: {}", e); continue; }
            Some(Ok(msg)) => {
                total += 1;
                let offset = msg.offset();

                let payload = match msg.payload() {
                    Some(p) => p,
                    None => continue,
                };

                // Extract schema_id from Confluent wire header
                let (schema_id, has_prefix) = if payload.len() >= 5 && payload[0] == 0x00 {
                    let id = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
                    (id, true)
                } else {
                    (0, false)
                };

                // Decode source field
                let source = extract_source(payload, &schema)
                    .unwrap_or_else(|| { unknown_source += 1; "<decode-failed>".to_string() });

                // Update per-source stats
                let stats = per_source.entry(source.clone()).or_default();
                stats.last_offset = offset;
                *stats.schema_ids_seen.entry(schema_id).or_default() += 1;

                if !has_prefix {
                    stats.no_confluent_prefix += 1;
                } else if schema_id == args.expected_schema_id {
                    stats.correct_schema += 1;
                    stats.decode_ok += 1;
                } else {
                    stats.wrong_schema += 1;
                }

                // Live progress every 100 messages
                if total % 100 == 0 {
                    print!("\r  [{:>5}s] {} messages consumed, {} sources seen",
                        args.duration_secs - remaining.as_secs(),
                        total,
                        per_source.len()
                    );
                }
            }
        }
    }

    // ─── Report ───
    println!("\n\n══════════════════════════════════════════════════════════════════");
    println!("  SCHEMA VERIFICATION REPORT  (expected schema_id={})", args.expected_schema_id);
    println!("══════════════════════════════════════════════════════════════════");
    println!("  Total messages consumed: {}", total);
    println!("  Unknown source (decode fail): {}", unknown_source);
    println!();

    if per_source.is_empty() {
        println!("  ⚠️  No messages received — topic may be idle or consumer lag too high.");
        return Ok(());
    }

    let mut sources: Vec<&String> = per_source.keys().collect();
    sources.sort();

    // Header
    println!("  {:<45} {:>8}  {:>8}  {:>8}  {:>12}  {}",
        "source", "✅ ok", "❌ wrong", "⚠️  no-pfx", "last offset", "schema_ids seen");
    println!("  {}", "─".repeat(115));

    let mut all_ok = true;
    for source in &sources {
        let s = &per_source[*source];
        let total_src = s.correct_schema + s.wrong_schema + s.no_confluent_prefix;
        let status = if s.wrong_schema > 0 || s.no_confluent_prefix > total_src / 10 {
            all_ok = false;
            "❌"
        } else {
            "✅"
        };

        let schema_ids: Vec<String> = {
            let mut ids: Vec<(u32, u64)> = s.schema_ids_seen.iter().map(|(&id, &cnt)| (id, cnt)).collect();
            ids.sort_by_key(|&(id, _)| id);
            ids.iter().map(|(id, cnt)| format!("{}(×{})", id, cnt)).collect()
        };

        println!("  {} {:<43} {:>8}  {:>8}  {:>8}  {:>12}  {}",
            status,
            source,
            s.correct_schema,
            s.wrong_schema,
            s.no_confluent_prefix,
            s.last_offset,
            schema_ids.join(", ")
        );
    }

    println!("  {}", "─".repeat(115));
    println!();
    if all_ok {
        println!("  ✅ ALL SOURCES using schema_id={} — schema consistent across all producers.",
            args.expected_schema_id);
    } else {
        println!("  ❌ SCHEMA MISMATCH DETECTED — some sources are NOT using schema_id={}.",
            args.expected_schema_id);
        println!("     Check the '❌ wrong' column and 'schema_ids seen' for the bad producers.");
    }
    println!();

    Ok(())
}
