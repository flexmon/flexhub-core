//! Diagnostic tool: connect to a Kafka topic and dump raw bytes
//! at a specific offset for debugging deserialization errors.
//!
//! Connection details (bootstrap servers, auth, schema registry) are resolved
//! through the registered [`flexstream_kafka_client::KafkaAuthProvider`]. With no
//! provider registered, set the `KAFKA_*` environment variables (see the generic
//! provider docs) to point at your broker.
//!
//! Usage:
//!   KAFKA_SVC_USER=... KAFKA_SVC_PASSWORD=... \
//!   cargo run --bin kafka-inspect -- \
//!     --topic-id <topic> \
//!     --offset 1210860831 \
//!     --partition 0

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
#[command(name = "kafka-inspect", about = "Dump raw Kafka record bytes at a given offset")]
struct Args {
    /// Topic ID (the identifier used as the Kafka topic name)
    #[arg(long)]
    topic_id: String,

    /// Partition to read from
    #[arg(long, default_value = "0")]
    partition: i32,

    /// Offset to seek to
    #[arg(long)]
    offset: i64,

    /// Number of records to read starting from the offset
    #[arg(long, default_value = "1")]
    count: usize,

    /// Opaque environment string passed through to the registered KafkaAuthProvider.
    #[arg(long, default_value = "PROD")]
    env: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .with_target(false)
        .init();

    // ─── Auth ───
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
    println!("Bootstrap servers: {}", conn.bootstrap_servers);
    let oauth = conn.build_context();

    // ─── Build consumer ───
    let mut extra = HashMap::new();
    extra.insert("enable.auto.commit".to_string(), "false".to_string());
    let config = build_consumer_config(
        &conn.connection_config,
        &KafkaConsumerConfig {
            group_id: "kafka-inspect-diag".to_string(),
            auto_offset_reset: "earliest".to_string(),
            extra,
            ..Default::default()
        },
    );

    let consumer: BaseConsumer<OAuthContext> = config
        .create_with_context(oauth)
        .context("Failed to create Kafka consumer")?;

    // ─── Seek to specific offset ───
    let topic = &args.topic_id;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, args.partition, Offset::Offset(args.offset))
        .context("Failed to set partition offset")?;
    consumer.assign(&tpl).context("Failed to assign partitions")?;

    println!("\n=== Seeking to topic={} partition={} offset={} ===\n", topic, args.partition, args.offset);

    // ─── Read records ───
    let mut read = 0;
    let max_wait = Duration::from_secs(30);

    while read < args.count {
        match consumer.poll(max_wait) {
            None => {
                println!("No message received within timeout");
                break;
            }
            Some(Err(e)) => {
                println!("ERROR polling: {}", e);
                // Still try to continue
                read += 1;
                continue;
            }
            Some(Ok(msg)) => {
                let offset = msg.offset();
                let partition = msg.partition();
                let key = msg.key().map(|k| String::from_utf8_lossy(k).to_string())
                    .unwrap_or_else(|| "<null>".to_string());

                println!("─── Record #{} ───", read + 1);
                println!("  Partition: {}", partition);
                println!("  Offset:    {}", offset);
                println!("  Key:       {}", key);
                println!("  Timestamp: {:?}", msg.timestamp());

                if let Some(payload) = msg.payload() {
                    println!("  Payload:   {} bytes", payload.len());

                    // Dump entire payload as hex (16 bytes per line)
                    println!("  Hex ({} bytes total):", payload.len());
                    for (i, chunk) in payload.chunks(16).enumerate() {
                        let hex: Vec<String> = chunk.iter().map(|b| format!("{:02x}", b)).collect();
                        println!("    {:04x}: {}", i * 16, hex.join(" "));
                    }

                    // Check for Confluent wire format prefix
                    if payload.len() >= 5 && payload[0] == 0x00 {
                        let schema_id = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
                        println!("  Confluent prefix: magic=0x00, schema_id={}", schema_id);
                        println!("  Avro datum starts at byte 5 ({} datum bytes)", payload.len() - 5);

                        // Try to decode with our schema (path overridable via env var SCHEMA_PATH)
                        let schema_path = std::env::var("SCHEMA_PATH")
                            .unwrap_or_else(|_| "schemas/flqs-avro-schema.json".to_string());
                        let schema_path: &str = &schema_path;
                        if let Ok(schema_json) = std::fs::read_to_string(schema_path) {
                            if let Ok(schema) = apache_avro::Schema::parse_str(&schema_json) {
                                let datum_bytes = &payload[5..];
                                match apache_avro::from_avro_datum(&schema, &mut &datum_bytes[..], None) {
                                    Ok(value) => {
                                        if let apache_avro::types::Value::Record(fields) = value {
                                            println!("  ✅ Avro SUCCESS — all fields:");
                                            for (k, v) in &fields {
                                                let display = match v {
                                                    apache_avro::types::Value::Union(_, inner) => format!("{:?}", inner),
                                                    other => format!("{:?}", other),
                                                };
                                                println!("    {}: {}", k, display);
                                            }
                                        } else {
                                            println!("  ✅ Avro decode SUCCESS (not a record)");
                                        }
                                    }
                                    Err(e) => {
                                        println!("  ❌ Avro decode FAILED with flqs schema: {}", e);
                                    }
                                }
                            }
                        }
                    } else {
                        println!("  ⚠️  No Confluent prefix (first byte: 0x{:02x})", payload.get(0).copied().unwrap_or(0));

                        // Try raw Avro decode anyway
                        let schema_path = "schemas/flqs-avro-schema.json";
                        if let Ok(schema_json) = std::fs::read_to_string(schema_path) {
                            if let Ok(schema) = apache_avro::Schema::parse_str(&schema_json) {
                                match apache_avro::from_avro_datum(&schema, &mut &payload[..], None) {
                                    Ok(value) => {
                                        println!("  ✅ Avro decode SUCCESS (raw, no prefix):");
                                        println!("  {:#?}", value);
                                    }
                                    Err(e) => {
                                        println!("  ❌ Avro decode FAILED (raw): {}", e);
                                    }
                                }
                            }
                        }
                    }
                } else {
                    println!("  Payload:   <null>");
                }

                println!();
                read += 1;
            }
        }
    }

    println!("Done. Read {} record(s).", read);
    Ok(())
}
