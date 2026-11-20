//! Sample the tail of a Kafka topic and report per-bsid inter-arrival intervals.
//!
//! Connection details (bootstrap servers, auth, schema registry) are resolved
//! through the registered [`flexstream_kafka_client::KafkaAuthProvider`]. With no
//! provider registered, set the `KAFKA_*` environment variables (see the generic
//! provider docs) to point at your broker.
//!
//! Usage:
//!   KAFKA_SVC_USER=... KAFKA_SVC_PASSWORD=... \
//!   cargo run --bin kafka-sample -- \
//!     --topic-id da6b583a3e390c36660824cfdd9d808e9e6bf11283f737e3c14dae1d6bb76846 \
//!     --schema pipelines/schemas/rlmac-decoder-carrier-source.avsc \
//!     --env PROD \
//!     --duration-secs 300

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
#[command(name = "kafka-sample", about = "Sample Kafka messages and report per-bsid inter-arrival intervals")]
struct Args {
    #[arg(long)]
    topic_id: String,

    /// Collect for this many seconds (overrides --count when set)
    #[arg(long)]
    duration_secs: Option<u64>,

    /// Number of recent messages to sample (used when --duration-secs is not set)
    #[arg(long, default_value = "30")]
    count: usize,

    /// How many messages from tail to rewind (used when --duration-secs is not set)
    #[arg(long, default_value = "100")]
    tail: i64,

    /// Path to the Avro schema file for decoding carrier_header
    #[arg(long, default_value = "pipelines/schemas/rlmac-decoder-carrier-source.avsc")]
    schema: String,

    /// Opaque environment string passed through to the registered KafkaAuthProvider.
    #[arg(long, default_value = "PROD")]
    env: String,

    #[arg(long, default_value = "0")]
    partition: i32,
}

fn extract_bsid(payload: &[u8], schema: &apache_avro::Schema) -> Option<String> {
    // Confluent wire format: magic 0x00 + 4-byte schema_id + avro datum
    if payload.len() < 5 || payload[0] != 0x00 {
        return None;
    }
    let datum = &payload[5..];
    let value = apache_avro::from_avro_datum(schema, &mut &datum[..], None).ok()?;
    if let apache_avro::types::Value::Record(fields) = value {
        for (name, val) in &fields {
            if name == "carrier_header" {
                // carrier_header is a union(null, carrier_header_record)
                let record = match val {
                    apache_avro::types::Value::Union(_, inner) => inner.as_ref(),
                    other => other,
                };
                if let apache_avro::types::Value::Record(ch_fields) = record {
                    for (ch_name, ch_val) in ch_fields {
                        if ch_name == "base_station_id" {
                            let bsid = match ch_val {
                                apache_avro::types::Value::Union(_, inner) => match inner.as_ref() {
                                    apache_avro::types::Value::String(s) => s.clone(),
                                    _ => return None,
                                },
                                apache_avro::types::Value::String(s) => s.clone(),
                                _ => return None,
                            };
                            return Some(bsid);
                        }
                    }
                }
            }
        }
    }
    None
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    let idx = ((sorted.len() as f64 * p) as usize).min(sorted.len() - 1);
    sorted[idx]
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt().with_env_filter("warn").with_target(false).init();

    // ─── Auth ───
    let username = std::env::var("KAFKA_SVC_USER").context("KAFKA_SVC_USER env var required")?;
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

    let schema_json = std::fs::read_to_string(&args.schema)
        .with_context(|| format!("Failed to read schema from {}", args.schema))?;
    let schema = apache_avro::Schema::parse_str(&schema_json)
        .context("Failed to parse Avro schema")?;

    println!("Env: {}  Topic: {}", args.env, args.topic_id);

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
    println!("Bootstrap: {}", conn.bootstrap_servers);
    let oauth = conn.build_context();

    // ─── Build consumer ───
    let mut extra = HashMap::new();
    extra.insert("enable.auto.commit".to_string(), "false".to_string());
    let config = build_consumer_config(
        &conn.connection_config,
        &KafkaConsumerConfig {
            group_id: "kafka-sample-diag".to_string(),
            auto_offset_reset: "latest".to_string(),
            extra,
            ..Default::default()
        },
    );

    let consumer: BaseConsumer<OAuthContext> = config
        .create_with_context(oauth)
        .context("Failed to create Kafka consumer")?;

    let mut tpl = TopicPartitionList::new();
    let offset = if args.duration_secs.is_some() { Offset::End } else { Offset::OffsetTail(args.tail) };
    tpl.add_partition_offset(&args.topic_id, args.partition, offset)?;
    consumer.assign(&tpl)?;

    let deadline = std::time::Instant::now() + Duration::from_secs(args.duration_secs.unwrap_or(60));
    let limit = if args.duration_secs.is_some() { usize::MAX } else { args.count };

    if let Some(secs) = args.duration_secs {
        println!("Collecting from partition {} for {}s...\n", args.partition, secs);
    } else {
        println!("Reading {} messages from partition {} (tail -{})...\n", args.count, args.partition, args.tail);
    }

    // Per-bsid: track last timestamp and accumulate intervals
    let mut bsid_last_ts: HashMap<String, i64> = HashMap::new();
    let mut bsid_intervals: HashMap<String, Vec<f64>> = HashMap::new();
    let mut decode_failures = 0usize;
    let mut total = 0usize;

    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() || total >= limit { break; }

        match consumer.poll(remaining.min(Duration::from_secs(5))) {
            None => continue,
            Some(Err(e)) => { eprintln!("Poll error: {}", e); break; }
            Some(Ok(msg)) => {
                let ts_ms = match msg.timestamp() {
                    rdkafka::message::Timestamp::CreateTime(t) => t,
                    _ => continue,
                };
                total += 1;

                let bsid = msg.payload()
                    .and_then(|p| extract_bsid(p, &schema))
                    .unwrap_or_else(|| { decode_failures += 1; "<unknown>".to_string() });

                if let Some(&prev_ts) = bsid_last_ts.get(&bsid) {
                    let delta_s = (ts_ms - prev_ts) as f64 / 1000.0;
                    if delta_s > 0.0 {
                        bsid_intervals.entry(bsid.clone()).or_default().push(delta_s);
                    }
                }
                bsid_last_ts.insert(bsid, ts_ms);
            }
        }
    }

    println!("Total messages: {}  Decode failures: {}", total, decode_failures);

    if bsid_intervals.is_empty() {
        println!("No intervals recorded (need at least 2 messages per bsid).");
        return Ok(());
    }

    // Sort bsids for stable output
    let mut bsids: Vec<&String> = bsid_intervals.keys().collect();
    bsids.sort();

    println!("\n{:<30} {:>6} {:>7} {:>7} {:>7} {:>7} {:>7}",
        "bsid", "n", "min(s)", "p50(s)", "p95(s)", "p99(s)", "max(s)");
    println!("{}", "─".repeat(78));

    let mut all_intervals: Vec<f64> = vec![];

    for bsid in &bsids {
        let mut iv = bsid_intervals[*bsid].clone();
        iv.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let n = iv.len();
        let min = iv[0];
        let p50 = percentile(&iv, 0.50);
        let p95 = percentile(&iv, 0.95);
        let p99 = percentile(&iv, 0.99);
        let max = *iv.last().unwrap();
        println!("{:<30} {:>6} {:>7.2} {:>7.2} {:>7.2} {:>7.2} {:>7.2}",
            bsid, n, min, p50, p95, p99, max);
        all_intervals.extend(iv);
    }

    all_intervals.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = all_intervals.len();
    println!("{}", "─".repeat(78));
    println!("{:<30} {:>6} {:>7.2} {:>7.2} {:>7.2} {:>7.2} {:>7.2}",
        "ALL BSIDS", n,
        all_intervals[0],
        percentile(&all_intervals, 0.50),
        percentile(&all_intervals, 0.95),
        percentile(&all_intervals, 0.99),
        *all_intervals.last().unwrap());

    // Histogram of all intervals
    let mut hist: std::collections::BTreeMap<u64, usize> = std::collections::BTreeMap::new();
    for &v in &all_intervals {
        let bucket = (v * 10.0).round() as u64;
        *hist.entry(bucket).or_default() += 1;
    }
    println!("\nHistogram (per-bsid inter-arrival interval):");
    for (bucket, count) in &hist {
        let label = *bucket as f64 / 10.0;
        let bar: String = "#".repeat((*count * 60 / n).max(1));
        println!("  {:5.1}s │ {} ({})", label, bar, count);
    }

    Ok(())
}
