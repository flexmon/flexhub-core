//! Producer config builder — merges KafkaConnectionConfig + KafkaProducerConfig.

use rdkafka::config::ClientConfig;
use tracing::info;
use crate::config::{KafkaConnectionConfig, KafkaProducerConfig};

/// Build an rdkafka `ClientConfig` for a producer by merging the two config levels.
pub fn build_producer_config(
    conn: &KafkaConnectionConfig,
    producer: &KafkaProducerConfig,
) -> ClientConfig {
    let mut cfg = ClientConfig::new();

    // ── Level 1: connection-wide ──────────────────────────────────────────
    cfg.set("bootstrap.servers", &conn.bootstrap_servers)
       .set("security.protocol", &conn.security_protocol);

    if let Some(ref mech) = conn.sasl_mechanism {
        cfg.set("sasl.mechanism", mech);
        if mech == "OAUTHBEARER" {
            cfg.set("sasl.oauthbearer.method", &conn.oauthbearer_method)
               .set("sasl.oauthbearer.config", "scope=all");
        }
    }

    cfg.set(
        "enable.ssl.certificate.verification",
        if conn.tls_verify { "true" } else { "false" },
    );

    for (k, v) in &conn.extra {
        cfg.set(k, v);
    }

    // ── Level 2: producer-specific ────────────────────────────────────────
    let buffer_kb = producer.buffer_memory_bytes / 1024;

    cfg.set("acks", &producer.acks)
       .set("compression.type", &producer.compression)
       .set("batch.size", &producer.batch_size_bytes.to_string())
       .set("linger.ms", &producer.linger_ms.to_string())
       .set("max.in.flight.requests.per.connection", &producer.max_in_flight.to_string())
       .set("queue.buffering.max.kbytes", &buffer_kb.to_string())
       .set("queue.buffering.max.messages", &producer.queue_max_messages.to_string());

    for (k, v) in &producer.extra {
        cfg.set(k, v);
    }

    info!(
        servers = %conn.bootstrap_servers,
        tls_verify = conn.tls_verify,
        compression = %producer.compression,
        "Kafka producer config built"
    );

    cfg
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{KafkaConnectionConfig, KafkaProducerConfig};

    fn base_conn() -> KafkaConnectionConfig {
        KafkaConnectionConfig {
            bootstrap_servers: "broker:9092".into(),
            ..Default::default()
        }
    }

    #[test]
    fn sets_bootstrap_and_compression() {
        let cfg = build_producer_config(&base_conn(), &KafkaProducerConfig::default());
        assert_eq!(cfg.get("bootstrap.servers"), Some("broker:9092"));
        assert_eq!(cfg.get("compression.type"), Some("lz4"));
    }

    #[test]
    fn acks_and_linger_are_set() {
        let cfg = build_producer_config(&base_conn(), &KafkaProducerConfig::default());
        assert_eq!(cfg.get("acks"), Some("1"));
        assert_eq!(cfg.get("linger.ms"), Some("1000"));
    }

    #[test]
    fn buffer_memory_converted_to_kb() {
        let producer = KafkaProducerConfig {
            buffer_memory_bytes: 2_048_000, // 2000 KB
            ..Default::default()
        };
        let cfg = build_producer_config(&base_conn(), &producer);
        assert_eq!(cfg.get("queue.buffering.max.kbytes"), Some("2000"));
    }

    #[test]
    fn tls_verify_propagates() {
        let mut conn = base_conn();
        conn.tls_verify = false;
        let cfg = build_producer_config(&conn, &KafkaProducerConfig::default());
        assert_eq!(cfg.get("enable.ssl.certificate.verification"), Some("false"));
    }

    #[test]
    fn producer_extra_passthrough() {
        let mut producer = KafkaProducerConfig::default();
        producer.extra.insert("message.timeout.ms".into(), "5000".into());
        let cfg = build_producer_config(&base_conn(), &producer);
        assert_eq!(cfg.get("message.timeout.ms"), Some("5000"));
    }

    #[test]
    fn custom_compression() {
        let producer = KafkaProducerConfig {
            compression: "snappy".into(),
            ..Default::default()
        };
        let cfg = build_producer_config(&base_conn(), &producer);
        assert_eq!(cfg.get("compression.type"), Some("snappy"));
    }
}
