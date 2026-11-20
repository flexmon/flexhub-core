//! Consumer config builder — merges KafkaConnectionConfig + KafkaConsumerConfig.

use rdkafka::config::ClientConfig;
use tracing::info;
use crate::config::{KafkaConnectionConfig, KafkaConsumerConfig};

/// Build an rdkafka `ClientConfig` for a consumer by merging the two config levels.
///
/// Level 1 (connection) is applied first; level 2 (consumer) overlays on top.
/// Both `extra` maps are merged last so callers can override any property.
pub fn build_consumer_config(
    conn: &KafkaConnectionConfig,
    consumer: &KafkaConsumerConfig,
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

    // ── Level 2: consumer-specific ────────────────────────────────────────
    let t = &consumer.tuning;
    cfg.set("group.id", &consumer.group_id)
       .set("auto.offset.reset", &consumer.auto_offset_reset)
       .set("enable.auto.commit", "true")
       .set("auto.commit.interval.ms", "5000")
       .set("enable.auto.offset.store", "true")
       .set("fetch.min.bytes",                &t.fetch_min_bytes.to_string())
       .set("fetch.max.bytes",                &t.fetch_max_bytes.to_string())
       .set("max.partition.fetch.bytes",      &t.max_partition_fetch_bytes.to_string())
       .set("fetch.wait.max.ms",              &t.fetch_wait_max_ms.to_string())
       .set("queued.min.messages",            &t.queued_min_messages.to_string())
       .set("queued.max.messages.kbytes",     &t.queued_max_messages_kbytes.to_string());

    // Static group membership via downward API — reduces rebalance churn on restarts.
    if let Some(id) = std::env::var("KAFKA_GROUP_INSTANCE_ID")
        .or_else(|_| std::env::var("HOSTNAME"))
        .ok()
    {
        cfg.set("group.instance.id", &id);
    }

    for (k, v) in &consumer.extra {
        cfg.set(k, v);
    }

    info!(
        servers = %conn.bootstrap_servers,
        group = %consumer.group_id,
        auto_offset_reset = %consumer.auto_offset_reset,
        tls_verify = conn.tls_verify,
        "Kafka consumer config built"
    );

    cfg
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{KafkaConnectionConfig, KafkaConsumerConfig, KafkaTuningConfig};

    fn base_conn(tls_verify: bool) -> KafkaConnectionConfig {
        KafkaConnectionConfig {
            bootstrap_servers: "broker:9092".into(),
            tls_verify,
            ..Default::default()
        }
    }

    #[test]
    fn sets_bootstrap_and_group() {
        let conn = base_conn(true);
        let mut consumer = KafkaConsumerConfig::default();
        consumer.group_id = "my-group".into();
        let cfg = build_consumer_config(&conn, &consumer);
        assert_eq!(cfg.get("bootstrap.servers"), Some("broker:9092"));
        assert_eq!(cfg.get("group.id"), Some("my-group"));
    }

    #[test]
    fn tls_verify_true_sets_flag() {
        let cfg = build_consumer_config(&base_conn(true), &KafkaConsumerConfig::default());
        assert_eq!(cfg.get("enable.ssl.certificate.verification"), Some("true"));
    }

    #[test]
    fn tls_verify_false_sets_flag() {
        let cfg = build_consumer_config(&base_conn(false), &KafkaConsumerConfig::default());
        assert_eq!(cfg.get("enable.ssl.certificate.verification"), Some("false"));
    }

    #[test]
    fn auto_offset_reset_earliest() {
        let consumer = KafkaConsumerConfig {
            auto_offset_reset: "earliest".into(),
            ..Default::default()
        };
        let cfg = build_consumer_config(&base_conn(true), &consumer);
        assert_eq!(cfg.get("auto.offset.reset"), Some("earliest"));
    }

    #[test]
    fn sasl_mechanism_and_method_are_set() {
        let cfg = build_consumer_config(&base_conn(true), &KafkaConsumerConfig::default());
        assert_eq!(cfg.get("sasl.mechanism"), Some("OAUTHBEARER"));
        assert_eq!(cfg.get("sasl.oauthbearer.method"), Some("default"));
    }

    #[test]
    fn tuning_values_reach_config() {
        let consumer = KafkaConsumerConfig {
            tuning: KafkaTuningConfig {
                fetch_min_bytes: 12345,
                ..Default::default()
            },
            ..Default::default()
        };
        let cfg = build_consumer_config(&base_conn(true), &consumer);
        assert_eq!(cfg.get("fetch.min.bytes"), Some("12345"));
    }

    #[test]
    fn consumer_extra_passthrough() {
        let mut consumer = KafkaConsumerConfig::default();
        consumer.extra.insert("session.timeout.ms".into(), "45000".into());
        let cfg = build_consumer_config(&base_conn(true), &consumer);
        assert_eq!(cfg.get("session.timeout.ms"), Some("45000"));
    }

    #[test]
    fn connection_extra_passthrough() {
        let mut conn = base_conn(true);
        conn.extra.insert("socket.keepalive.enable".into(), "true".into());
        let cfg = build_consumer_config(&conn, &KafkaConsumerConfig::default());
        assert_eq!(cfg.get("socket.keepalive.enable"), Some("true"));
    }

    #[test]
    fn consumer_extra_overrides_connection_extra() {
        let mut conn = base_conn(true);
        conn.extra.insert("debug".into(), "broker".into());
        let mut consumer = KafkaConsumerConfig::default();
        consumer.extra.insert("debug".into(), "fetch".into());
        let cfg = build_consumer_config(&conn, &consumer);
        assert_eq!(cfg.get("debug"), Some("fetch"));
    }

    #[test]
    fn no_sasl_when_mechanism_is_none() {
        let conn = KafkaConnectionConfig {
            bootstrap_servers: "broker:9092".into(),
            sasl_mechanism: None,
            security_protocol: "PLAINTEXT".into(),
            ..Default::default()
        };
        let cfg = build_consumer_config(&conn, &KafkaConsumerConfig::default());
        assert_eq!(cfg.get("security.protocol"), Some("PLAINTEXT"));
        assert_eq!(cfg.get("sasl.mechanism"), None);
    }
}
