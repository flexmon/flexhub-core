//! Two-level Kafka configuration model.
//!
//! Level 1 — KafkaConnectionConfig: shared base applied to every client
//!   (bootstrap servers, security protocol, TLS, auth mechanism).
//!
//! Level 2 — KafkaConsumerConfig / KafkaProducerConfig: role-specific keys
//!   layered on top of the connection base.
//!
//! Both levels support an `extra` HashMap for native Kafka property passthrough.
//! Adding a new Kafka setting requires no code change — just insert the key:
//!   config.extra.insert("kafka.consumer.group.instance.id".into(), pod_name);

use std::collections::HashMap;

/// Shared connection settings applied to every Kafka client (consumer and producer).
#[derive(Debug, Clone)]
pub struct KafkaConnectionConfig {
    /// Comma-separated `host:port` list.
    pub bootstrap_servers: String,

    /// Security protocol. Defaults to `"SASL_SSL"`.
    pub security_protocol: String,

    /// SASL mechanism. `None` for unauthenticated plaintext.
    pub sasl_mechanism: Option<String>,

    /// OAUTHBEARER sub-mechanism (`"default"` = callback, `"oidc"` = built-in).
    /// Only used when `sasl_mechanism == Some("OAUTHBEARER")`.
    pub oauthbearer_method: String,

    /// Verify the broker's TLS certificate. `true` by default.
    /// Set to `false` only when the broker uses a self-signed cert and you
    /// cannot install the CA — this is an explicit, per-deployment opt-out.
    pub tls_verify: bool,

    /// Passthrough: any native librdkafka property not modelled above.
    /// Keys are exact librdkafka property names (e.g. `"socket.timeout.ms"`).
    pub extra: HashMap<String, String>,
}

impl Default for KafkaConnectionConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: String::new(),
            security_protocol: "SASL_SSL".into(),
            sasl_mechanism: Some("OAUTHBEARER".into()),
            oauthbearer_method: "default".into(),
            tls_verify: true,
            extra: HashMap::new(),
        }
    }
}

/// High-throughput fetch tuning parameters for Kafka consumers.
#[derive(Debug, Clone)]
pub struct KafkaTuningConfig {
    pub fetch_min_bytes: u64,
    pub fetch_max_bytes: u64,
    pub max_partition_fetch_bytes: u64,
    pub fetch_wait_max_ms: u64,
    pub queued_min_messages: u64,
    pub queued_max_messages_kbytes: u64,
}

impl Default for KafkaTuningConfig {
    fn default() -> Self {
        Self {
            fetch_min_bytes:              1_048_576,   // 1 MiB
            fetch_max_bytes:              52_428_800,  // 50 MiB
            max_partition_fetch_bytes:    10_485_760,  // 10 MiB
            fetch_wait_max_ms:            500,
            queued_min_messages:          10_000,
            queued_max_messages_kbytes:   1_048_576,   // 1 GiB
        }
    }
}

/// Consumer-specific configuration layered on top of KafkaConnectionConfig.
#[derive(Debug, Clone)]
pub struct KafkaConsumerConfig {
    pub group_id: String,

    /// `"earliest"` or `"latest"`.
    pub auto_offset_reset: String,

    pub tuning: KafkaTuningConfig,

    /// Passthrough: consumer-only librdkafka properties.
    pub extra: HashMap<String, String>,
}

impl Default for KafkaConsumerConfig {
    fn default() -> Self {
        Self {
            group_id: String::new(),
            auto_offset_reset: "latest".into(),
            tuning: KafkaTuningConfig::default(),
            extra: HashMap::new(),
        }
    }
}

/// Producer-specific configuration layered on top of KafkaConnectionConfig.
#[derive(Debug, Clone)]
pub struct KafkaProducerConfig {
    pub compression: String,
    pub batch_size_bytes: u64,
    pub linger_ms: u64,
    pub acks: String,
    pub max_in_flight: u64,
    /// Total producer buffer in bytes (converted to KB for librdkafka).
    pub buffer_memory_bytes: u64,
    pub queue_max_messages: u64,

    /// Passthrough: producer-only librdkafka properties.
    pub extra: HashMap<String, String>,
}

impl Default for KafkaProducerConfig {
    fn default() -> Self {
        Self {
            compression:          "lz4".into(),
            batch_size_bytes:     1_000_000,
            linger_ms:            1_000,
            acks:                 "1".into(),
            max_in_flight:        100,
            buffer_memory_bytes:  1_000_000_000,
            queue_max_messages:   5_000_000,
            extra:                HashMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_default_tls_on() {
        let cfg = KafkaConnectionConfig::default();
        assert!(cfg.tls_verify, "TLS verification must be on by default");
    }

    #[test]
    fn connection_default_protocol_and_mechanism() {
        let cfg = KafkaConnectionConfig::default();
        assert_eq!(cfg.security_protocol, "SASL_SSL");
        assert_eq!(cfg.sasl_mechanism.as_deref(), Some("OAUTHBEARER"));
        assert_eq!(cfg.oauthbearer_method, "default");
    }

    #[test]
    fn connection_extra_is_empty_by_default() {
        let cfg = KafkaConnectionConfig::default();
        assert!(cfg.extra.is_empty());
    }

    #[test]
    fn consumer_default_offset_reset_is_latest() {
        let cfg = KafkaConsumerConfig::default();
        assert_eq!(cfg.auto_offset_reset, "latest");
    }

    #[test]
    fn tuning_default_values_are_nonzero() {
        let t = KafkaTuningConfig::default();
        assert!(t.fetch_min_bytes > 0);
        assert!(t.fetch_max_bytes > t.fetch_min_bytes);
        assert!(t.queued_min_messages > 0);
    }

    #[test]
    fn producer_default_compression_is_lz4() {
        let cfg = KafkaProducerConfig::default();
        assert_eq!(cfg.compression, "lz4");
        assert_eq!(cfg.acks, "1");
    }

    #[test]
    fn extra_passthrough_roundtrip() {
        let mut cfg = KafkaConnectionConfig::default();
        cfg.extra.insert("socket.timeout.ms".into(), "30000".into());
        assert_eq!(cfg.extra.get("socket.timeout.ms").map(|s| s.as_str()), Some("30000"));
    }
}
