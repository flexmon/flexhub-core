//! Per-source / per-loopback Kafka client overrides: the `kafka:` block.
//!
//! ```yaml
//! source:
//!   kafka:
//!     tls_verify: true                         # optional; absent = provider decides
//!     connection: { socket.keepalive.enable: true }        # level 1, every client
//!     consumer:   { session.timeout.ms: 45000 }            # level 2, consumers only
//! loopback:
//!   - kafka:
//!       producer: { message.timeout.ms: 5000 }             # level 2, producers only
//! ```
//!
//! Keys are native librdkafka property names, passed through unchanged into the
//! `extra` maps of `flexstream-kafka-client`'s two-level config, so a new Kafka
//! setting needs no code change. The whole block is optional, and an empty
//! block or map is the same as an absent one: a pipeline without it builds
//! exactly the same client config as before.
//!
//! Passthrough is for tuning, not for overriding what the pipeline already
//! decides. [`reserved`] rejects, at load, every key that is owned by the auth
//! provider (broker address, credentials, TLS — including librdkafka aliases and
//! the whole `sasl.*` / `ssl.*` / `security.*` families), by a dedicated pipeline
//! field, by the engine, or by the per-pod default identity.
//!
//! Build clients through `SourceConfig::client_config` and
//! `LoopbackConfig::client_config`, never by calling the builders directly, so
//! the block cannot be skipped at a new build site.

use std::collections::HashMap;

use anyhow::bail;
use serde::{Deserialize, Deserializer, Serialize};

use flexstream_kafka_client::KafkaConnectionConfig;

/// Key families owned by the auth provider. Any key starting with one of these
/// is rejected, which also covers aliases and keys added in future librdkafka
/// releases.
const RESERVED_PREFIXES: &[(&str, &str)] = &[
    ("sasl.", "the auth provider sets the credentials"),
    ("ssl.", "TLS is owned by the auth provider; use `kafka.tls_verify` to turn verification on or off"),
    ("enable.ssl.", "use `kafka.tls_verify`"),
    ("security.", "the auth provider sets the security protocol"),
];

/// Single keys that may not be set through passthrough, with what to use
/// instead. Aliases are listed next to the key they alias.
const RESERVED_KEYS: &[(&str, &str)] = &[
    // Broker address: owned by the auth provider (source/loopback `env`).
    ("bootstrap.servers", "the auth provider sets the broker address"),
    ("metadata.broker.list", "the auth provider sets the broker address (alias of bootstrap.servers)"),
    // Consumer identity.
    ("group.id", "use `consumer_group`"),
    ("group.instance.id", "it is set per pod from KAFKA_GROUP_INSTANCE_ID or HOSTNAME; a value in shared YAML would give every replica the same identity"),
    // Consumer settings with a dedicated source field.
    ("auto.offset.reset", "use `startup_mode`; the restart seek logic depends on it"),
    ("fetch.min.bytes", "use the source field `fetch_min_bytes`"),
    ("fetch.max.bytes", "use the source field `fetch_max_bytes`"),
    ("max.partition.fetch.bytes", "use the source field `max_partition_fetch_bytes`"),
    ("fetch.wait.max.ms", "use the source field `fetch_wait_max_ms`"),
    ("queued.min.messages", "use the source field `queued_min_messages`"),
    ("queued.max.messages.kbytes", "use the source field `queued_max_messages_kbytes`"),
    // Offset commit: managed by the engine; changing it breaks restart resume.
    ("enable.auto.commit", "offset commits are managed by FlexStream"),
    ("auto.commit.interval.ms", "offset commits are managed by FlexStream"),
    ("enable.auto.offset.store", "offset commits are managed by FlexStream"),
    // Producer settings with a dedicated loopback field.
    ("acks", "use the loopback field `acks`"),
    ("request.required.acks", "use the loopback field `acks` (alias of acks)"),
    ("compression.type", "use the loopback field `compression`"),
    ("compression.codec", "use the loopback field `compression` (alias of compression.type)"),
    ("batch.size", "use the loopback field `batch_size`"),
    ("linger.ms", "use the loopback field `linger_ms`"),
    ("queue.buffering.max.ms", "use the loopback field `linger_ms` (alias of linger.ms)"),
    ("max.in.flight.requests.per.connection", "use the loopback field `max_in_flight`"),
    ("max.in.flight", "use the loopback field `max_in_flight` (alias of max.in.flight.requests.per.connection)"),
    ("queue.buffering.max.kbytes", "use the loopback field `buffer_memory_bytes`"),
    ("queue.buffering.max.messages", "use the loopback field `queue_max_messages`"),
];

/// Why `key` cannot be set through passthrough, or `None` if it can.
///
/// Matching is case-insensitive and ignores surrounding whitespace, as
/// librdkafka property names are lowercase.
pub fn reserved(key: &str) -> Option<&'static str> {
    let key = key.trim().to_ascii_lowercase();
    RESERVED_KEYS
        .iter()
        .find(|(k, _)| *k == key)
        .or_else(|| RESERVED_PREFIXES.iter().find(|(p, _)| key.starts_with(p)))
        .map(|(_, why)| *why)
}

/// The `kafka:` block on a source or loopback.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaOverrides {
    /// Verify the broker's TLS certificate. `None` keeps whatever the auth
    /// provider resolved, so adding this block never changes TLS by itself.
    #[serde(default)]
    pub tls_verify: Option<bool>,
    /// Level 1: applied to every client this source or loopback builds.
    #[serde(default, deserialize_with = "scalar_map")]
    pub connection: HashMap<String, String>,
    /// Level 2: consumer-only properties (sources).
    #[serde(default, deserialize_with = "scalar_map")]
    pub consumer: HashMap<String, String>,
    /// Level 2: producer-only properties (loopbacks).
    #[serde(default, deserialize_with = "scalar_map")]
    pub producer: HashMap<String, String>,
}

impl KafkaOverrides {
    /// The provider's connection config with this block's level-1 settings applied.
    ///
    /// Crate-private: call `SourceConfig::client_config` /
    /// `LoopbackConfig::client_config` instead of combining this with a builder.
    pub(crate) fn apply(&self, base: &KafkaConnectionConfig) -> KafkaConnectionConfig {
        let mut conn = base.clone();
        if let Some(v) = self.tls_verify {
            conn.tls_verify = v;
        }
        conn.extra.extend(self.connection.iter().map(|(k, v)| (k.clone(), v.clone())));
        conn
    }

    /// Reject reserved keys, and the level-2 map that does not apply to `role`.
    pub fn validate(&self, owner: &str, role: KafkaRole) -> anyhow::Result<()> {
        let unused = match role {
            KafkaRole::Consumer => ("producer", &self.producer),
            KafkaRole::Producer => ("consumer", &self.consumer),
        };
        if !unused.1.is_empty() {
            bail!("{owner}: `kafka.{}` does not apply here; this client is a {}", unused.0, role.as_str());
        }
        let levels = [("connection", &self.connection), ("consumer", &self.consumer), ("producer", &self.producer)];
        let mut found: Vec<String> = levels
            .iter()
            .flat_map(|(level, map)| {
                map.keys().filter_map(move |key| {
                    reserved(key).map(|why| format!("`kafka.{level}.{key}` cannot be set through passthrough: {why}"))
                })
            })
            .collect();
        if !found.is_empty() {
            found.sort();
            bail!("{owner}: {}", found.join("; "));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub enum KafkaRole {
    Consumer,
    Producer,
}

impl KafkaRole {
    fn as_str(self) -> &'static str {
        match self {
            KafkaRole::Consumer => "consumer",
            KafkaRole::Producer => "producer",
        }
    }
}

/// `kafka:` with no value (e.g. every line under it commented out) is the same
/// as no `kafka:` key.
pub fn optional_block<'de, D: Deserializer<'de>>(d: D) -> Result<KafkaOverrides, D::Error> {
    Ok(Option::<KafkaOverrides>::deserialize(d)?.unwrap_or_default())
}

/// Accept YAML scalars (`45000`, `true`, `"lz4"`) and store them as librdkafka
/// strings, so property values need no quoting. A key with no value
/// (`consumer:` left empty) is an empty map.
fn scalar_map<'de, D: Deserializer<'de>>(d: D) -> Result<HashMap<String, String>, D::Error> {
    let raw: Option<HashMap<String, serde_yaml::Value>> = Option::deserialize(d)?;
    raw.unwrap_or_default()
        .into_iter()
        .map(|(k, v)| {
            let s = match v {
                serde_yaml::Value::String(s) => s,
                serde_yaml::Value::Bool(b) => b.to_string(),
                serde_yaml::Value::Number(n) => n.to_string(),
                _ => return Err(serde::de::Error::custom(format!("kafka property `{k}` must be a string, number or bool"))),
            };
            Ok((k, s))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> KafkaOverrides {
        serde_yaml::from_str(yaml).unwrap()
    }

    fn err(yaml: &str, role: KafkaRole) -> String {
        parse(yaml).validate("source `t`", role).unwrap_err().to_string()
    }

    #[test]
    fn scalars_become_librdkafka_strings() {
        let k = parse("connection: { socket.keepalive.enable: true }\nconsumer: { session.timeout.ms: 45000, client.rack: use1-az1 }");
        assert_eq!(k.connection["socket.keepalive.enable"], "true");
        assert_eq!(k.consumer["session.timeout.ms"], "45000");
        assert_eq!(k.consumer["client.rack"], "use1-az1");
    }

    #[test]
    fn empty_maps_are_absent() {
        let k = parse("connection:\nconsumer:\nproducer:");
        assert_eq!(k, KafkaOverrides::default());
        k.validate("source `t`", KafkaRole::Consumer).unwrap();
    }

    #[test]
    fn apply_keeps_the_provider_tls_setting_unless_set() {
        let base = KafkaConnectionConfig { tls_verify: false, ..Default::default() };
        assert!(!KafkaOverrides::default().apply(&base).tls_verify);
        assert!(parse("tls_verify: true").apply(&base).tls_verify);
        let on = KafkaConnectionConfig { tls_verify: true, ..Default::default() };
        assert!(!parse("tls_verify: false").apply(&on).tls_verify);
    }

    #[test]
    fn apply_adds_connection_properties_over_the_provider_extras() {
        let mut base = KafkaConnectionConfig::default();
        base.extra.insert("debug".into(), "broker".into());
        base.extra.insert("socket.timeout.ms".into(), "60000".into());
        let conn = parse("connection: { socket.timeout.ms: 30000 }").apply(&base);
        assert_eq!(conn.extra["socket.timeout.ms"], "30000");
        assert_eq!(conn.extra["debug"], "broker");
    }

    #[test]
    fn broker_address_cannot_be_changed_through_an_alias() {
        assert!(err("connection: { bootstrap.servers: h:9092 }", KafkaRole::Consumer).contains("broker address"));
        assert!(err("connection: { metadata.broker.list: evil:9092 }", KafkaRole::Consumer).contains("alias of bootstrap.servers"));
    }

    #[test]
    fn tls_and_credentials_families_are_reserved() {
        for key in ["ssl.endpoint.identification.algorithm", "ssl.ca.location", "ssl.certificate.location",
                    "enable.ssl.certificate.verification", "sasl.password", "sasl.oauthbearer.config",
                    "security.protocol"] {
            assert!(reserved(key).is_some(), "{key} must be reserved");
        }
        assert!(err("connection: { ssl.endpoint.identification.algorithm: none }", KafkaRole::Consumer).contains("kafka.tls_verify"));
        assert!(err("connection: { SSL.Endpoint.Identification.Algorithm: none }", KafkaRole::Consumer).contains("kafka.tls_verify"));
    }

    #[test]
    fn keys_with_a_dedicated_field_are_reserved_at_every_level() {
        assert!(err("consumer: { auto.offset.reset: earliest }", KafkaRole::Consumer).contains("`startup_mode`"));
        assert!(err("consumer: { enable.auto.commit: false }", KafkaRole::Consumer).contains("managed by FlexStream"));
        assert!(err("producer: { acks: 1 }", KafkaRole::Producer).contains("loopback field `acks`"));
        assert!(err("producer: { request.required.acks: 1 }", KafkaRole::Producer).contains("alias of acks"));
        assert!(err("producer: { compression.codec: zstd }", KafkaRole::Producer).contains("`compression`"));
        // Under connection: these would be silently overwritten by the role defaults.
        assert!(err("connection: { fetch.min.bytes: 1 }", KafkaRole::Consumer).contains("`fetch_min_bytes`"));
        assert!(err("connection: { acks: 1 }", KafkaRole::Producer).contains("loopback field `acks`"));
    }

    #[test]
    fn group_instance_id_stays_per_pod() {
        assert!(err("consumer: { group.instance.id: pod-0 }", KafkaRole::Consumer).contains("per pod"));
    }

    #[test]
    fn misplaced_role_maps_are_rejected() {
        assert!(err("producer: { message.timeout.ms: 5 }", KafkaRole::Consumer).contains("does not apply"));
        assert!(err("consumer: { session.timeout.ms: 1 }", KafkaRole::Producer).contains("does not apply"));
    }

    #[test]
    fn every_reserved_key_is_reported_at_once() {
        let e = err("connection: { metadata.broker.list: x, ssl.ca.location: y }", KafkaRole::Consumer);
        assert!(e.contains("metadata.broker.list") && e.contains("ssl.ca.location"), "{e}");
    }

    #[test]
    fn tuning_keys_pass() {
        parse("connection: { socket.keepalive.enable: true, client.id: x }\nconsumer: { session.timeout.ms: 45000, max.poll.interval.ms: 600000 }")
            .validate("source `t`", KafkaRole::Consumer).unwrap();
        parse("producer: { message.timeout.ms: 5000, enable.idempotence: true }")
            .validate("loopback `t`", KafkaRole::Producer).unwrap();
    }

    #[test]
    fn unknown_keys_in_the_block_are_an_error() {
        assert!(serde_yaml::from_str::<KafkaOverrides>("consumr: { a: b }").is_err());
    }
}
