//! Consumer config builder — merges KafkaConnectionConfig + KafkaConsumerConfig.

use rdkafka::config::ClientConfig;
use std::io::{Read, Write};
use std::sync::OnceLock;
use std::time::Duration;
use tracing::{info, warn};
use crate::config::{KafkaConnectionConfig, KafkaConsumerConfig};

/// GCE metadata server: no credentials, only the `Metadata-Flavor` header.
/// The IP avoids depending on DNS for `metadata.google.internal`.
const GCE_METADATA_ADDR: &str = "169.254.169.254:80";
const GCE_METADATA_TIMEOUT: Duration = Duration::from_secs(2);

/// `client.rack` for fetch-from-follower (KIP-392), evaluated at run time on
/// every process start so it always matches the zone the pod landed in:
/// - `KAFKA_CLIENT_RACK` unset or empty → no `client.rack` (read from leaders);
/// - `KAFKA_CLIENT_RACK=auto` → the node's zone from the GCE metadata server
///   (e.g. `us-east4-a`, the same value as the node label
///   `topology.kubernetes.io/zone` that brokers use for `broker.rack`);
/// - any other value → used as given.
///
/// Resolved once per process; every consumer in the pod shares the value.
pub fn client_rack() -> Option<String> {
    static RACK: OnceLock<Option<String>> = OnceLock::new();
    RACK.get_or_init(|| {
        let v = std::env::var("KAFKA_CLIENT_RACK").unwrap_or_default();
        let v = v.trim();
        if v.is_empty() {
            None
        } else if v.eq_ignore_ascii_case("auto") {
            match gce_zone() {
                Ok(zone) => {
                    info!(client_rack = %zone, "client.rack resolved from the GCE metadata server");
                    Some(zone)
                }
                Err(e) => {
                    warn!(error = %e, "KAFKA_CLIENT_RACK=auto but the zone lookup failed — \
                        client.rack not set, consumers read from partition leaders");
                    None
                }
            }
        } else {
            Some(v.to_string())
        }
    }).clone()
}

/// Ask the GCE metadata server for this instance's zone.
fn gce_zone() -> Result<String, String> {
    let addr = GCE_METADATA_ADDR.parse().map_err(|e| format!("bad metadata address: {e}"))?;
    let mut stream = std::net::TcpStream::connect_timeout(&addr, GCE_METADATA_TIMEOUT)
        .map_err(|e| format!("connect: {e}"))?;
    stream.set_read_timeout(Some(GCE_METADATA_TIMEOUT)).ok();
    stream.set_write_timeout(Some(GCE_METADATA_TIMEOUT)).ok();
    stream
        .write_all(
            b"GET /computeMetadata/v1/instance/zone HTTP/1.0\r\n\
              Host: metadata.google.internal\r\n\
              Metadata-Flavor: Google\r\n\r\n",
        )
        .map_err(|e| format!("write: {e}"))?;
    let mut response = String::new();
    stream.read_to_string(&mut response).map_err(|e| format!("read: {e}"))?;
    parse_zone_response(&response)
}

/// Parse the metadata server's HTTP response; the body is
/// `projects/<number>/zones/<zone>`.
fn parse_zone_response(response: &str) -> Result<String, String> {
    let (head, body) = response.split_once("\r\n\r\n").ok_or("malformed HTTP response")?;
    let status = head.lines().next().unwrap_or_default();
    if !status.contains(" 200 ") {
        return Err(format!("metadata server returned '{status}'"));
    }
    body.trim()
        .rsplit('/')
        .next()
        .filter(|z| !z.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("unexpected zone body '{}'", body.trim()))
}

/// `group.instance.id` (static membership):
/// - `KAFKA_GROUP_INSTANCE_ID` set to a value → that value;
/// - set to empty or `none` → static membership OFF. Recommended with
///   `group.protocol=consumer` (KIP-848): there a member rejoining with a
///   still-registered id is fenced with the fatal `UNRELEASED_INSTANCE_ID`,
///   which a container restart in the same pod (same hostname) would hit;
/// - unset → the pod's `HOSTNAME` (previous behaviour).
fn group_instance_id() -> Option<String> {
    match std::env::var("KAFKA_GROUP_INSTANCE_ID") {
        Ok(v) => instance_id_from(Some(v.as_str()), None),
        Err(_) => instance_id_from(None, std::env::var("HOSTNAME").ok().as_deref()),
    }
}

fn instance_id_from(explicit: Option<&str>, hostname: Option<&str>) -> Option<String> {
    match explicit.map(str::trim) {
        Some(v) if v.is_empty() || v.eq_ignore_ascii_case("none") => None,
        Some(v) => Some(v.to_string()),
        None => hostname.map(str::trim).filter(|h| !h.is_empty()).map(str::to_string),
    }
}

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

    // Static group membership via downward API — reduces rebalance churn on
    // restarts. `KAFKA_GROUP_INSTANCE_ID=none` turns it off (see group_instance_id).
    match group_instance_id() {
        Some(id) => {
            cfg.set("group.instance.id", &id);
        }
        None => info!("Static group membership off (no group.instance.id)"),
    }

    // Fetch from the in-zone replica (leader or follower) when the zone is known.
    if let Some(rack) = client_rack() {
        cfg.set("client.rack", &rack);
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
mod rack_and_instance_tests {
    use super::{instance_id_from, parse_zone_response};

    #[test]
    fn zone_parsed_from_metadata_response() {
        let r = "HTTP/1.0 200 OK\r\nMetadata-Flavor: Google\r\nContent-Type: application/text\r\n\r\nprojects/123456789/zones/us-east4-a";
        assert_eq!(parse_zone_response(r).unwrap(), "us-east4-a");
    }

    #[test]
    fn non_200_metadata_response_is_an_error() {
        let r = "HTTP/1.0 403 Forbidden\r\n\r\nMissing Metadata-Flavor:Google header.";
        assert!(parse_zone_response(r).unwrap_err().contains("403"));
    }

    #[test]
    fn malformed_metadata_response_is_an_error() {
        assert!(parse_zone_response("garbage").is_err());
        assert!(parse_zone_response("HTTP/1.0 200 OK\r\n\r\n").is_err());
    }

    #[test]
    fn instance_id_rules() {
        assert_eq!(instance_id_from(Some("pod-x"), Some("host")), Some("pod-x".into()));
        assert_eq!(instance_id_from(Some(""), Some("host")), None);
        assert_eq!(instance_id_from(Some("none"), Some("host")), None);
        assert_eq!(instance_id_from(Some("NONE"), Some("host")), None);
        assert_eq!(instance_id_from(None, Some("host")), Some("host".into()));
        assert_eq!(instance_id_from(None, None), None);
    }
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
