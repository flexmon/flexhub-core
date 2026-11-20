//! Schema Registry client for Avro schema introspection.
//!
//! # Subject naming
//!
//! Every subject this engine reads or writes is keyed by the **topic id**, via
//! [`value_subject`] / [`key_subject`]. The topic id is the real Kafka topic name; the
//! human-readable `topic_name` in a pipeline config is only a label carried in env
//! files. Keying by topic id is therefore what a platform that registers a schema when
//! it provisions the topic writes, what third-party producers write, and what any
//! standard Confluent client would write.
//!
//! An earlier convention keyed producer subjects by `topic_name`. Only FlexStream ever
//! wrote those subjects and nothing read them, so the producer's registry lookup always
//! missed and fell through to a schema derived from whatever column order the pipeline
//! happened to emit. Do not reintroduce a second keying scheme: producer and consumer
//! must address the same subject or they will silently resolve different schemas.

use anyhow::{Context, Result};
use tracing::{debug, info};

/// The Schema Registry subject holding a topic's **value** schema.
///
/// Takes the topic id, never the human-readable topic name — see the module docs.
pub fn value_subject(topic_id: &str) -> String {
    format!("{}-value", topic_id)
}

/// The Schema Registry subject holding a topic's **key** schema.
///
/// Takes the topic id, never the human-readable topic name — see the module docs.
pub fn key_subject(topic_id: &str) -> String {
    format!("{}-key", topic_id)
}

/// Top-level field count of a record schema — `None` for non-record schemas.
/// Used only for startup log lines that make the resolved schema identifiable.
pub fn record_field_count(schema: &apache_avro::Schema) -> Option<usize> {
    match schema {
        apache_avro::Schema::Record(r) => Some(r.fields.len()),
        _ => None,
    }
}

/// Do two schemas describe the same bytes on the wire?
///
/// Compares Avro [Parsing Canonical Form], which keeps the record name and each
/// field's name, order and type, and drops `doc`, `default` and aliases. That is the
/// right line to draw: the kept properties decide the encoding, the dropped ones do
/// not, so a doc-only edit will not churn a new schema version while a transposed pair
/// of fields will.
///
/// **Do not substitute `==`.** `apache_avro`'s `PartialEq for Schema` documents itself
/// as canonical-form equality, but its default comparator (`StructFieldEq`) walks
/// record fields pairwise comparing only their *types*, ignoring field names outright.
/// Under it `{x: string, y: string}` equals `{y: string, x: string}`, and even
/// `{x: string}` equals `{z: string}` — so it cannot answer whether a schema id still
/// fits the bytes. Verified against apache-avro 0.17; re-check on upgrade.
///
/// [Parsing Canonical Form]: https://avro.apache.org/docs/1.11.1/specification/#parsing-canonical-form-for-schemas
pub fn describes_same_bytes(a: &apache_avro::Schema, b: &apache_avro::Schema) -> bool {
    a.canonical_form() == b.canonical_form()
}

/// Cached Avro schema from Schema Registry.
#[derive(Debug, Clone)]
pub struct CachedSchema {
    pub schema_id: i32,
    pub schema_json: String,
    pub avro_schema: apache_avro::Schema,
}

/// Schema Registry client.
#[derive(Clone)]
pub struct SchemaRegistryClient {
    base_url: String,
    client: reqwest::Client,
}

impl SchemaRegistryClient {
    pub fn new(base_url: &str) -> Result<Self> {
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(true) // some schema registries use internal CAs
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .context("Failed to build Schema Registry HTTP client")?;

        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            client,
        })
    }

    /// Get the latest schema for a subject, or `None` if the subject does not exist.
    ///
    /// "Subject absent" and "registry unreachable" are different facts and the callers
    /// act differently on them: an absent subject may be legitimate (a producer that
    /// owns the topic and is about to register), while an unreachable registry must
    /// never be mistaken for one. A 404 (or Confluent error code 40401/40403) maps to
    /// `Ok(None)`; anything else is an `Err`.
    pub async fn get_latest_schema_opt(&self, subject: &str) -> Result<Option<CachedSchema>> {
        let url = format!("{}/subjects/{}/versions/latest", self.base_url, subject);
        debug!(url = %url, "Fetching latest schema");

        let response = self.client.get(&url).send().await
            .with_context(|| format!("Schema Registry request failed for subject '{}'", subject))?;
        let status = response.status();
        let body: serde_json::Value = response.json().await
            .with_context(|| format!("Schema Registry returned a non-JSON body for subject '{}' ({})", subject, status))?;

        // Confluent signals "no such subject" / "no such version" as 404 + error_code.
        let error_code = body.get("error_code").and_then(|v| v.as_i64());
        if status == reqwest::StatusCode::NOT_FOUND || matches!(error_code, Some(40401) | Some(40403)) {
            debug!(subject = subject, "Schema Registry subject does not exist");
            return Ok(None);
        }
        if !status.is_success() {
            anyhow::bail!("Schema Registry lookup of '{}' failed ({}): {}", subject, status, body);
        }

        let schema_id = body
            .get("id")
            .and_then(|v| v.as_i64())
            .unwrap_or(0) as i32;

        let schema_json = body
            .get("schema")
            .and_then(|v| v.as_str())
            .context("Missing 'schema' in Schema Registry response")?
            .to_string();

        let avro_schema = apache_avro::Schema::parse_str(&schema_json)
            .context("Failed to parse Avro schema")?;

        info!(subject = subject, schema_id = schema_id, "Schema fetched from registry");

        Ok(Some(CachedSchema {
            schema_id,
            schema_json,
            avro_schema,
        }))
    }

    /// Get the latest schema for a subject, treating an absent subject as an error.
    pub async fn get_latest_schema(&self, subject: &str) -> Result<CachedSchema> {
        self.get_latest_schema_opt(subject)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Schema Registry subject '{}' does not exist", subject))
    }

    /// Get a schema by its global ID (used for decoding messages with schema ID prefix).
    pub async fn get_schema_by_id(&self, schema_id: i32) -> Result<CachedSchema> {
        let url = format!("{}/schemas/ids/{}", self.base_url, schema_id);
        debug!(url = %url, schema_id = schema_id, "Fetching schema by ID");

        let response = self.client.get(&url).send().await?;
        let body: serde_json::Value = response.json().await?;

        let schema_json = body
            .get("schema")
            .and_then(|v| v.as_str())
            .context("Missing 'schema' in response")?
            .to_string();

        let avro_schema = apache_avro::Schema::parse_str(&schema_json)
            .context("Failed to parse Avro schema")?;

        Ok(CachedSchema {
            schema_id,
            schema_json,
            avro_schema,
        })
    }

    /// Register a schema under a subject and return the schema ID.
    ///
    /// POST /subjects/{subject}/versions  body: {"schema": "..."}
    /// Returns: {"id": 42}
    pub async fn register_schema(&self, subject: &str, schema_json: &str) -> Result<i32> {
        let url = format!("{}/subjects/{}/versions", self.base_url, subject);
        debug!(url = %url, subject = subject, "Registering schema");

        let body = serde_json::json!({
            "schema": schema_json,
            "schemaType": "AVRO"
        });

        let response = self.client
            .post(&url)
            .header("Content-Type", "application/vnd.schemaregistry.v1+json")
            .json(&body)
            .send()
            .await
            .context("Schema registration request failed")?;

        let status = response.status();
        let resp_body: serde_json::Value = response.json().await
            .context("Failed to parse schema registration response")?;

        if !status.is_success() {
            anyhow::bail!("Schema registration failed ({}): {:?}", status, resp_body);
        }

        let schema_id = resp_body
            .get("id")
            .and_then(|v| v.as_i64())
            .context("Missing 'id' in schema registration response")? as i32;

        info!(subject = subject, schema_id = schema_id, "Schema registered");
        Ok(schema_id)
    }

    /// Extract schema ID from a Confluent-serialized Avro message.
    ///
    /// Wire format: [0x00] [4-byte big-endian schema ID] [avro payload...]
    pub fn extract_schema_id(payload: &[u8]) -> Option<i32> {
        if payload.len() < 5 || payload[0] != 0x00 {
            return None;
        }
        let id = i32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
        Some(id)
    }

    /// Strip the Confluent wire format prefix, returning just the Avro payload.
    pub fn strip_confluent_prefix(payload: &[u8]) -> &[u8] {
        if payload.len() >= 5 && payload[0] == 0x00 {
            &payload[5..]
        } else {
            payload
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_subjects_are_keyed_by_topic_id() {
        // The topic id IS the Kafka topic name, so these are the subjects topic
        // provisioning and any standard Confluent client write. Keying by the
        // human-readable topic name instead produces subjects nothing else reads.
        let topic_id = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";
        assert_eq!(value_subject(topic_id), format!("{topic_id}-value"));
        assert_eq!(key_subject(topic_id), format!("{topic_id}-key"));
    }

    #[test]
    fn test_record_field_count() {
        let schema = apache_avro::Schema::parse_str(r#"{
            "type": "record", "name": "r",
            "fields": [{"name":"a","type":"string"},{"name":"b","type":"long"}]
        }"#).unwrap();
        assert_eq!(record_field_count(&schema), Some(2));
        assert_eq!(record_field_count(&apache_avro::Schema::String), None);
    }

    // ── The equality the producer's reconcile step rests on ──
    //
    // `resolve_schema` reuses the schema id already on file when the pinned body
    // "matches". That is only safe if matching implies identical encoded bytes.

    fn record(fields: &str) -> apache_avro::Schema {
        apache_avro::Schema::parse_str(&format!(
            r#"{{"type":"record","name":"r","namespace":"io.flexstream.test","fields":[{fields}]}}"#
        )).unwrap()
    }

    #[test]
    fn test_same_bytes_is_sensitive_to_field_order() {
        // Same field names, same types, transposed. Must NOT match, or the producer
        // would reuse an id describing a different byte layout. Avro decodes such a
        // pair without error, so nothing downstream would catch it.
        let a = record(r#"{"name":"x","type":"string"},{"name":"y","type":"string"}"#);
        let b = record(r#"{"name":"y","type":"string"},{"name":"x","type":"string"}"#);
        assert!(!describes_same_bytes(&a, &b));
    }

    #[test]
    fn test_same_bytes_is_sensitive_to_names_and_types() {
        let base = record(r#"{"name":"x","type":"string"}"#);
        assert!(!describes_same_bytes(&base, &record(r#"{"name":"z","type":"string"}"#)),
                "field rename");
        assert!(!describes_same_bytes(&base, &record(r#"{"name":"x","type":"long"}"#)),
                "type change");
        assert!(!describes_same_bytes(&base, &record(r#"{"name":"x","type":"string"},{"name":"y","type":"long"}"#)),
                "field addition");
    }

    #[test]
    fn test_same_bytes_ignores_doc_only_differences() {
        // Doc strings do not reach the wire, so a doc-only difference must count as a
        // match — otherwise every restart would register a pointless new version, and
        // versions cannot be walked back (the registry deduplicates a body it already
        // holds, returning the old id without making it current).
        let a = record(r#"{"name":"x","type":"string"}"#);
        let b = record(r#"{"name":"x","type":"string","doc":"a comment"}"#);
        assert!(describes_same_bytes(&a, &b));
    }

    #[test]
    fn test_derived_schema_eq_is_unusable_for_this_purpose() {
        // Guard on the reason `describes_same_bytes` exists rather than `==`.
        // apache-avro's default comparator walks record fields pairwise comparing only
        // their TYPES — field names are not consulted at all, so a transposed or even
        // renamed field reads as equal. If a future apache-avro release fixes this,
        // this test fails and `describes_same_bytes` can be reconsidered; until then,
        // `==` must never be used to decide whether a schema id still fits the bytes.
        let a = record(r#"{"name":"x","type":"string"},{"name":"y","type":"string"}"#);
        let transposed = record(r#"{"name":"y","type":"string"},{"name":"x","type":"string"}"#);
        let renamed = record(r#"{"name":"p","type":"string"},{"name":"q","type":"string"}"#);
        assert_eq!(a, transposed, "apache-avro 0.17 ignores field names — see describes_same_bytes");
        assert_eq!(a, renamed, "apache-avro 0.17 ignores field names — see describes_same_bytes");
    }
}
