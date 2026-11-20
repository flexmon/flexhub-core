//! Kafka producer for loopback — re-publish flattened data to downstream topics.
//!
//! Records are serialized as **Confluent wire format Avro**: `[0x00][schema id][datum]`.
//!
//! # How the schema is chosen
//!
//! Everything happens once, at startup, in [`ManagedProducer::new`]:
//!
//! 1. **Which schema describes the data?** The `avro_schema_path` file if the pipeline
//!    pins one, otherwise the body on file under the topic's `{topic_id}-value`
//!    subject. With neither, the producer refuses to start. No schema is derived from
//!    the Arrow columns: that makes a pipeline's column projection order the binary
//!    wire contract, so reordering a `column_select` silently changes the bytes.
//! 2. **Reconcile with the registry.** Absent subject: register the resolved body.
//!    Identical body: use the id already on file. Different body: register the pinned
//!    one and take the new id — a pinned file is authoritative and the store follows.
//! 3. **Publish.** Columns are matched to schema fields by name, and every message
//!    carries the id the registry returned for exactly the body being encoded.
//!
//! If the registry cannot be reached or refuses the registration, the producer fails at
//! startup rather than publishing. The two alternatives are both worse: stamping
//! whichever id is currently on file mislabels good bytes — and the likeliest reason
//! registration fails is the registry *rejecting* the body, which is exactly when the
//! filed id describes something different — while stamping zero yields an id no
//! consumer can resolve.
//!
//! Subjects are keyed by **topic id**, not by the human-readable topic name — see
//! [`crate::source::schema_registry`]. The consumer half of this contract is
//! [`crate::source::kafka_source`]; the two must resolve from the same store, keyed the
//! same way.
//!
//! # Mandatory, and why (read this before changing anything here)
//!
//! - **Never stamp an id that does not describe the bytes.** This is the whole point.
//!   A message with the wrong id is indistinguishable from a correct one until someone
//!   reads the values — no error, no warning, right row counts. Every failure listed
//!   below exists because the only alternative to failing was to mislabel.
//! - **Do not reintroduce a schema derived from the Arrow columns.** It makes a
//!   pipeline's column projection order the binary wire contract, so reordering a
//!   `column_select` silently changes what consumers read.
//! - **Do not add a "use whatever id is on file" fallback** when registration fails.
//!   Registration most often fails because the registry rejected the body, which is
//!   precisely when the filed id describes a different layout.
//! - **Resolution happens once, in [`ManagedProducer::new`], and is immutable after.**
//!   Nothing in `publish_batch` may consult the registry or rebuild the schema. Lazy
//!   first-batch resolution makes the wire format depend on which batch arrives first.
//! - **Compare schemas with `schema_registry::describes_same_bytes`, never `==`.**
//!   `apache_avro`'s derived equality ignores record field names entirely. See that
//!   function's docs.
//! - **Encode by field name, never by position.**
//!
//! # What fails, deliberately
//!
//! | condition | behaviour |
//! |---|---|
//! | no pinned `.avsc` and no `{topic_id}-value` subject | startup error, pipeline does not run |
//! | pinned `.avsc` path set but unreadable | startup error (no silent fallback) |
//! | registry unreachable | startup error |
//! | registry refuses the registration | startup error, nothing is published |
//! | value or key schema registration fails | startup error |
//! | pinned body differs from the registered one | registers the pinned body, takes the new id, warns |
//! | schema declares a field the batch lacks | written empty; reported once, not fatal |
//! | batch has a column the schema lacks | dropped; reported once, not fatal |
//!
//! The last two are the pipeline author's business, not the engine's — a pipeline
//! should not be built with an output column set that disagrees with the schema it
//! publishes under — but they are logged once so they are not invisible.
//!
//! Uses fire-and-forget sending for maximum throughput — rdkafka batches
//! internally via `queue.buffering.max.messages` and `linger.ms`.

use anyhow::{Context, Result};
use apache_avro::types::Value as AvroValue;
use apache_avro::Schema as AvroSchema;
use arrow::array::*;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::datatypes::UInt32Type;
use arrow::record_batch::RecordBatch;
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::sync::Arc;
use tracing::{info, warn};

use flexstream_kafka_client::OAuthContext;
use crate::sink::bq_writer::{TimestampColumnConfig, TimestampUnit};
use crate::source::schema_registry::{self, SchemaRegistryClient};

/// Build a name→multiplier map for Avro `timestamp-millis` conversion.
///
/// Target unit is milliseconds. Multipliers:
/// - Seconds → ×1_000
/// - Milliseconds → ×1 (no-op)
/// - Microseconds → ×1 (no-op; truncation not supported)
///
/// Pre-built once per batch (O(T)), looked up in O(1) per column. Mirrors the BQ writer's
/// `ts_lookup` pattern but targets millis instead of micros.
fn compute_avro_ts_multipliers(ts_cols: &[TimestampColumnConfig]) -> std::collections::HashMap<&str, i64> {
    ts_cols.iter()
        .map(|tc| (tc.name.as_str(), match tc.unit {
            TimestampUnit::Seconds      => 1_000i64,
            TimestampUnit::Milliseconds => 1i64,
            TimestampUnit::Microseconds => 1i64,
        }))
        .collect()
}

/// Apply a timestamp multiplier to an AvroValue in-place, handling the Union wrapper.
///
/// Mutates through the existing Box — zero extra heap allocations (Rule 2 compliance).
/// `ResolvedAvroCol::to_avro` returns `Union(1, Long(v))` for non-null Int64 columns;
/// this function multiplies the inner Long through the pre-existing Box pointer.
/// Null values (`Union(0, Null)`) and non-Long inner values pass through unchanged.
#[inline]
fn apply_ts_multiplier(value: &mut AvroValue, multiplier: i64) {
    if let AvroValue::Union(1, ref mut inner) = value {
        if let AvroValue::Long(ref mut v) = **inner {
            *v *= multiplier;
        }
    }
}

/// Collect all named schemas (Fixed, Record, Enum) from a root schema into a lookup map.
/// This is needed because `apache_avro` stores subsequent uses of a named type as
/// `Schema::Ref { name }` rather than repeating the full definition.
fn collect_named_schemas(schema: &AvroSchema) -> std::collections::HashMap<String, AvroSchema> {
    let mut map = std::collections::HashMap::new();
    collect_named_schemas_inner(schema, &mut map);
    map
}

fn collect_named_schemas_inner(schema: &AvroSchema, map: &mut std::collections::HashMap<String, AvroSchema>) {
    match schema {
        AvroSchema::Fixed(f) => { map.insert(f.name.name.clone(), schema.clone()); }
        AvroSchema::Record(r) => {
            map.insert(r.name.name.clone(), schema.clone());
            for field in &r.fields {
                collect_named_schemas_inner(&field.schema, map);
            }
        }
        AvroSchema::Enum(e) => { map.insert(e.name.name.clone(), schema.clone()); }
        AvroSchema::Array(a) => { collect_named_schemas_inner(&a.items, map); }
        AvroSchema::Map(m) => { collect_named_schemas_inner(&m.types, map); }
        AvroSchema::Union(u) => {
            for v in u.variants() { collect_named_schemas_inner(v, map); }
        }
        _ => {}
    }
}

/// Resolve a `Schema::Ref` to its actual schema definition using the named schemas map.
fn resolve_schema_ref<'a>(schema: &'a AvroSchema, named: &'a std::collections::HashMap<String, AvroSchema>) -> &'a AvroSchema {
    match schema {
        AvroSchema::Ref { name } => named.get(&name.name).unwrap_or(schema),
        _ => schema,
    }
}

/// Coerce an AvroValue to match the target Avro schema type.
/// Handles mismatches between Arrow-generated values and the registry schema,
/// such as Long→Int, Float→Double, nullable union wrappers, and int/long→Fixed.
#[allow(dead_code)]
fn coerce_avro_value(value: AvroValue, target_schema: &AvroSchema) -> AvroValue {
    coerce_avro_value_with_names(value, target_schema, &std::collections::HashMap::new())
}

/// Schema-aware coercion with named type resolution.
fn coerce_avro_value_with_names(value: AvroValue, target_schema: &AvroSchema, named: &std::collections::HashMap<String, AvroSchema>) -> AvroValue {
    let target_schema = resolve_schema_ref(target_schema, named);
    match (value, target_schema) {
        // ── Union types: unwrap, coerce inner, re-wrap ──
        (AvroValue::Union(idx, inner), AvroSchema::Union(union_schema)) => {
            if *inner == AvroValue::Null {
                return AvroValue::Union(idx, inner);
            }
            let inner_schema = union_schema.variants().iter()
                .find(|s| !matches!(s, AvroSchema::Null));
            match inner_schema {
                Some(s) => {
                    let coerced = coerce_avro_value_with_names(*inner, s, named);
                    let branch_idx = union_schema.variants().iter()
                        .position(|v| !matches!(v, AvroSchema::Null))
                        .unwrap_or(idx as usize);
                    AvroValue::Union(branch_idx as u32, Box::new(coerced))
                }
                None => AvroValue::Union(idx, Box::new(AvroValue::Null)),
            }
        }
        // ── Union → non-union: unwrap the union wrapper ──
        (AvroValue::Union(_, inner), schema) if !matches!(schema, AvroSchema::Union(_)) => {
            coerce_avro_value_with_names(*inner, schema, named)
        }
        // Non-union value, but schema is union → wrap it
        (val, AvroSchema::Union(union_schema)) if !matches!(val, AvroValue::Union(..)) => {
            let inner_schema = union_schema.variants().iter()
                .find(|s| !matches!(s, AvroSchema::Null));
            match inner_schema {
                Some(s) => {
                    let coerced = coerce_avro_value_with_names(val, s, named);
                    let branch_idx = union_schema.variants().iter()
                        .position(|v| !matches!(v, AvroSchema::Null))
                        .unwrap_or(1);
                    AvroValue::Union(branch_idx as u32, Box::new(coerced))
                }
                None => AvroValue::Union(0, Box::new(AvroValue::Null)),
            }
        }
        // ── String → MAP ──
        (AvroValue::String(s), AvroSchema::Map(_)) => {
            match serde_json::from_str::<std::collections::HashMap<String, String>>(&s) {
                Ok(map) => {
                    let avro_map: std::collections::HashMap<String, AvroValue> = map
                        .into_iter()
                        .map(|(k, v)| (k, AvroValue::String(v)))
                        .collect();
                    AvroValue::Map(avro_map)
                }
                Err(_) => AvroValue::Map(std::collections::HashMap::new()),
            }
        }
        // ── String → Array ──
        (AvroValue::String(s), AvroSchema::Array(item_schema)) => {
            match serde_json::from_str::<Vec<serde_json::Value>>(&s) {
                Ok(items) => {
                    let avro_items: Vec<AvroValue> = items
                        .into_iter()
                        .map(|item| json_to_avro_value_with_names(item, &item_schema.items, named))
                        .collect();
                    AvroValue::Array(avro_items)
                }
                Err(_) => AvroValue::Array(vec![]),
            }
        }
        // ── String → Record ──
        (AvroValue::String(s), AvroSchema::Record(record_schema)) => {
            match serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&s) {
                Ok(obj) => {
                    let fields: Vec<(String, AvroValue)> = record_schema.fields.iter().map(|f| {
                        let val = obj.get(&f.name)
                            .map(|v| json_to_avro_value_with_names(v.clone(), &f.schema, named))
                            .unwrap_or_else(|| coerce_avro_value_with_names(AvroValue::Null, &f.schema, named));
                        (f.name.clone(), val)
                    }).collect();
                    AvroValue::Record(fields)
                }
                Err(_) => AvroValue::Null,
            }
        }
        // ── String → numeric coercions (enrichment dimensions from BQ) ──
        (AvroValue::String(s), AvroSchema::Int) => AvroValue::Int(s.parse::<i32>().unwrap_or(0)),
        (AvroValue::String(s), AvroSchema::Long) => AvroValue::Long(s.parse::<i64>().unwrap_or(0)),
        (AvroValue::String(s), AvroSchema::Float) => AvroValue::Float(s.parse::<f32>().unwrap_or(0.0)),
        (AvroValue::String(s), AvroSchema::Double) => AvroValue::Double(s.parse::<f64>().unwrap_or(0.0)),
        // String epoch-millis → timestamp-millis (e.g. record_ts from NDR join stored as string)
        (AvroValue::String(s), AvroSchema::TimestampMillis) => {
            AvroValue::TimestampMillis(s.parse::<i64>().unwrap_or(0))
        }
        // ── Numeric coercions ──
        (AvroValue::Long(v), AvroSchema::Int) => AvroValue::Int(v as i32),
        (AvroValue::Int(v), AvroSchema::Long) => AvroValue::Long(v as i64),
        (AvroValue::Float(v), AvroSchema::Double) => AvroValue::Double(v as f64),
        (AvroValue::Double(v), AvroSchema::Float) => AvroValue::Float(v as f32),
        (AvroValue::Int(v), AvroSchema::Double) => AvroValue::Double(v as f64),
        (AvroValue::Int(v), AvroSchema::Float) => AvroValue::Float(v as f32),
        (AvroValue::Long(v), AvroSchema::Double) => AvroValue::Double(v as f64),
        (AvroValue::Long(v), AvroSchema::Float) => AvroValue::Float(v as f32),
        (AvroValue::Double(v), AvroSchema::Long) => AvroValue::Long(v as i64),
        (AvroValue::Double(v), AvroSchema::Int) => AvroValue::Int(v as i32),
        (AvroValue::Double(v), AvroSchema::TimestampMillis) => AvroValue::TimestampMillis(v as i64),
        (AvroValue::Double(v), AvroSchema::TimestampMicros) => AvroValue::TimestampMicros(v as i64),
        (AvroValue::Float(v), AvroSchema::Long) => AvroValue::Long(v as i64),
        (AvroValue::Float(v), AvroSchema::Int) => AvroValue::Int(v as i32),
        (AvroValue::Float(v), AvroSchema::TimestampMillis) => AvroValue::TimestampMillis(v as i64),
        (AvroValue::Float(v), AvroSchema::TimestampMicros) => AvroValue::TimestampMicros(v as i64),
        // ── Numeric → String coercions (e.g. vno_id/bsid as int in source, string in sink) ──
        (AvroValue::Long(v), AvroSchema::String) => AvroValue::String(v.to_string()),
        (AvroValue::Int(v), AvroSchema::String) => AvroValue::String(v.to_string()),
        (AvroValue::Double(v), AvroSchema::String) => {
            if v == 0.0 { AvroValue::String(String::new()) } else { AvroValue::String(format!("{}", v as i64)) }
        }
        (AvroValue::Float(v), AvroSchema::String) => {
            if v == 0.0 { AvroValue::String(String::new()) } else { AvroValue::String(format!("{}", v as i32)) }
        }
        // ── Long ↔ TimestampMillis: type-wrap only, NO unit arithmetic ──────────────────
        //
        // IMPORTANT: Do NOT add * 1000 or / 1000 here. This is a type-only coercion.
        //
        // Unit conversion (seconds → ms, ms → ms, μs → ms) is declared in the pipeline
        // YAML and applied by `apply_ts_multiplier` BEFORE coerce runs. By the time
        // this match arm executes, the Long is already in the unit the Avro schema expects
        // (milliseconds for timestamp-millis). Adding arithmetic here causes double-conversion.
        //
        // To configure timestamp handling for a loopback sink, use the YAML:
        //
        //   loopback:
        //     - topic_id: "..."
        //       timestamp_columns:
        //         - { name: win_start, unit: seconds }      # Int64 seconds  → ×1000 → ms
        //         - { name: win_end,   unit: seconds }      # Int64 seconds  → ×1000 → ms
        //         # win_time omitted → already ms in Arrow, passes through unchanged
        //
        // Valid units: seconds (×1000), milliseconds (×1, no-op), microseconds (×1, no-op).
        // Fields NOT listed in timestamp_columns are passed through verbatim.
        //
        // History: commit ca2656d erroneously added `v * 1000` here, causing every loopback
        // timestamp to be 1000× too large on the wire (microseconds where schema says millis).
        // Fixed in the same PR as the aggregator Int64 type-preservation fix.
        (AvroValue::Long(v), AvroSchema::TimestampMillis) => AvroValue::TimestampMillis(v),
        (AvroValue::TimestampMillis(v), AvroSchema::Long) => AvroValue::Long(v),
        (AvroValue::TimestampMicros(v), AvroSchema::Long) => AvroValue::Long(v),
        // ── Null → default coercions ──
        (AvroValue::Null, AvroSchema::Array(_)) => AvroValue::Array(vec![]),
        (AvroValue::Null, AvroSchema::Map(_)) => AvroValue::Map(std::collections::HashMap::new()),
        (AvroValue::Null, AvroSchema::Int) => AvroValue::Int(0),
        (AvroValue::Null, AvroSchema::Long) => AvroValue::Long(0),
        (AvroValue::Null, AvroSchema::Float) => AvroValue::Float(0.0),
        (AvroValue::Null, AvroSchema::Double) => AvroValue::Double(0.0),
        (AvroValue::Null, AvroSchema::String) => AvroValue::String(String::new()),
        (AvroValue::Null, AvroSchema::Boolean) => AvroValue::Boolean(false),
        (AvroValue::Null, AvroSchema::Fixed(fixed)) => AvroValue::Fixed(fixed.size, vec![0u8; fixed.size]),
        (AvroValue::Null, AvroSchema::Record(rec)) => {
            let fields: Vec<(String, AvroValue)> = rec.fields.iter().map(|f| {
                let default = coerce_avro_value_with_names(AvroValue::Null, &f.schema, named);
                (f.name.clone(), default)
            }).collect();
            AvroValue::Record(fields)
        }
        // ── Numeric → Fixed ──
        (AvroValue::Int(v), AvroSchema::Fixed(fixed)) => {
            let bytes = match fixed.size {
                1 => vec![v as u8],
                2 => (v as u16).to_le_bytes().to_vec(),
                4 => (v as u32).to_le_bytes().to_vec(),
                8 => (v as u64).to_le_bytes().to_vec(),
                _ => vec![0u8; fixed.size],
            };
            AvroValue::Fixed(fixed.size, bytes)
        }
        (AvroValue::Long(v), AvroSchema::Fixed(fixed)) => {
            let bytes = match fixed.size {
                1 => vec![v as u8],
                2 => (v as u16).to_le_bytes().to_vec(),
                4 => (v as u32).to_le_bytes().to_vec(),
                8 => (v as u64).to_le_bytes().to_vec(),
                _ => vec![0u8; fixed.size],
            };
            AvroValue::Fixed(fixed.size, bytes)
        }
        // ── Array coercion: recursively coerce each element against the item schema ──
        // Required for List<Struct> → Avro array<record>: the item Records need their
        // member fields coerced (e.g. bare String → Union(1, String) for nullable members).
        (AvroValue::Array(items), AvroSchema::Array(array_schema)) => {
            let coerced: Vec<AvroValue> = items.into_iter()
                .map(|item| coerce_avro_value_with_names(item, &array_schema.items, named))
                .collect();
            AvroValue::Array(coerced)
        }
        // ── Record coercion: recursively coerce each field against its declared schema ──
        // Required so that struct member values (produced without Union wrapping by
        // arrow_scalar_to_avro) are wrapped to match nullable field schemas.
        (AvroValue::Record(fields), AvroSchema::Record(record_schema)) => {
            let coerced: Vec<(String, AvroValue)> = fields.into_iter()
                .map(|(name, val)| {
                    let field_schema = record_schema.fields.iter()
                        .find(|f| f.name == name)
                        .map(|f| &f.schema);
                    let coerced_val = match field_schema {
                        Some(s) => coerce_avro_value_with_names(val, s, named),
                        None => val,
                    };
                    (name, coerced_val)
                })
                .collect();
            AvroValue::Record(coerced)
        }
        // ── No coercion needed ──
        (val, _) => val,
    }
}

/// Convert a serde_json::Value to an AvroValue guided by the target Avro schema.
/// This is used by the String→Array and String→Record coercion paths to
/// reconstitute structured Avro types from their JSON-serialized form.
#[allow(dead_code)]
fn json_to_avro_value(json: serde_json::Value, schema: &AvroSchema) -> AvroValue {
    json_to_avro_value_with_names(json, schema, &std::collections::HashMap::new())
}

fn json_to_avro_value_with_names(json: serde_json::Value, schema: &AvroSchema, named: &std::collections::HashMap<String, AvroSchema>) -> AvroValue {
    let schema = resolve_schema_ref(schema, named);
    match (json, schema) {
        (serde_json::Value::Null, _) => coerce_avro_value_with_names(AvroValue::Null, schema, named),
        (serde_json::Value::Bool(b), _) => AvroValue::Boolean(b),
        (serde_json::Value::Number(n), AvroSchema::Int) => {
            AvroValue::Int(n.as_i64().unwrap_or(0) as i32)
        }
        (serde_json::Value::Number(n), AvroSchema::Long) => {
            AvroValue::Long(n.as_i64().unwrap_or(0))
        }
        (serde_json::Value::Number(n), AvroSchema::Float) => {
            AvroValue::Float(n.as_f64().unwrap_or(0.0) as f32)
        }
        (serde_json::Value::Number(n), AvroSchema::Double) => {
            AvroValue::Double(n.as_f64().unwrap_or(0.0))
        }
        // ── Number → Fixed ──
        (serde_json::Value::Number(n), AvroSchema::Fixed(fixed)) => {
            let val = n.as_u64().unwrap_or(0);
            let bytes = match fixed.size {
                1 => vec![val as u8],
                2 => (val as u16).to_le_bytes().to_vec(),
                4 => (val as u32).to_le_bytes().to_vec(),
                8 => val.to_le_bytes().to_vec(),
                _ => vec![0u8; fixed.size],
            };
            AvroValue::Fixed(fixed.size, bytes)
        }
        (serde_json::Value::Number(n), _) => {
            if let Some(i) = n.as_i64() {
                AvroValue::Long(i)
            } else {
                AvroValue::Double(n.as_f64().unwrap_or(0.0))
            }
        }
        (serde_json::Value::String(s), _) => AvroValue::String(s),
        (serde_json::Value::Array(items), AvroSchema::Array(item_schema)) => {
            let avro_items: Vec<AvroValue> = items
                .into_iter()
                .map(|item| json_to_avro_value_with_names(item, &item_schema.items, named))
                .collect();
            AvroValue::Array(avro_items)
        }
        (serde_json::Value::Object(obj), AvroSchema::Record(record_schema)) => {
            let fields: Vec<(String, AvroValue)> = record_schema.fields.iter().map(|f| {
                let val = obj.get(&f.name)
                    .map(|v| json_to_avro_value_with_names(v.clone(), &f.schema, named))
                    .unwrap_or_else(|| coerce_avro_value_with_names(AvroValue::Null, &f.schema, named));
                (f.name.clone(), val)
            }).collect();
            AvroValue::Record(fields)
        }
        (serde_json::Value::Object(obj), AvroSchema::Map(value_schema)) => {
            let map: std::collections::HashMap<String, AvroValue> = obj
                .into_iter()
                .map(|(k, v)| (k, json_to_avro_value_with_names(v, &value_schema.types, named)))
                .collect();
            AvroValue::Map(map)
        }
        (serde_json::Value::Object(obj), AvroSchema::Union(union_schema)) => {
            let inner = union_schema.variants().iter()
                .find(|s| !matches!(s, AvroSchema::Null));
            match inner {
                Some(s) => json_to_avro_value_with_names(serde_json::Value::Object(obj), s, named),
                None => AvroValue::Null,
            }
        }
        (val, AvroSchema::Union(union_schema)) => {
            let inner = union_schema.variants().iter()
                .find(|s| !matches!(s, AvroSchema::Null));
            match inner {
                Some(s) => json_to_avro_value_with_names(val, s, named),
                None => AvroValue::Null,
            }
        }
        (val, _) => AvroValue::String(val.to_string()),
    }
}

/// Managed Kafka producer for loopback writes.
///
/// The Avro schema and both Confluent schema ids are resolved once in
/// [`ManagedProducer::new`] and are immutable thereafter — see the module docs for the
/// resolution order. Nothing about the wire format can change after startup, so the
/// first batch and the millionth are encoded identically.
///
/// IMPORTANT — `topic` vs `topic_name`:
/// - `topic`: the Kafka topic id. This is the real topic name: it is what
///   `FutureRecord::to()` routes on *and* what keys the Schema Registry subjects.
/// - `topic_name`: the human-readable label from the pipeline config. Used in logs so
///   an operator can tell which loopback a line belongs to. It is not a registry key.
pub struct ManagedProducer {
    producer: FutureProducer<OAuthContext>,
    /// Kafka topic id — message routing and Schema Registry subject prefix.
    topic: String,
    /// Human-readable topic name — logging only.
    topic_name: String,
    /// The schema every message is encoded with, resolved at startup.
    avro_schema: Arc<AvroSchema>,
    /// The Confluent id the registry returned for exactly `avro_schema`'s body.
    schema_id: i32,
    /// The Confluent id for the Avro `"string"` key schema.
    key_schema_id: i32,
    /// Int64 columns to convert to Avro timestamp-millis at publish time.
    /// Pre-computed into per-field multipliers in publish_batch. Batch is never modified.
    timestamp_columns: Vec<TimestampColumnConfig>,
    /// Guards the one-time first-batch report of schema fields with no matching column
    /// (and vice versa).
    column_check: std::sync::Once,
}

impl ManagedProducer {
    /// Create a producer and resolve its schema against the Schema Registry.
    ///
    /// - `topic_id`: the Kafka topic identifier — message routing *and* the Schema
    ///   Registry subject prefix (`{topic_id}-value`, `{topic_id}-key`).
    /// - `topic_name`: the human-readable topic name, used for log lines only.
    /// - `avro_schema_path`: a pinned `.avsc`. When present it is authoritative and the
    ///   registry is updated to match it.
    ///
    /// Returns an error — failing the pipeline at startup — when there is no schema to
    /// publish with, when the registry is unreachable, or when it refuses the
    /// registration. In each of those states the only way to keep publishing would be
    /// to stamp an id that does not describe the bytes, and such a message is
    /// indistinguishable from a correct one until someone reads the values.
    pub async fn new(
        config: &ClientConfig,
        topic_id: &str,
        topic_name: &str,
        context: OAuthContext,
        avro_schema_path: Option<&str>,
        registry_url: Option<&str>,
        timestamp_columns: Vec<TimestampColumnConfig>,
    ) -> Result<Self> {
        let producer: FutureProducer<OAuthContext> = config
            .create_with_context(context)
            .context("Failed to create Kafka producer")?;

        let registry_url = registry_url.ok_or_else(|| anyhow::anyhow!(
            "loopback '{}': no Schema Registry URL is available, so no schema id can be \
             resolved. Every message would have to be stamped with an id no consumer can \
             look up. Set KAFKA_SCHEMA_REGISTRY_URL or register a KafkaAuthProvider that \
             supplies one.",
            topic_name
        ))?;
        let client = SchemaRegistryClient::new(registry_url)
            .with_context(|| format!("loopback '{}': failed to build Schema Registry client", topic_name))?;

        let value_subject = schema_registry::value_subject(topic_id);
        let (avro_schema, schema_id) =
            Self::resolve_schema(&client, &value_subject, topic_name, avro_schema_path).await?;

        // The key is always the Avro primitive `"string"`. Registering it is what lets a
        // consumer deserialize the key at all; without an id the only option is raw
        // bytes, which puts a second, undeclared key framing on the same topic.
        let key_subject = schema_registry::key_subject(topic_id);
        const STRING_SCHEMA_JSON: &str = "\"string\"";
        let key_schema_id = client
            .register_schema(&key_subject, STRING_SCHEMA_JSON)
            .await
            .with_context(|| format!(
                "loopback '{}': could not resolve a key schema id under subject '{}'",
                topic_name, key_subject
            ))?;

        info!(
            topic_id = topic_id,
            topic_name = topic_name,
            value_subject = %value_subject,
            schema_id,
            key_schema_id,
            fields = schema_registry::record_field_count(&avro_schema).unwrap_or(0),
            "Kafka loopback producer ready"
        );

        Ok(Self {
            producer,
            topic: topic_id.to_string(),
            topic_name: topic_name.to_string(),
            avro_schema: Arc::new(avro_schema),
            schema_id,
            key_schema_id,
            timestamp_columns,
            column_check: std::sync::Once::new(),
        })
    }

    /// Steps 1 and 2 of the module-level tree: pick the body, then reconcile it with
    /// the `{topic_id}-value` subject and return the id that names it.
    async fn resolve_schema(
        client: &SchemaRegistryClient,
        value_subject: &str,
        topic_name: &str,
        avro_schema_path: Option<&str>,
    ) -> Result<(AvroSchema, i32)> {
        let on_file = client
            .get_latest_schema_opt(value_subject)
            .await
            .with_context(|| format!(
                "loopback '{}': could not reach the Schema Registry to read subject '{}'",
                topic_name, value_subject
            ))?;

        // ── 1. Which schema describes the data? ──
        let Some(path) = avro_schema_path else {
            // No pinned file: the topic's registered schema is the contract, and the id
            // on file already names it — nothing to reconcile.
            let cached = on_file.ok_or_else(|| anyhow::anyhow!(
                "loopback '{}': no `avro_schema_path` is pinned and subject '{}' does not \
                 exist, so there is no schema to publish with. Deriving one from the Arrow \
                 columns is not supported — it would make the pipeline's column order the \
                 wire contract. Pin a .avsc, or create the topic with its schema attached.",
                topic_name, value_subject
            ))?;
            info!(
                topic = %topic_name,
                subject = %value_subject,
                schema_id = cached.schema_id,
                "Loopback schema resolved from the registry (no pinned file)"
            );
            return Ok((cached.avro_schema, cached.schema_id));
        };

        let schema_json = std::fs::read_to_string(path).with_context(|| format!(
            "loopback '{}': could not read the pinned Avro schema '{}'. It is the declared \
             wire contract for this topic; falling back to anything else would change the \
             bytes without saying so.",
            topic_name, path
        ))?;
        let avro_schema = AvroSchema::parse_str(&schema_json)
            .with_context(|| format!("loopback '{}': pinned Avro schema '{}' is not valid Avro", topic_name, path))?;

        // ── 2. Reconcile with the store ──
        // `describes_same_bytes` is Parsing Canonical Form, not `==` — see its docs for
        // why the derived equality is unusable here. Bodies that compare equal encode
        // identically, so reusing the id already on file is honest.
        match on_file {
            Some(cached) if schema_registry::describes_same_bytes(&cached.avro_schema, &avro_schema) => {
                info!(
                    topic = %topic_name,
                    subject = %value_subject,
                    schema_id = cached.schema_id,
                    path = path,
                    "Pinned schema matches the registered body — using the id already on file"
                );
                return Ok((avro_schema, cached.schema_id));
            }
            Some(cached) => warn!(
                topic = %topic_name,
                subject = %value_subject,
                current_schema_id = cached.schema_id,
                path = path,
                "Pinned schema differs from the registered body — registering the pinned body \
                 and taking the new id. The file is authoritative. Consumers pick up the new \
                 column set at their next restart, not immediately."
            ),
            None => info!(
                topic = %topic_name,
                subject = %value_subject,
                path = path,
                "Subject does not exist yet — registering the pinned schema"
            ),
        }

        let schema_id = client
            .register_schema(value_subject, &schema_json)
            .await
            .with_context(|| format!(
                "loopback '{}': the Schema Registry would not register the pinned schema '{}' \
                 under subject '{}'. Refusing to publish: the only alternative is to stamp an \
                 id that describes different bytes.",
                topic_name, path, value_subject
            ))?;
        info!(topic = %topic_name, subject = %value_subject, schema_id, "Pinned schema registered");
        Ok((avro_schema, schema_id))
    }

    /// One-time report of how the resolved schema lines up with the columns actually
    /// produced, logged on the first batch.
    ///
    /// Neither direction is an error and neither is fixed here: a field with no column
    /// is written empty, a column with no field is dropped. Both are the pipeline
    /// author's business — a pipeline should not be built with an output column set
    /// that disagrees with the schema it publishes under — but both are otherwise
    /// completely silent, so they are stated once.
    fn report_column_alignment(&self, arrow_schema: &arrow::datatypes::Schema) {
        self.column_check.call_once(|| {
            let AvroSchema::Record(ref rec) = *self.avro_schema else { return };
            let missing: Vec<&str> = rec.fields.iter()
                .filter(|f| arrow_schema.column_with_name(&f.name).is_none())
                .map(|f| f.name.as_str())
                .collect();
            let dropped: Vec<&str> = arrow_schema.fields().iter()
                .filter(|f| !rec.fields.iter().any(|af| af.name == *f.name()))
                .map(|f| f.name().as_str())
                .collect();
            if missing.is_empty() && dropped.is_empty() {
                info!(topic = %self.topic_name, fields = rec.fields.len(),
                      "Loopback schema and output columns line up exactly");
                return;
            }
            warn!(
                topic = %self.topic_name,
                schema_id = self.schema_id,
                written_empty = ?missing,
                not_published = ?dropped,
                "Loopback schema and output columns disagree — fields with no column are \
                 written empty, columns with no field are dropped"
            );
        });
    }


    /// Publish a RecordBatch as individual Avro records to the Kafka topic.
    ///
    /// Each record is built by iterating the resolved schema's fields and looking up
    /// matching columns in the batch **by name**, so the pipeline's column order has no
    /// bearing on the bytes. A field with no matching column is written empty.
    pub async fn publish_batch(&self, batch: &RecordBatch) -> Result<u64> {
        let arrow_schema = batch.schema();
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(0);
        }

        // Resolved at startup — see ManagedProducer::new. Nothing here can change it.
        // Borrowed, not Arc-cloned: `self` outlives the batch, so a refcount bump would
        // be two atomics per batch for nothing.
        let avro_schema: &AvroSchema = &self.avro_schema;
        let schema_id = self.schema_id;
        let key_schema_id = self.key_schema_id;

        let mut enqueued = 0u64;
        let mut failed = 0u64;

        // Build a column lookup: schema field name → (col_idx, data_type)
        // This maps the Avro schema fields to Arrow batch columns by name.
        let field_map: Vec<Option<(usize, &DataType)>> = if let AvroSchema::Record(ref record_schema) = *avro_schema {
            record_schema.fields.iter().map(|avro_field| {
                arrow_schema.column_with_name(&avro_field.name).map(|(idx, field)| {
                    (idx, field.data_type())
                })
            }).collect()
        } else {
            // Fallback: positional mapping
            (0..arrow_schema.fields().len())
                .map(|i| Some((i, arrow_schema.field(i).data_type())))
                .collect()
        };

        // Pre-extract the key column (column 0, typically msid)
        let key_col = if !arrow_schema.fields().is_empty() {
            Some(batch.column(0))
        } else {
            None
        };

        let named_schemas = collect_named_schemas(avro_schema);

        // ── Fast-path: _avro_datum passthrough ──
        // If the batch has a single _avro_datum binary column (from avro_translate stage),
        // skip all per-field coercion and forward the pre-serialized bytes directly.
        let avro_datum_col_idx = arrow_schema.fields().iter()
            .position(|f| f.name() == crate::engine::stages::avro_translate::AVRO_DATUM_COLUMN);

        if let Some(datum_idx) = avro_datum_col_idx {
            let datum_col = batch.column(datum_idx);
            let binary_arr = datum_col.as_any()
                .downcast_ref::<arrow::array::BinaryArray>()
                .expect("_avro_datum column must be BinaryArray");

            // Build a Confluent-encoded empty string key once per batch.
            // key_schema_id is always a real id — startup fails otherwise — so there is
            // no unframed-key branch to fall into.
            let encoded_key = encode_key(key_schema_id, String::new());

            for row_idx in 0..num_rows {
                if binary_arr.is_null(row_idx) {
                    failed += 1;
                    continue;
                }
                let datum = binary_arr.value(row_idx);

                // Build Confluent wire format: [0x00][schema_id BE][datum]
                let mut payload = Vec::with_capacity(5 + datum.len());
                payload.push(0x00);
                payload.extend_from_slice(&(schema_id as u32).to_be_bytes());
                payload.extend_from_slice(datum);

                let kafka_record = FutureRecord::to(&self.topic)
                    .payload(&payload)
                    .key(&encoded_key);

                match self.producer.send(kafka_record, rdkafka::util::Timeout::Never).await {
                    Ok(_) => enqueued += 1,
                    Err((e, _)) => {
                        failed += 1;
                        if failed <= 3 {
                            warn!(error = %e, row = row_idx, "Loopback: Kafka send failed (_avro_datum)");
                        }
                    }
                }
            }

            if failed > 3 {
                warn!(total_failed = failed, topic = %self.topic, "Loopback failures (_avro_datum, suppressed)");
            }
            tracing::trace!(topic = %self.topic, rows = num_rows, enqueued, "Loopback enqueued (_avro_datum passthrough)");
            return Ok(enqueued);
        }

        // Only meaningful for batches that carry real columns — an `_avro_datum`
        // passthrough batch has exactly one, by design.
        self.report_column_alignment(&arrow_schema);

        let resolved_cols: Vec<ResolvedAvroCol> = batch.columns()
            .iter()
            .zip(arrow_schema.fields().iter())
            .map(|(col, field)| ResolvedAvroCol::resolve(col.as_ref(), field.data_type()))
            .collect();

        // Pre-compute timestamp multipliers per Avro field index — O(F+T), O(1) per row.
        // Indexed by Avro schema field position (fi), not Arrow column index.
        // Multipliers of 1 are filtered to None so the hot path skips the multiply entirely.
        let ts_lookup = compute_avro_ts_multipliers(&self.timestamp_columns);
        let ts_multipliers: Vec<Option<i64>> = if let AvroSchema::Record(ref record_schema) = *avro_schema {
            record_schema.fields.iter().map(|f|
                ts_lookup.get(f.name.as_str()).copied().filter(|&m| m != 1)
            ).collect()
        } else {
            vec![None; arrow_schema.fields().len()]
        };

        // AvroValue::Record requires Vec<(String, AvroValue)> — field names must be owned.
        // apache_avro::Record::new() previously cloned every field name twice per row
        // (once for the fields Vec + once for a lookup HashMap<String, usize>), totalling
        // ~96M String allocs per window flush for a 40-field × 1.2M-row batch.
        //
        // Building AvroValue::Record directly (bypassing Record::new) eliminates the
        // HashMap and one clone, leaving exactly N String clones per row. This is the
        // minimum possible with the current apache_avro API.
        //
        // TODO(ZC-hot): implement a custom Avro binary encoder that writes Arrow columns
        // directly using &str field name references from the schema, eliminating all
        // per-row String allocations. AvroValue is then bypassed entirely.
        let mut messages: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(num_rows);
        for row_idx in 0..num_rows {
            // Build AvroValue::Record directly — no intermediate Record struct or lookup HashMap.
            let avro_value = if let AvroSchema::Record(ref record_schema) = *avro_schema {
                let fields: Vec<(String, AvroValue)> = record_schema.fields.iter().enumerate()
                    .map(|(fi, avro_field)| {
                        let raw_value = match field_map[fi] {
                            Some((col_idx, _dt)) => {
                                let mut v = resolved_cols[col_idx].to_avro(row_idx);
                                if let Some(mult) = ts_multipliers[fi] {
                                    apply_ts_multiplier(&mut v, mult);
                                }
                                v
                            }
                            None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                        };
                        let value = coerce_avro_value_with_names(raw_value, &avro_field.schema, &named_schemas);
                        (avro_field.name.clone(), value)
                    })
                    .collect();
                AvroValue::Record(fields)
            } else {
                // Fallback for non-record schema
                AvroValue::Record(
                    arrow_schema.fields().iter().enumerate()
                        .map(|(col_idx, field)| {
                            let value = resolved_cols[col_idx].to_avro(row_idx);
                            (field.name().clone(), value)
                        })
                        .collect()
                )
            };

            // Serialize value as Confluent wire format:
            // [0x00 magic byte][4-byte schema ID big-endian][avro datum bytes]
            let datum = match apache_avro::to_avro_datum(avro_schema, avro_value) {
                Ok(d) => d,
                Err(e) => {
                    failed += 1;
                    if failed <= 3 {
                        if let AvroSchema::Record(ref rec) = *avro_schema {
                            let field_types: Vec<String> = rec.fields.iter().enumerate().map(|(fi, f)| {
                                let arrow_type = field_map[fi].map(|(_ci, dt)| format!("{:?}", dt)).unwrap_or_else(|| "null".to_string());
                                format!("{}:{}", f.name, arrow_type)
                            }).collect();
                            warn!(error = %e, row = row_idx, fields = %field_types.join(", "), "Loopback: Avro serialization failed — Arrow types for Avro fields");
                        } else {
                            warn!(error = %e, row = row_idx, "Loopback: Avro serialization failed");
                        }
                    }
                    continue;
                }
            };

            let mut payload = Vec::with_capacity(5 + datum.len());
            payload.push(0x00);
            payload.extend_from_slice(&(schema_id as u32).to_be_bytes());
            payload.extend_from_slice(&datum);

            // Build key as Confluent wire format Avro string:
            // [0x00 magic byte][4-byte key schema ID BE][Avro string datum]
            // None (NULL col) and Some("") (empty string) are now distinct at the API level.
            // Both fall back to "" for the Kafka routing key — Kafka has no typed null key concept.
            let key_str = key_col
                .and_then(|c| column_value_to_string(c.as_ref(), row_idx))
                .unwrap_or_default();
            let encoded_key = encode_key(key_schema_id, key_str);

            messages.push((payload, encoded_key));
        }

        // Phase 2: enqueue all messages into rdkafka's internal buffer — fire-and-forget.
        // FutureProducer::send() is SYNCHRONOUS: it copies bytes into rdkafka's buffer
        // immediately and returns an OwnedDeliveryFuture. Dropping the future without
        // awaiting is safe — librdkafka's internal thread delivers in the background.
        let encoded_count = messages.len();
        for (payload, encoded_key) in messages {
            let kafka_record = FutureRecord::to(&self.topic)
                .key(&encoded_key)
                .payload(&payload);

            // Fire-and-forget: enqueue into rdkafka's internal buffer and drop the
            // DeliveryFuture. The FutureProducer's background poll thread batches and
            // delivers messages without blocking this task.
            //
            // Why NOT send().await per row:
            //   send().await waits for the broker ACK on every individual row.
            //   With linger_ms=1000, each row waits ≥1000ms before its single-row
            //   batch is sent. For a 1M-row window this takes ~11 days.
            //   The spawned task holds the Arrow batch alive for that entire duration,
            //   accumulating 150MB per window × N windows → OOM → pod restart loop.
            //
            // send_result() returns Err only if the internal queue is full (QueueFull).
            // All other delivery errors are handled by rdkafka internally.
            match self.producer.send_result(kafka_record) {
                Ok(_delivery_future) => {
                    enqueued += 1;
                    // DeliveryFuture dropped — delivery handled by background poll thread.
                }
                Err((e, _)) => {
                    failed += 1;
                    if failed <= 3 {
                        warn!(error = %e, "Loopback: enqueue failed (queue full)");
                    }
                }
            }
        }

        if failed > 0 {
            warn!(encode_failed = failed, enqueued, topic = %self.topic, "Loopback: some rows failed Avro encoding");
        }

        info!(
            topic = %self.topic,
            rows = num_rows,
            encoded = encoded_count,
            enqueued,
            "Loopback enqueued (fire-and-forget)"
        );

        Ok(enqueued)
    }
}

/// Logged at most once per process by [`encode_key`]; see there for why.
static KEY_ENCODE_FAILURE_WARNED: std::sync::Once = std::sync::Once::new();

/// Encode a Kafka message key in Confluent wire format:
/// `[0x00][4-byte key schema id BE][Avro string datum]`.
///
/// `key_schema_id` always names the Avro `"string"` schema — it is registered at
/// startup and startup fails if it cannot be. Serialising a string to Avro cannot
/// fail, but if it somehow did, writing the raw bytes instead would put a second,
/// undeclared key framing on the topic, so an empty key is used rather than a
/// differently-framed one.
///
/// Called **once per row**, so the failure branch must not log per call: it would
/// format a `String` and emit a line for every row in the batch. The warning is
/// latched to once per process, which is enough to diagnose a condition that applies
/// uniformly to every row or to none of them.
#[inline]
fn encode_key(key_schema_id: i32, key: String) -> Vec<u8> {
    match apache_avro::to_avro_datum(&AvroSchema::String, AvroValue::String(key)) {
        Ok(datum) => {
            let mut buf = Vec::with_capacity(5 + datum.len());
            buf.push(0x00);
            buf.extend_from_slice(&(key_schema_id as u32).to_be_bytes());
            buf.extend_from_slice(&datum);
            buf
        }
        Err(e) => {
            KEY_ENCODE_FAILURE_WARNED.call_once(|| {
                warn!(error = %e, "Loopback: Avro key encoding failed — writing empty keys \
                                   (logged once per process)");
            });
            Vec::new()
        }
    }
}

/// Build an Avro schema from an Arrow schema.
/// All fields are nullable via union ["null", type].
///
/// **Not a production path.** Deriving the wire schema from the Arrow columns made a
/// pipeline's column projection order into the binary contract; the producer now
/// requires a pinned `.avsc` or a registered topic schema. Retained because it is a
/// genuinely useful thing to hand an operator who needs to seed a new topic's schema,
/// and it is exercised by the tests below.
#[allow(dead_code)]
fn arrow_schema_to_avro(arrow_schema: &arrow::datatypes::Schema) -> Result<AvroSchema> {
    let mut fields_json = Vec::new();

    for field in arrow_schema.fields() {
        let avro_type = arrow_type_to_avro_type(field.data_type(), field.name());
        fields_json.push(serde_json::json!({
            "name": field.name(),
            "type": ["null", avro_type],
            "default": null
        }));
    }

    let schema_json = serde_json::json!({
        "type": "record",
        "name": "record",
        "namespace": "org.apache.flink.avro.generated",
        "fields": fields_json
    });

    let schema_str = serde_json::to_string(&schema_json)?;
    AvroSchema::parse_str(&schema_str).context("Failed to parse generated Avro schema")
}

/// Map Arrow DataType to Avro type string.
///
/// `name_hint` seeds the name of any Avro `record` type generated for a
/// `DataType::Struct` — Avro record names must be unique within the schema,
/// so nested calls extend the hint with the field path (e.g. `col_member`).
fn arrow_type_to_avro_type(dt: &DataType, name_hint: &str) -> serde_json::Value {
    match dt {
        DataType::Boolean => serde_json::json!("boolean"),
        DataType::Int32 => serde_json::json!("int"),
        DataType::Int64 => serde_json::json!("long"),
        DataType::Float32 => serde_json::json!("float"),
        DataType::Float64 => serde_json::json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 => serde_json::json!("string"),
        DataType::Timestamp(_, _) => serde_json::json!({
            "type": "long",
            "logicalType": "timestamp-millis"
        }),
        DataType::Dictionary(_, v) if v.as_ref() == &DataType::Utf8 => serde_json::json!("string"),
        DataType::List(item_field) => serde_json::json!({
            "type": "array",
            "items": arrow_type_to_avro_type(item_field.data_type(), &format!("{name_hint}_item"))
        }),
        DataType::Struct(member_fields) => {
            let fields_json: Vec<_> = member_fields.iter().map(|f| {
                let member_hint = format!("{name_hint}_{}", f.name());
                serde_json::json!({
                    "name": f.name(),
                    "type": ["null", arrow_type_to_avro_type(f.data_type(), &member_hint)],
                    "default": null
                })
            }).collect();
            serde_json::json!({
                "type": "record",
                "name": format!("{name_hint}_record"),
                "fields": fields_json
            })
        }
        _ => serde_json::json!("string"),
    }
}

enum ResolvedAvroCol<'a> {
    Bool(&'a BooleanArray),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    F32(&'a Float32Array),
    F64(&'a Float64Array),
    Utf8(&'a StringArray),
    TsSec(&'a TimestampSecondArray),
    TsMs(&'a TimestampMillisecondArray),
    TsUs(&'a TimestampMicrosecondArray),
    TsNs(&'a TimestampNanosecondArray),
    /// Pre-resolved dictionary components — one downcast at resolve() time,
    /// zero per-row overhead. Keys and values borrow directly from the Arrow buffer.
    /// `array` is kept for canonical null checking via `Array::is_null(idx)`, which
    /// correctly handles both parent-level nulls (null buffer) and the no-null case.
    DictU32Utf8 {
        array: &'a DictionaryArray<UInt32Type>,
        keys: &'a UInt32Array,
        values: &'a StringArray,
    },
    /// List<Utf8> arrays (from map_to_array, etc.) serialized to JSON array strings
    ListUtf8(&'a arrow::array::ListArray),
    /// Arrow List<scalar> — serialized as Avro array per row.
    List(&'a ListArray),
    Unknown(&'a dyn Array),
}

impl<'a> ResolvedAvroCol<'a> {
    fn resolve(col: &'a dyn Array, dt: &DataType) -> Self {
        match dt {
            DataType::Boolean => ResolvedAvroCol::Bool(col.as_any().downcast_ref::<BooleanArray>().unwrap()),
            DataType::Int32 => ResolvedAvroCol::I32(col.as_any().downcast_ref::<Int32Array>().unwrap()),
            DataType::Int64 => ResolvedAvroCol::I64(col.as_any().downcast_ref::<Int64Array>().unwrap()),
            DataType::Float32 => ResolvedAvroCol::F32(col.as_any().downcast_ref::<Float32Array>().unwrap()),
            DataType::Float64 => ResolvedAvroCol::F64(col.as_any().downcast_ref::<Float64Array>().unwrap()),
            DataType::Utf8 => ResolvedAvroCol::Utf8(col.as_any().downcast_ref::<StringArray>().unwrap()),
            DataType::Timestamp(TimeUnit::Second, _) => ResolvedAvroCol::TsSec(col.as_any().downcast_ref::<TimestampSecondArray>().unwrap()),
            DataType::Timestamp(TimeUnit::Millisecond, _) => ResolvedAvroCol::TsMs(col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap()),
            DataType::Timestamp(TimeUnit::Microsecond, _) => ResolvedAvroCol::TsUs(col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap()),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => ResolvedAvroCol::TsNs(col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap()),
            DataType::Dictionary(k, v) if k.as_ref() == &DataType::UInt32 && v.as_ref() == &DataType::Utf8 => {
                let dict = col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>().unwrap();
                ResolvedAvroCol::DictU32Utf8 {
                    array: dict,
                    keys: dict.keys(),
                    values: dict.values().as_any().downcast_ref::<StringArray>().unwrap(),
                }
            }
            DataType::List(field) if field.data_type() == &DataType::Utf8 => {
                ResolvedAvroCol::ListUtf8(col.as_any().downcast_ref::<arrow::array::ListArray>().unwrap())
            }
            DataType::List(_) => ResolvedAvroCol::List(col.as_any().downcast_ref::<ListArray>().unwrap()),
            _ => ResolvedAvroCol::Unknown(col),
        }
    }

    fn to_avro(&self, idx: usize) -> AvroValue {
        let is_null = match self {
            ResolvedAvroCol::Bool(a) => a.is_null(idx),
            ResolvedAvroCol::I32(a) => a.is_null(idx),
            ResolvedAvroCol::I64(a) => a.is_null(idx),
            ResolvedAvroCol::F32(a) => a.is_null(idx),
            ResolvedAvroCol::F64(a) => a.is_null(idx),
            ResolvedAvroCol::Utf8(a) => a.is_null(idx),
            ResolvedAvroCol::TsSec(a) => a.is_null(idx),
            ResolvedAvroCol::TsMs(a) => a.is_null(idx),
            ResolvedAvroCol::TsUs(a) => a.is_null(idx),
            ResolvedAvroCol::TsNs(a) => a.is_null(idx),
            ResolvedAvroCol::ListUtf8(a) => a.is_null(idx),
            ResolvedAvroCol::Unknown(a) => a.is_null(idx),
            ResolvedAvroCol::DictU32Utf8 { array, .. } => array.is_null(idx),
            ResolvedAvroCol::List(a) => a.is_null(idx),
        };

        if is_null {
            return AvroValue::Union(0, Box::new(AvroValue::Null));
        }

        let inner = match self {
            ResolvedAvroCol::Bool(a) => AvroValue::Boolean(a.value(idx)),
            ResolvedAvroCol::I32(a) => AvroValue::Int(a.value(idx)),
            ResolvedAvroCol::I64(a) => AvroValue::Long(a.value(idx)),
            ResolvedAvroCol::F32(a) => AvroValue::Float(a.value(idx)),
            ResolvedAvroCol::F64(a) => AvroValue::Double(a.value(idx)),
            ResolvedAvroCol::Utf8(a) => AvroValue::String(a.value(idx).to_string()),
            ResolvedAvroCol::TsSec(a) => AvroValue::TimestampMillis(a.value(idx) * 1000),
            ResolvedAvroCol::TsMs(a) => AvroValue::TimestampMillis(a.value(idx)),
            ResolvedAvroCol::TsUs(a) => AvroValue::TimestampMillis(a.value(idx) / 1000),
            ResolvedAvroCol::TsNs(a) => AvroValue::TimestampMillis(a.value(idx) / 1_000_000),
            ResolvedAvroCol::DictU32Utf8 { keys, values, .. } => {
                let key = keys.value(idx) as usize;
                AvroValue::String(values.value(key).to_string())
            }
            ResolvedAvroCol::ListUtf8(list_arr) => {
                // Serialize List<Utf8> to JSON array string
                let values = list_arr.value(idx);
                let str_values = values.as_any().downcast_ref::<StringArray>().unwrap();
                let mut json = String::with_capacity(str_values.len() * 16);
                json.push('[');
                for i in 0..str_values.len() {
                    if i > 0 { json.push(','); }
                    json.push('"');
                    // Escape JSON special chars
                    for c in str_values.value(i).chars() {
                        match c {
                            '"' => json.push_str("\\\""),
                            '\\' => json.push_str("\\\\"),
                            '\n' => json.push_str("\\n"),
                            '\r' => json.push_str("\\r"),
                            '\t' => json.push_str("\\t"),
                            _ => json.push(c),
                        }
                    }
                    json.push('"');
                }
                json.push(']');
                AvroValue::String(json)
            }
            ResolvedAvroCol::List(list_arr) => {
                let start = list_arr.offsets()[idx] as usize;
                let end = list_arr.offsets()[idx + 1] as usize;
                let values = list_arr.values();
                let items: Vec<AvroValue> = (start..end).map(|i| {
                    arrow_scalar_to_avro(values.as_ref(), i)
                }).collect();
                AvroValue::Array(items)
            }
            ResolvedAvroCol::Unknown(a) => AvroValue::String(format!("{:?}", a)),
        };

        AvroValue::Union(1, Box::new(inner))
    }
}

/// Convert a single scalar element from an Arrow array to an AvroValue.
/// Used by the List serializer to convert each element in a List<scalar> column.
/// Also handles StructArray, enabling List<Struct> → Avro array<record>.
fn arrow_scalar_to_avro(col: &dyn Array, idx: usize) -> AvroValue {
    if col.is_null(idx) {
        return AvroValue::Null;
    }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        return AvroValue::Int(a.value(idx));
    }
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        return AvroValue::Long(a.value(idx));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float32Array>() {
        return AvroValue::Float(a.value(idx));
    }
    if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
        return AvroValue::Double(a.value(idx));
    }
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        return AvroValue::String(a.value(idx).to_string());
    }
    if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        return AvroValue::Boolean(a.value(idx));
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampSecondArray>() {
        return AvroValue::TimestampMillis(a.value(idx) * 1000);
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return AvroValue::TimestampMillis(a.value(idx));
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        return AvroValue::TimestampMillis(a.value(idx) / 1000);
    }
    if let Some(a) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
        return AvroValue::TimestampMillis(a.value(idx) / 1_000_000);
    }
    if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
        if let Some(values) = dict.values().as_any().downcast_ref::<StringArray>() {
            let key = dict.keys().value(idx) as usize;
            return AvroValue::String(values.value(key).to_string());
        }
    }
    // List<Struct> → Avro array<record>: recursively convert each struct member.
    // The StructArray here is the VALUES child of a ListArray — idx is the absolute
    // element index into the concatenated child buffer, not the outer row index.
    if let Some(struct_arr) = col.as_any().downcast_ref::<StructArray>() {
        let fields: Vec<(String, AvroValue)> = struct_arr
            .fields()
            .iter()
            .enumerate()
            .map(|(fi, field)| {
                let member_val = arrow_scalar_to_avro(struct_arr.column(fi).as_ref(), idx);
                (field.name().clone(), member_val)
            })
            .collect();
        return AvroValue::Record(fields);
    }
    warn!(
        arrow_type = ?col.data_type(),
        "arrow_scalar_to_avro: unsupported element type inside List/Struct, encoding as Avro null"
    );
    AvroValue::Null
}

fn column_value_to_string(col: &dyn Array, idx: usize) -> Option<String> {
    if col.is_null(idx) {
        return None; // NULL → None, distinct from Some("") for empty string
    }
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        Some(arr.value(idx).to_string())
    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        Some(arr.value(idx).to_string())
    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        Some(arr.value(idx).to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::Schema as AvroSchema;

    /// Load the source and sink schemas from the schemas/ directory.
    fn load_schemas() -> (AvroSchema, AvroSchema) {
        let source_json = std::fs::read_to_string(
            concat!(env!("CARGO_MANIFEST_DIR"), "/schemas/mobility-metrics-source.avsc")
        ).expect("schema not found — requires schemas/ from rtdp-flexstream-pipelines alongside flexhub");
        let sink_json = std::fs::read_to_string(
            concat!(env!("CARGO_MANIFEST_DIR"), "/schemas/mobility-metrics-sink.avsc")
        ).expect("schema not found — requires schemas/ from rtdp-flexstream-pipelines alongside flexhub");
        let source = AvroSchema::parse_str(&source_json).expect("Failed to parse source schema");
        let sink = AvroSchema::parse_str(&sink_json).expect("Failed to parse sink schema");
        (source, sink)
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_schemas_parse_correctly() {
        let (source, sink) = load_schemas();
        // Both should be Record types
        assert!(matches!(source, AvroSchema::Record(_)));
        assert!(matches!(sink, AvroSchema::Record(_)));
        if let AvroSchema::Record(ref rec) = sink {
            println!("Sink schema has {} top-level fields", rec.fields.len());
            for f in &rec.fields {
                println!("  sink field: {} -> {:?}", f.name, f.schema);
            }
        }
    }

    // NOTE: Full mobility-metrics Avro translation tests (roundtrip, empty arrays,
    // null handling, field type verification) live in avro_translate.rs which uses
    // the correct flat-schema path via simd_json + to_avro_datum.

    use crate::sink::bq_writer::{TimestampColumnConfig, TimestampUnit};
    use arrow::array::{Int64Array, StringArray, StringDictionaryBuilder};
    use arrow::datatypes::{DataType, Field, Schema, UInt32Type};

    // ── NULL / empty-string fidelity tests ──
    //
    // Contract: Arrow NULL → Avro null (Union(0,Null)); Arrow "" → Avro "" (Union(1,String(""))).
    // The coerce path preserves both when the Avro field schema is a nullable union ["null", T],
    // which is the case for every field in l2-ipfix-vs3-usage-metrics.avsc.

    fn nullable_union_string_schema() -> AvroSchema {
        AvroSchema::parse_str(r#"["null","string"]"#).unwrap()
    }

    fn nullable_union_long_schema() -> AvroSchema {
        AvroSchema::parse_str(r#"["null","long"]"#).unwrap()
    }

    #[test]
    fn test_arrow_null_string_produces_avro_null() {
        // Arrow NULL in a StringArray → to_avro → Union(0,Null) → coerce stays Union(0,Null).
        let arr = StringArray::from(vec![None::<&str>]);
        let resolved = ResolvedAvroCol::Utf8(&arr);
        let val = resolved.to_avro(0);
        // no timestamp multiplier applied — plain field
        let schema = nullable_union_string_schema();
        let coerced = coerce_avro_value_with_names(val, &schema, &Default::default());
        assert_eq!(coerced, AvroValue::Union(0, Box::new(AvroValue::Null)),
            "Arrow NULL must survive coercion as Avro null, not be silently converted to empty string");
    }

    #[test]
    fn test_arrow_empty_string_produces_avro_empty_string() {
        // Arrow "" in a StringArray → to_avro → Union(1,String("")) → coerce stays Union(1,String("")).
        let arr = StringArray::from(vec![Some("")]);
        let resolved = ResolvedAvroCol::Utf8(&arr);
        let val = resolved.to_avro(0);
        let schema = nullable_union_string_schema();
        let coerced = coerce_avro_value_with_names(val, &schema, &Default::default());
        assert_eq!(coerced, AvroValue::Union(1, Box::new(AvroValue::String(String::new()))),
            "Arrow empty string must remain empty string, not become null");
    }

    #[test]
    fn test_arrow_null_int64_produces_avro_null() {
        // Arrow NULL in an Int64Array → Union(0,Null) → coerce stays Union(0,Null).
        let arr = Int64Array::from(vec![None::<i64>]);
        let resolved = ResolvedAvroCol::I64(&arr);
        let val = resolved.to_avro(0);
        let schema = nullable_union_long_schema();
        let coerced = coerce_avro_value_with_names(val, &schema, &Default::default());
        assert_eq!(coerced, AvroValue::Union(0, Box::new(AvroValue::Null)),
            "Arrow NULL Int64 must survive coercion as Avro null");
    }

    #[test]
    fn test_arrow_null_ts_column_produces_avro_null_not_zero() {
        // Arrow NULL in a timestamp column declared in timestamp_columns → still Avro null.
        // The apply_ts_multiplier must not touch Union(0,Null).
        let arr = Int64Array::from(vec![None::<i64>]);
        let resolved = ResolvedAvroCol::I64(&arr);
        let mut val = resolved.to_avro(0);
        apply_ts_multiplier(&mut val, 1_000); // simulate win_start seconds → millis
        assert_eq!(val, AvroValue::Union(0, Box::new(AvroValue::Null)),
            "Null timestamp column must remain null after multiplier application");
    }

    #[test]
    fn test_compute_avro_ts_multipliers_seconds() {
        let ts_cols = vec![
            TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds },
        ];
        let m = compute_avro_ts_multipliers(&ts_cols);
        assert_eq!(m.get("win_start"), Some(&1_000i64));
    }

    #[test]
    fn test_compute_avro_ts_multipliers_millis_passthrough() {
        let ts_cols = vec![
            TimestampColumnConfig { name: "win_end".into(), unit: TimestampUnit::Milliseconds },
        ];
        let m = compute_avro_ts_multipliers(&ts_cols);
        assert_eq!(m.get("win_end"), Some(&1i64));
    }

    #[test]
    fn test_apply_ts_multiplier_seconds_to_millis() {
        let mut value = AvroValue::Union(1, Box::new(AvroValue::Long(1000)));
        apply_ts_multiplier(&mut value, 1_000);
        assert_eq!(value, AvroValue::Union(1, Box::new(AvroValue::Long(1_000_000))));
    }

    #[test]
    fn test_apply_ts_multiplier_null_unchanged() {
        let mut value = AvroValue::Union(0, Box::new(AvroValue::Null));
        apply_ts_multiplier(&mut value, 1_000);
        assert_eq!(value, AvroValue::Union(0, Box::new(AvroValue::Null)));
    }

    #[test]
    fn test_resolve_per_column_multipliers_selective() {
        let schema = Schema::new(vec![
            Field::new("win_start", DataType::Int64, true),
            Field::new("count",     DataType::Int64, true),
            Field::new("win_end",   DataType::Int64, true),
        ]);
        let ts_cols = vec![
            TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds },
        ];
        let ts_lookup = compute_avro_ts_multipliers(&ts_cols);
        let per_col: Vec<Option<i64>> = (0..schema.fields().len())
            .map(|i| ts_lookup.get(schema.field(i).name().as_str()).copied().filter(|&m| m != 1))
            .collect();
        assert_eq!(per_col, vec![Some(1_000), None, None]);
    }

    #[test]
    fn test_batch_immutability_after_ts_conversion() {
        let schema = Schema::new(vec![
            Field::new("win_start", DataType::Int64, false),
        ]);
        let original = vec![1000i64, 2000, 3000];
        let batch = arrow::record_batch::RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![std::sync::Arc::new(Int64Array::from(original.clone()))],
        ).unwrap();

        let col = batch.column(0);
        let resolved = ResolvedAvroCol::resolve(col.as_ref(), &DataType::Int64);
        for row in 0..3 {
            let mut raw = resolved.to_avro(row);
            apply_ts_multiplier(&mut raw, 1_000);
            let _ = raw;
        }

        // Original batch is untouched
        let arr = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 1000);
        assert_eq!(arr.value(1), 2000);
        assert_eq!(arr.value(2), 3000);
    }

    // ─── Zero-copy Rule 1: ResolvedAvroCol must borrow, not Arc-clone ───

    #[test]
    fn test_resolved_avro_col_does_not_arc_clone_column() {
        // Rule 1: one copy maximum. ResolvedAvroCol holds &'a dyn Array (a lifetime-bound
        // reference), NOT an Arc clone. Cloning the Arc would increment the strong count
        // and violate the zero-copy guarantee — the batch's buffer would be ref-counted
        // beyond the batch itself, keeping it alive for the duration of the publish loop.
        let arr: std::sync::Arc<Int64Array> = std::sync::Arc::new(Int64Array::from(vec![1i64, 2]));
        let initial_count = std::sync::Arc::strong_count(&arr);

        let col_ref: &dyn Array = arr.as_ref();
        let resolved = ResolvedAvroCol::resolve(col_ref, &DataType::Int64);

        assert_eq!(
            std::sync::Arc::strong_count(&arr), initial_count,
            "ResolvedAvroCol::resolve must borrow &dyn Array, not Arc::clone — zero-copy Rule 1"
        );

        let _ = resolved.to_avro(0);
        assert_eq!(
            std::sync::Arc::strong_count(&arr), initial_count,
            "to_avro must not hold extra Arc references — zero-copy Rule 1"
        );
    }

    #[test]
    fn test_batch_arc_count_unchanged_through_resolved_cols_construction() {
        // Rule 1: building the resolved_cols Vec (as done in publish_batch) must not
        // increment any column Arc strong counts. batch.columns() returns &[Arc<dyn Array>]
        // but we borrow col.as_ref() — no Arc::clone should occur.
        let schema = Schema::new(vec![
            Field::new("mt_mac",   DataType::Utf8,  true),
            Field::new("win_end",  DataType::Int64, true),
            Field::new("latitude", DataType::Float64, true),
        ]);
        let batch = arrow::record_batch::RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![
                std::sync::Arc::new(StringArray::from(vec![Some("AA:BB:CC")])),
                std::sync::Arc::new(Int64Array::from(vec![1_776_979_800i64])),
                std::sync::Arc::new(arrow::array::Float64Array::from(vec![37.7749f64])),
            ],
        ).unwrap();

        let counts_before: Vec<usize> = batch.columns()
            .iter()
            .map(|c| std::sync::Arc::strong_count(c))
            .collect();

        // Simulate what publish_batch does: build resolved_cols from batch columns
        let resolved_cols: Vec<ResolvedAvroCol> = batch.columns()
            .iter()
            .zip(schema.fields().iter())
            .map(|(col, field)| ResolvedAvroCol::resolve(col.as_ref(), field.data_type()))
            .collect();

        let counts_after: Vec<usize> = batch.columns()
            .iter()
            .map(|c| std::sync::Arc::strong_count(c))
            .collect();

        assert_eq!(
            counts_before, counts_after,
            "Building resolved_cols must not Arc-clone any column — zero-copy Rule 1"
        );

        drop(resolved_cols);
        let counts_dropped: Vec<usize> = batch.columns()
            .iter()
            .map(|c| std::sync::Arc::strong_count(c))
            .collect();
        assert_eq!(
            counts_before, counts_dropped,
            "Dropping resolved_cols must restore original Arc counts — zero-copy Rule 1"
        );
    }

    #[test]
    fn test_fire_and_forget_contract_no_batch_ref_held_after_enqueue() {
        // Fire-and-forget contract: after the enqueue loop completes, no extra references
        // to the batch's Arrow buffers should be held. With the old send().await pattern,
        // the batch was kept alive for ~32 hours (per-row delivery wait). With send_result(),
        // the batch is accessed only during serialization and released when publish_batch returns.
        //
        // We test this at the column level: the Arc strong count of a column array must
        // return to its pre-publish value after the serialization loop finishes.
        // (We cannot call publish_batch without a Kafka producer, so we test the invariant
        //  on the ResolvedAvroCol lifecycle that publish_batch depends on.)
        let col_data: std::sync::Arc<Int64Array> = std::sync::Arc::new(
            Int64Array::from(vec![100i64, 200, 300])
        );
        let initial = std::sync::Arc::strong_count(&col_data);

        // Simulate the publish_batch row loop: resolve, iterate, drop
        {
            let col_ref: &dyn Array = col_data.as_ref();
            let resolved = ResolvedAvroCol::resolve(col_ref, &DataType::Int64);
            for i in 0..3 {
                let mut v = resolved.to_avro(i);
                // Simulate timestamp multiplier application
                apply_ts_multiplier(&mut v, 1_000);
                // In fire-and-forget: value is serialized and enqueued here, then dropped
                drop(v);
            }
            // resolved drops here — no Arc ref held beyond this scope
        }

        assert_eq!(
            std::sync::Arc::strong_count(&col_data), initial,
            "After the publish loop exits, all column Arc refs must be released (fire-and-forget contract)"
        );
    }

    // ─── TDD: column_value_to_string NULL vs '' ───

    #[test]
    fn test_column_value_to_string_null_returns_none() {
        let arr = StringArray::from(vec![None::<&str>, Some(""), Some("hello")]);
        let col: &dyn Array = &arr;
        assert_eq!(column_value_to_string(col, 0), None,          "NULL must return None");
        assert_eq!(column_value_to_string(col, 1), Some("".to_string()),      "'' must return Some(\"\")");
        assert_eq!(column_value_to_string(col, 2), Some("hello".to_string()), "value must return Some(value)");
    }

    // ─── TDD: coerce double-multiplication regression ──────────────────────────
    //
    //
    //   - (Long, TimestampMillis)     => TimestampMillis(v * 1000)   ← WRONG
    //   - (TimestampMillis, Long)     => Long(v / 1000)              ← WRONG
    //
    // These arms conflict with the design from commit e6fb61d where
    // `apply_ts_multiplier` (driven by YAML `loopback.timestamp_columns`) is the
    // single source of truth for unit conversion. The coerce step must ONLY wrap
    // types — never perform arithmetic on values.
    //
    // Effect of the bug: every loopback timestamp field ends up 1000× too large
    // on the wire.:
    //   win_start: 1777916460000000  (expected 1777916460000 ms)
    //   win_time:  1777916519999000  (expected 1777916519999 ms)
    //
    // RED tests (fail on current code, pass after removing * 1000 / / 1000):
    //   test_coerce_long_to_timestamp_millis_preserves_value
    //   test_coerce_timestamp_millis_to_long_preserves_value
    //   test_coerce_long_to_timestamp_millis_with_zero
    //   test_loopback_seconds_column_to_timestamp_millis_roundtrip
    //   test_loopback_millis_column_no_multiplier_to_timestamp_millis_roundtrip
    //   test_loopback_production_exact_repro_three_window_fields

    fn nullable_union_timestamp_millis_schema() -> AvroSchema {
        AvroSchema::parse_str(r#"["null",{"type":"long","logicalType":"timestamp-millis"}]"#).unwrap()
    }

    // ── 1. Long → TimestampMillis: coerce must NOT multiply ──────────────────
    // RED on current code: Long(1777916460000) → TimestampMillis(1_777_916_460_000_000)
    // GREEN after fix:     Long(1777916460000) → TimestampMillis(1_777_916_460_000)
    #[test]
    fn test_coerce_long_to_timestamp_millis_preserves_value() {
        let schema = AvroSchema::parse_str(r#"{"type":"long","logicalType":"timestamp-millis"}"#).unwrap();
        let input = AvroValue::Long(1_777_916_460_000i64); // already in ms (output of apply_ts_multiplier)

        let result = coerce_avro_value_with_names(input, &schema, &Default::default());

        assert_eq!(
            result,
            AvroValue::TimestampMillis(1_777_916_460_000i64),
            "coerce(Long(ms), TimestampMillis) must preserve the value as-is — NOT multiply by 1000. \
             apply_ts_multiplier already converted the source unit to ms. \
             Got {:?}, expected TimestampMillis(1_777_916_460_000).",
            result
        );
    }

    // ── 2. TimestampMillis → Long: coerce must NOT divide ────────────────────
    // RED on current code: TimestampMillis(1777916460000) → Long(1_777_916_460)
    // GREEN after fix:     TimestampMillis(1777916460000) → Long(1_777_916_460_000)
    #[test]
    fn test_coerce_timestamp_millis_to_long_preserves_value() {
        let schema = AvroSchema::Long;
        let input = AvroValue::TimestampMillis(1_777_916_460_000i64);

        let result = coerce_avro_value_with_names(input, &schema, &Default::default());

        assert_eq!(
            result,
            AvroValue::Long(1_777_916_460_000i64),
            "coerce(TimestampMillis(ms), Long) must return the ms value unchanged — NOT divide by 1000. \
             Got {:?}, expected Long(1_777_916_460_000).",
            result
        );
    }

    // ── 3. Edge case: zero passes through without distortion ─────────────────
    #[test]
    fn test_coerce_long_to_timestamp_millis_with_zero() {
        let schema = AvroSchema::parse_str(r#"{"type":"long","logicalType":"timestamp-millis"}"#).unwrap();
        let result = coerce_avro_value_with_names(AvroValue::Long(0), &schema, &Default::default());
        assert_eq!(result, AvroValue::TimestampMillis(0),
            "Long(0) → TimestampMillis must be TimestampMillis(0), not TimestampMillis(0*1000)");
    }

    // ── 4. Double → TimestampMillis: Float64 expression columns (post_agg always emits Float64) ──
    // Repro: VS3 L1 RLMAC decoder pipeline derives record_ts via an expression stage
    // (`record_ts = __kafka_timestamp__`). post_agg emits expression columns as Float64,
    // but the loopback Avro schema declares record_ts as timestamp-millis → panic without
    // this coercion. Example value: Double(1778582684006.0).
    #[test]
    fn test_coerce_double_to_timestamp_millis() {
        let schema = AvroSchema::parse_str(r#"{"type":"long","logicalType":"timestamp-millis"}"#).unwrap();
        let result = coerce_avro_value_with_names(
            AvroValue::Double(1_778_582_684_006.0),
            &schema,
            &Default::default(),
        );
        assert_eq!(result, AvroValue::TimestampMillis(1_778_582_684_006i64));
    }

    #[test]
    fn test_coerce_double_to_timestamp_millis_nullable_union() {
        let schema = nullable_union_timestamp_millis_schema();
        let input = AvroValue::Union(1, Box::new(AvroValue::Double(1_778_582_684_006.0)));
        let result = coerce_avro_value_with_names(input, &schema, &Default::default());
        if let AvroValue::Union(_, inner) = result {
            assert_eq!(*inner, AvroValue::TimestampMillis(1_778_582_684_006i64));
        } else {
            panic!("expected Union, got {:?}", result);
        }
    }

    // ── 5. E2E: seconds column in timestamp_columns → correct wire millis ────
    //
    // Simulates the production flow for win_start:
    //   Arrow Int64(seconds) → to_avro → apply_ts_multiplier(×1000) → coerce → wire value
    //
    // Expected wire value: seconds × 1000 (not seconds × 1_000_000).
    //
    // RED on current: to_avro gives Long(1777916460), multiplier gives Long(1777916460000),
    //   then coerce applies * 1000 again → TimestampMillis(1_777_916_460_000_000). WRONG.
    // GREEN after fix: multiplier gives Long(1777916460000), coerce wraps →
    //   TimestampMillis(1777916460000). CORRECT.
    #[test]
    fn test_loopback_seconds_column_to_timestamp_millis_roundtrip() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
        use std::sync::Arc;
        use crate::sink::bq_writer::{TimestampColumnConfig, TimestampUnit};

        let seconds_value = 1_777_916_460i64;
        let expected_ms   = 1_777_916_460_000i64;

        // Build a 1-row Arrow batch: win_start (Int64, seconds)
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("win_start", DataType::Int64, true),
        ]));
        let batch = arrow::record_batch::RecordBatch::try_new(
            arrow_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![Some(seconds_value)]))],
        ).unwrap();

        // Target Avro schema: ["null", timestamp-millis]
        let avro_schema = AvroSchema::parse_str(r#"{
            "type": "record",
            "name": "test",
            "fields": [{"name":"win_start","type":["null",{"type":"long","logicalType":"timestamp-millis"}],"default":null}]
        }"#).unwrap();

        // Simulate the publish_batch inner loop for this one field:
        let ts_cols = vec![TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds }];
        let ts_lookup = compute_avro_ts_multipliers(&ts_cols);
        let named_schemas = collect_named_schemas(&avro_schema);

        let resolved = ResolvedAvroCol::resolve(batch.column(0).as_ref(), &DataType::Int64);

        // Step 1: to_avro → Union(1, Long(seconds))
        let mut v = resolved.to_avro(0);

        // Step 2: apply multiplier ×1000 (seconds → ms)
        let mult = ts_lookup.get("win_start").copied().unwrap();
        assert_eq!(mult, 1_000i64, "seconds multiplier must be 1000");
        apply_ts_multiplier(&mut v, mult);

        // Step 3: coerce against the Avro field schema
        let field_schema = if let AvroSchema::Record(ref rec) = avro_schema {
            rec.fields[0].schema.clone()
        } else { panic!("expected Record schema"); };
        let coerced = coerce_avro_value_with_names(v, &field_schema, &named_schemas);

        // Extract the inner long value from the Union
        let wire_value = match coerced {
            AvroValue::Union(1, inner) => match *inner {
                AvroValue::TimestampMillis(v) => v,
                other => panic!("expected TimestampMillis, got {:?}", other),
            },
            other => panic!("expected Union(1, ...), got {:?}", other),
        };

        assert_eq!(
            wire_value, expected_ms,
            "win_start (seconds={}) after apply_ts_multiplier(×1000) + coerce must be \
             {} ms on wire, not {} (which would be × 1_000_000 = microseconds). \
             The bug introduced by ca2656d applies coerce * 1000 AFTER apply_ts_multiplier \
             already converted to ms — this test catches that double-multiplication.",
            seconds_value, expected_ms, wire_value
        );
    }

    // ── 5. E2E: ms column NOT in timestamp_columns → raw ms value on wire ────
    //
    // Simulates win_time: aggregator outputs win_end * 1000 - 1 (already ms).
    // No entry in timestamp_columns → no apply_ts_multiplier.
    // Coerce must pass the raw ms value through without extra multiplication.
    //
    // RED on current: coerce(Long(1777916519999), TimestampMillis) = TimestampMillis(1_777_916_519_999_000). WRONG.
    // GREEN after fix: TimestampMillis(1777916519999). CORRECT.
    #[test]
    fn test_loopback_millis_column_no_multiplier_to_timestamp_millis_roundtrip() {
        let ms_value      = 1_777_916_519_999i64;
        let expected_wire = 1_777_916_519_999i64; // no multiplication — raw ms passthrough

        let schema = nullable_union_timestamp_millis_schema();
        let named = collect_named_schemas(&schema);

        // Simulate: to_avro for a non-null Int64 column produces Union(1, Long(v))
        let raw = AvroValue::Union(1, Box::new(AvroValue::Long(ms_value)));
        // No apply_ts_multiplier — win_time is NOT in timestamp_columns
        let coerced = coerce_avro_value_with_names(raw, &schema, &named);

        let wire_value = match coerced {
            AvroValue::Union(1, inner) => match *inner {
                AvroValue::TimestampMillis(v) => v,
                other => panic!("expected TimestampMillis inner, got {:?}", other),
            },
            other => panic!("expected Union(1,...), got {:?}", other),
        };

        assert_eq!(
            wire_value, expected_wire,
            "win_time (already ms={}) with NO timestamp_columns entry must reach wire as {} ms, \
             not {} (1000× larger). The coerce function must not apply any unit conversion — \
             that is exclusively the job of apply_ts_multiplier.",
            ms_value, expected_wire, wire_value
        );
    }

    // ── 6. Production exact repro: all three win_* fields ────────────────────
    //
    // Replays the exact values observed in the buggy loopback message and asserts
    // the corrected expected wire values. Uses realistic epoch-seconds values so
    // any future regression shows up immediately in the test output.
    //
    // Buggy observed values:
    //   win_start: 1777916460000000  (microseconds — 1000× too large)
    //   win_end:   1777916520000000  (microseconds — 1000× too large)
    //   win_time:  1777916519999000  (microseconds — 1000× too large)
    //
    // Expected (correct) values:
    //   win_start: 1777916460000  (ms = 1777916460 seconds × 1000)
    //   win_end:   1777916520000  (ms = 1777916520 seconds × 1000)
    //   win_time:  1777916519999  (ms, raw from aggregator: win_end * 1000 - 1)
    #[test]
    fn test_loopback_production_exact_repro_three_window_fields() {
        use crate::sink::bq_writer::{TimestampColumnConfig, TimestampUnit};

        let schema = nullable_union_timestamp_millis_schema();
        let named  = collect_named_schemas(&schema);

        let ts_cols = vec![
            TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds },
            TimestampColumnConfig { name: "win_end".into(),   unit: TimestampUnit::Seconds },
            // win_time NOT in timestamp_columns — already ms in Arrow
        ];
        let ts_lookup = compute_avro_ts_multipliers(&ts_cols);

        let check = |field_name: &str, arrow_int64_value: i64, expected_wire_ms: i64| {
            let mut v = AvroValue::Union(1, Box::new(AvroValue::Long(arrow_int64_value)));
            if let Some(&mult) = ts_lookup.get(field_name) {
                if mult != 1 { apply_ts_multiplier(&mut v, mult); }
            }
            let coerced = coerce_avro_value_with_names(v, &schema, &named);
            let wire = match coerced {
                AvroValue::Union(1, inner) => match *inner {
                    AvroValue::TimestampMillis(v) => v,
                    other => panic!("{}: expected TimestampMillis inner, got {:?}", field_name, other),
                },
                other => panic!("{}: expected Union(1,...), got {:?}", field_name, other),
            };
            assert_eq!(
                wire, expected_wire_ms,
                "{}: expected wire value {} ms but got {} (ratio: {:.0}×). \
                 The ca2656d regression applies coerce * 1000 after apply_ts_multiplier, \
                 causing all window timestamps to appear as microseconds.",
                field_name, expected_wire_ms, wire,
                if expected_wire_ms != 0 { wire as f64 / expected_wire_ms as f64 } else { 0.0 }
            );
        };

        check("win_start", 1_777_916_460i64, 1_777_916_460_000i64);  // seconds → ms
        check("win_end",   1_777_916_520i64, 1_777_916_520_000i64);  // seconds → ms
        check("win_time",  1_777_916_519_999i64, 1_777_916_519_999i64); // already ms, no multiplier
    }

    // ── Loopback Avro auto-schema type contract ───────────────────────────────────
    //
    // Documents the contract that the loopback sink's correctness depends on:
    // an Arrow Int64 field must produce Avro "long" (not "double") in the
    // auto-generated schema. This ensures downstream consumers see the
    // correct Avro type for integer aggregate columns (e.g. incoming_octets).
    //
    // This test already passes (arrow_type_to_avro_type at line ~889 is correct).
    // It is a regression guard: the loopback sink auto-corrects once the aggregator
    // emits Int64 instead of Float64 for SUM/MIN/MAX. If this mapping were ever
    // broken, downstream schema mismatches would corrupt all loopback consumers.
    #[test]
    fn test_arrow_int64_field_emits_avro_long_not_double() {
        let schema = arrow::datatypes::Schema::new(vec![
            Field::new("incoming_octets", DataType::Int64, true),
            Field::new("fl_avg_flow_kbps", DataType::Float64, true),
            Field::new("airline", DataType::Utf8, true),
        ]);

        let avro = arrow_schema_to_avro(&schema)
            .expect("auto-schema generation must succeed");

        let avro_json = serde_json::to_string(&avro).unwrap();

        // incoming_octets must map to "long" (Int64 → Avro long), not "double".
        assert!(
            avro_json.contains("\"incoming_octets\""),
            "auto-schema must include incoming_octets field"
        );

        // The Avro schema is a Record; each field is {"name":"...","type":[...]}.
        // Parse it and check field-by-field for exactness.
        if let AvroSchema::Record(ref rec) = avro {
            let oct_field = rec.fields.iter().find(|f| f.name == "incoming_octets")
                .expect("incoming_octets field must exist in auto-schema");
            // The field schema is a nullable union: ["null","long"] — not "double".
            let field_json = serde_json::to_string(&oct_field.schema).unwrap();
            assert!(
                field_json.contains("long") && !field_json.contains("double"),
                "incoming_octets must be Avro 'long' (from Arrow Int64), got: {}. \
                 If this field appears as 'double', the loopback will publish incorrect \
                 Avro types to downstream consumers after the aggregator fix.",
                field_json
            );

            let kbps_field = rec.fields.iter().find(|f| f.name == "fl_avg_flow_kbps")
                .expect("fl_avg_flow_kbps field must exist in auto-schema");
            let kbps_json = serde_json::to_string(&kbps_field.schema).unwrap();
            assert!(
                kbps_json.contains("double"),
                "fl_avg_flow_kbps must be Avro 'double' (from Arrow Float64), got: {}",
                kbps_json
            );
        } else {
            panic!("auto-generated Avro schema must be a Record, got: {}", avro_json);
        }
    }

    // ── Dictionary(UInt32, Utf8) → Avro string regression tests ──────────────
    //
    // H3 enrichment columns (h3_4, h3_5, h3_6) are Dictionary(UInt32, Utf8).
    // Before the fix, ResolvedAvroCol::Unknown debug-formatted the entire
    // DictionaryArray as a single string instead of extracting per-row cell IDs.

    #[test]
    fn test_dict_u32_utf8_produces_avro_string_per_row() {
        let mut builder: StringDictionaryBuilder<UInt32Type> = StringDictionaryBuilder::new();
        builder.append_value("842a107ffffffff");
        builder.append_value("842a88dffffffff");
        builder.append_value("842a107ffffffff"); // duplicate → same dict key
        let dict_arr = builder.finish();

        let dict_ref: &dyn Array = &dict_arr;
        let dt = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let resolved = ResolvedAvroCol::resolve(dict_ref, &dt);

        // Row 0
        let v0 = resolved.to_avro(0);
        assert_eq!(
            v0,
            AvroValue::Union(1, Box::new(AvroValue::String("842a107ffffffff".into()))),
            "Row 0 must produce the individual H3 cell string, not a debug dump"
        );

        // Row 1
        let v1 = resolved.to_avro(1);
        assert_eq!(
            v1,
            AvroValue::Union(1, Box::new(AvroValue::String("842a88dffffffff".into()))),
        );

        // Row 2 (duplicate of row 0 — same dictionary key)
        let v2 = resolved.to_avro(2);
        assert_eq!(
            v2,
            AvroValue::Union(1, Box::new(AvroValue::String("842a107ffffffff".into()))),
            "Duplicate dict entries must still resolve to the correct string"
        );
    }

    #[test]
    fn test_dict_u32_utf8_null_produces_avro_null() {
        let mut builder: StringDictionaryBuilder<UInt32Type> = StringDictionaryBuilder::new();
        builder.append_value("842a107ffffffff");
        builder.append_null();
        let dict_arr = builder.finish();

        let dict_ref: &dyn Array = &dict_arr;
        let dt = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let resolved = ResolvedAvroCol::resolve(dict_ref, &dt);

        // Row 0: valid
        let v0 = resolved.to_avro(0);
        assert_eq!(
            v0,
            AvroValue::Union(1, Box::new(AvroValue::String("842a107ffffffff".into()))),
        );

        // Row 1: null
        let v1 = resolved.to_avro(1);
        assert_eq!(
            v1,
            AvroValue::Union(0, Box::new(AvroValue::Null)),
            "Null dictionary entry must produce Avro null"
        );
    }

    #[test]
    fn test_dict_u32_utf8_avro_schema_maps_to_string() {
        let dt = DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8));
        let avro_type = arrow_type_to_avro_type(&dt, "col");
        assert_eq!(avro_type, serde_json::json!("string"),
            "Dictionary(UInt32, Utf8) must map to Avro 'string' type");
    }

    #[test]
    fn test_list_int32_to_avro_array() {
        use arrow::array::{Int32Builder, ListBuilder};

        // Build List<Int32>: [[1, 2, 3], [], [4]]
        let mut list_builder = ListBuilder::new(Int32Builder::new());
        list_builder.values().append_value(1);
        list_builder.values().append_value(2);
        list_builder.values().append_value(3);
        list_builder.append(true);
        list_builder.append(true); // Empty list
        list_builder.values().append_value(4);
        list_builder.append(true);
        let list_array = list_builder.finish();

        let resolved = ResolvedAvroCol::List(&list_array);

        // to_avro wraps non-null values in the nullable Avro union (Union(1, ..)),
        // matching the contract used for every scalar column.
        // Row 0: [1, 2, 3]
        let v0 = resolved.to_avro(0);
        assert_eq!(
            v0,
            AvroValue::Union(1, Box::new(AvroValue::Array(vec![
                AvroValue::Int(1),
                AvroValue::Int(2),
                AvroValue::Int(3),
            ])))
        );

        // Row 1: []
        let v1 = resolved.to_avro(1);
        assert_eq!(v1, AvroValue::Union(1, Box::new(AvroValue::Array(vec![]))));

        // Row 2: [4]
        let v2 = resolved.to_avro(2);
        assert_eq!(v2, AvroValue::Union(1, Box::new(AvroValue::Array(vec![AvroValue::Int(4)]))));
    }

    #[test]
    fn test_list_string_to_avro_array() {
        use arrow::array::{ListBuilder, StringBuilder};

        // Build List<String>: [["a", "b"], ["c"]]
        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder.values().append_value("a");
        list_builder.values().append_value("b");
        list_builder.append(true);
        list_builder.values().append_value("c");
        list_builder.append(true);
        let list_array = list_builder.finish();

        let resolved = ResolvedAvroCol::List(&list_array);

        // Row 0: ["a", "b"]
        let v0 = resolved.to_avro(0);
        assert_eq!(
            v0,
            AvroValue::Union(1, Box::new(AvroValue::Array(vec![
                AvroValue::String("a".to_string()),
                AvroValue::String("b".to_string()),
            ])))
        );

        // Row 1: ["c"]
        let v1 = resolved.to_avro(1);
        assert_eq!(v1, AvroValue::Union(1, Box::new(AvroValue::Array(vec![AvroValue::String("c".to_string())]))));
    }

    #[test]
    fn test_list_float64_to_avro_array() {
        use arrow::array::{Float64Builder, ListBuilder};

        // Build List<Float64>: [[1.5, 2.5], [3.5]]
        let mut list_builder = ListBuilder::new(Float64Builder::new());
        list_builder.values().append_value(1.5);
        list_builder.values().append_value(2.5);
        list_builder.append(true);
        list_builder.values().append_value(3.5);
        list_builder.append(true);
        let list_array = list_builder.finish();

        let resolved = ResolvedAvroCol::List(&list_array);

        // Row 0: [1.5, 2.5]
        let v0 = resolved.to_avro(0);
        assert_eq!(
            v0,
            AvroValue::Union(1, Box::new(AvroValue::Array(vec![
                AvroValue::Double(1.5),
                AvroValue::Double(2.5),
            ])))
        );

        // Row 1: [3.5]
        let v1 = resolved.to_avro(1);
        assert_eq!(v1, AvroValue::Union(1, Box::new(AvroValue::Array(vec![AvroValue::Double(3.5)]))));
    }

    #[test]
    fn test_list_schema_mapping() {
        // List<Int32> → {"type": "array", "items": "int"}
        let dt_int32 = DataType::List(Arc::new(Field::new("item", DataType::Int32, false)));
        let avro_int32 = arrow_type_to_avro_type(&dt_int32, "col");
        assert_eq!(
            avro_int32,
            serde_json::json!({"type": "array", "items": "int"})
        );

        // List<String> → {"type": "array", "items": "string"}
        let dt_string = DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)));
        let avro_string = arrow_type_to_avro_type(&dt_string, "col");
        assert_eq!(
            avro_string,
            serde_json::json!({"type": "array", "items": "string"})
        );

        // List<Float64> → {"type": "array", "items": "double"}
        let dt_float64 = DataType::List(Arc::new(Field::new("item", DataType::Float64, false)));
        let avro_float64 = arrow_type_to_avro_type(&dt_float64, "col");
        assert_eq!(
            avro_float64,
            serde_json::json!({"type": "array", "items": "double"})
        );
    }

    /// Regression test: a List<Struct> column's generated Avro schema must declare
    /// a `record` type (matching what arrow_scalar_to_avro actually encodes), not
    /// fall through to "string". Encodes a real value through apache_avro to prove
    /// schema and value agree — this is the only way to catch a schema/value mismatch,
    /// since both sides independently return a "valid-looking" Avro type on their own.
    #[test]
    fn test_struct_column_schema_matches_encoded_value() {
        use arrow::array::{Int32Array, StringArray, StructArray};
        use arrow::datatypes::{Field, Fields};

        let struct_fields = Fields::from(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("count", DataType::Int32, true),
        ]);
        let struct_dt = DataType::Struct(struct_fields.clone());

        // Schema side: must produce a record type, not "string".
        let avro_type = arrow_type_to_avro_type(&struct_dt, "members");
        assert_eq!(
            avro_type["type"], "record",
            "List<Struct> member type must be an Avro record, got: {avro_type}"
        );

        let list_dt = DataType::List(Arc::new(Field::new("item", struct_dt.clone(), true)));
        let outer_avro_type = arrow_type_to_avro_type(&list_dt, "members");
        assert_eq!(outer_avro_type["type"], "array");
        assert_eq!(outer_avro_type["items"]["type"], "record");

        let full_schema_json = serde_json::json!({
            "type": "record",
            "name": "record",
            "namespace": "org.apache.flink.avro.generated",
            "fields": [
                { "name": "members", "type": ["null", outer_avro_type], "default": null }
            ]
        });
        let avro_schema = AvroSchema::parse_str(&full_schema_json.to_string())
            .expect("generated struct schema must parse");

        // Value side: build a real List<Struct> Arrow array and encode via the
        // same path arrow_scalar_to_avro uses for struct members.
        let names = StringArray::from(vec![Some("a"), Some("b")]);
        let counts = Int32Array::from(vec![Some(1), Some(2)]);
        let struct_array = StructArray::new(
            struct_fields,
            vec![Arc::new(names), Arc::new(counts)],
            None,
        );

        // Construct the List<Struct> directly from offsets — a single list row
        // containing both struct elements — mirroring array_collect's output shape.
        let offsets = arrow::buffer::OffsetBuffer::new(vec![0i32, 2].into());
        let list_array = arrow::array::ListArray::new(
            Arc::new(Field::new("item", struct_dt, true)),
            offsets,
            Arc::new(struct_array),
            None,
        );

        let member_fields = list_array.values().as_any().downcast_ref::<StructArray>().unwrap();
        let row0_value = arrow_scalar_to_avro(member_fields, 0);
        let avro_value = AvroValue::Array(vec![row0_value]);

        // The real assertion: encoding against the generated schema must succeed.
        // Before the fix, the schema said "array<string>" while the value was
        // "array<record>" and this resolve/encode would fail.
        let members_field_schema = match &avro_schema {
            AvroSchema::Record(r) => r.fields[0].schema.clone(),
            _ => panic!("expected record schema"),
        };
        let resolved = avro_value.resolve(&members_field_schema);
        assert!(
            resolved.is_ok(),
            "struct array value failed to resolve against its own generated schema: {:?}",
            resolved.err()
        );
    }
}
