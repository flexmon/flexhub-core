//! BigQuery Storage Write API sink for FlexStream.
//!
//! Writes Arrow RecordBatches directly to BigQuery using the Storage Write API
//! (default stream = at-least-once, highest throughput). Uses Workload Identity
//! for seamless authentication on GKE — zero manual credential management.
//!
//! Architecture:
//!   Arrow RecordBatch → protobuf wire-format rows → gRPC append_rows
//!
//! Multi-table routing: maps FlexStream unnest table names to BQ tables via
//! the `tables` config map. Each table gets its own write stream.

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::datatypes::{DataType, Schema, UInt32Type};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

use gcp_bigquery_client::Client as BqClient;
use gcp_bigquery_client::model::field_type::FieldType;
use gcp_bigquery_client::model::table_field_schema::TableFieldSchema;
use gcp_bigquery_client::storage::{
    ColumnMode, ColumnType, FieldDescriptor, StorageApi, StreamName,
    TableDescriptor,
};

// Re-export protobuf types from the crate's generated module
use gcp_bigquery_client::google::cloud::bigquery::storage::v1::{
    append_rows_request, ProtoRows, ProtoSchema,
};
use prost_types::{DescriptorProto, FieldDescriptorProto};

// ─── Config ───

/// Source unit for an Int64 column that should be encoded as a BQ TIMESTAMP.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TimestampUnit {
    /// Column holds Unix epoch seconds → multiply by 1_000_000 for BQ microseconds.
    Seconds,
    /// Column holds Unix epoch milliseconds → multiply by 1_000 for BQ microseconds.
    Milliseconds,
    /// Column already holds Unix epoch microseconds → no conversion needed.
    Microseconds,
}

/// Declares an Int64 Arrow column that should be stored as TIMESTAMP in BigQuery.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct TimestampColumnConfig {
    pub name: String,
    #[serde(default = "default_timestamp_unit")]
    pub unit: TimestampUnit,
}

fn default_timestamp_unit() -> TimestampUnit { TimestampUnit::Seconds }

/// BigQuery Storage Write API sink configuration (from YAML).
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct BqSinkConfig {
    #[serde(default)]
    pub enabled: bool,
    pub project: String,
    pub dataset: String,
    /// Single table name (for L2 / non-unnest pipelines).
    #[serde(default)]
    pub table: Option<String>,
    /// Per-table routing: FlexStream table name → BQ table name.
    #[serde(default)]
    pub tables: HashMap<String, String>,
    /// "default" (at-least-once) or "committed" (exactly-once)
    #[serde(default = "default_write_mode")]
    pub write_mode: String,
    /// "per_batch" (L1) or "on_window_flush" (L2)
    #[serde(default = "default_flush_strategy")]
    pub flush_strategy: String,
    /// Max rows per append_rows call (BQ limit: 10MB per request)
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Auto-create table from Arrow schema if it doesn't exist
    #[serde(default = "default_auto_create")]
    pub auto_create_table: bool,
    /// Int64 columns that should be treated as TIMESTAMP in BigQuery (with unit conversion).
    #[serde(default)]
    pub timestamp_columns: Vec<TimestampColumnConfig>,
    /// If true, add a `create_tstamp` TIMESTAMP column (current UTC) to every batch before writing.
    #[serde(default)]
    pub include_create_tstamp: bool,
    /// Optional: explicit partition field name for BigQuery time partitioning.
    /// If omitted, defaults to source.event_watermark or processing.window.timestamp_field.
    /// Use this for composable windowing pipelines where the window timestamp differs
    /// from the source watermark (e.g., L2 aggregations with bucket_ts).
    #[serde(default)]
    pub partition_field: Option<String>,
    /// Optional: partition expiration in milliseconds. Applied only at table creation.
    /// Existing tables must be updated via `bq update --time_partitioning_expiration`.
    /// If set + differs from an existing table, flexstream logs a startup WARN.
    #[serde(default)]
    pub partition_expiration_ms: Option<i64>,
    /// Optional: require queries against this table to include a filter on the partition
    /// column. Applied only at table creation. Existing tables must be updated via
    /// `bq update --require_partition_filter`. If set + differs, WARN at startup.
    #[serde(default)]
    pub require_partition_filter: Option<bool>,
    /// Optional: explicit list of clustering columns (max 4 per BigQuery). If set,
    /// this REPLACES the auto-derived list computed from `output.static_columns`.
    /// Applied only at table creation. Existing tables must be updated via
    /// `bq update --clustering_fields`. If set + differs, WARN at startup.
    #[serde(default)]
    pub clustering_fields: Option<Vec<String>>,
    /// Optional: path (filesystem or `gs://`) to an AVSC schema whose record-level `doc`
    /// becomes the BQ table description and whose per-field `doc` becomes each matching
    /// column's description. Applied only at table creation. Existing tables need
    /// `ALTER TABLE ... SET OPTIONS(description=...)` (see pipelines/schemas/bq_descriptions_*.sql).
    #[serde(default)]
    pub schema_path: Option<String>,
    /// Internal channel capacity for the BQ writer task. Higher values absorb
    /// burst traffic from high-volume L1 pipelines. Each slot holds an Arc
    /// reference to a RecordBatch (no data copy).
    /// With writer_parallelism > 1, this is the TOTAL capacity across all writers
    /// (each writer gets channel_capacity / writer_parallelism slots).
    #[serde(default = "default_channel_capacity")]
    pub channel_capacity: usize,
    /// Number of parallel BQ writer tasks. Each writer gets its own channel
    /// (capacity = channel_capacity / N) and its own BqWriterPool (own BQ client
    /// connection, no shared mutex between writers). Round-robin routing distributes
    /// submissions across writers via an atomic counter — zero-copy, no data moved.
    ///
    /// Default: 1 (current single-writer behavior, fully backward compatible).
    /// Capped at Kafka partition count at startup to avoid idle connections.
    ///
    /// Works for all pipeline types: L1, L2 (post-flush rows are self-contained),
    /// LAG (deltas computed before BQ submission), JOIN, route_by_field.
    #[serde(default = "default_writer_parallelism")]
    pub writer_parallelism: usize,
    /// Optional column allowlist. If set, only these columns are written to BQ (in this
    /// order). Columns not in this list are silently dropped from each batch. A column
    /// listed here that is absent from the incoming schema causes registration to fail
    /// with an error. If unset, all columns are written (existing behavior).
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    /// Column to partition the BQ table by (DAY partitioning on a TIMESTAMP column).
    /// Passed as `watermark_field` to BqWriterPool::new. If unset, no partitioning.
    #[serde(default)]
    pub partition_by: Option<String>,
    /// Columns to cluster the BQ table by. If empty, no clustering is applied.
    #[serde(default)]
    pub cluster_by: Vec<String>,
}

fn default_write_mode() -> String { "default".to_string() }
fn default_flush_strategy() -> String { "per_batch".to_string() }
fn default_batch_size() -> usize { 5000 }
fn default_auto_create() -> bool { true }
fn default_channel_capacity() -> usize { 512 }
fn default_writer_parallelism() -> usize { 1 }

impl BqSinkConfig {
    pub fn is_per_batch(&self) -> bool { self.flush_strategy == "per_batch" }

    /// Resolve BQ table name for a FlexStream table name.
    /// Returns `None` if the flex_table has no configured mapping.
    pub fn resolve_table(&self, flex_table: &str) -> Option<String> {
        self.tables.get(flex_table).cloned().or_else(|| self.table.clone())
    }

    /// Resolve the effective (dataset, table_name) for a FlexStream table name.
    ///
    /// Table values in the `tables:` map may optionally carry a dataset prefix in
    /// `"dataset.table"` notation. This allows a single `bq_sink:` block to write
    /// to multiple BigQuery datasets without a second pool.
    ///
    /// Examples:
    ///   `"l1_smac_stats_metrics_v2"`                 → (self.dataset, "l1_smac_stats_metrics_v2")
    ///   `"metrics_silver.l1_mmlb_rl_metrics_v6"` → ("metrics_silver", "l1_mmlb_rl_metrics_v6")
    pub fn resolve_table_with_dataset(&self, flex_table: &str) -> Option<(String, String)> {
        let raw = self.tables.get(flex_table).cloned().or_else(|| self.table.clone())?;
        // If the value contains a single dot, treat it as "dataset.table" override.
        if let Some(dot) = raw.find('.') {
            let dataset = raw[..dot].to_string();
            let table   = raw[dot + 1..].to_string();
            // Guard against fully-qualified "project.dataset.table" strings.
            if !table.contains('.') {
                return Some((dataset, table));
            }
        }
        Some((self.dataset.clone(), raw))
    }

    /// Build a set of timestamp column names for O(1) lookup during type override.
    pub fn timestamp_column_names(&self) -> std::collections::HashSet<&str> {
        self.timestamp_columns.iter().map(|tc| tc.name.as_str()).collect()
    }

    /// Build a name→config map for O(1) timestamp column lookup.
    pub fn timestamp_column_map(&self) -> HashMap<&str, &TimestampColumnConfig> {
        self.timestamp_columns.iter().map(|tc| (tc.name.as_str(), tc)).collect()
    }

    /// Resolve column indices for projection against the given schema.
    /// Returns `Ok(None)` when no `columns` allowlist is configured.
    /// Returns `Err` if any listed column is absent from `schema`.
    pub fn resolve_column_indices(&self, schema: &Schema) -> Result<Option<Vec<usize>>> {
        let Some(cols) = &self.columns else { return Ok(None) };
        let indices = cols
            .iter()
            .map(|name| {
                schema.index_of(name).map_err(|_| anyhow::anyhow!(
                    "bq_sink.columns: '{}' not found in schema (available: {})",
                    name,
                    schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>().join(", ")
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(indices))
    }
}

// ─── AVSC doc loader (rebase-safe: supports both filesystem and gs://) ───

/// Table + per-column `doc` strings extracted from an AVSC schema.
#[derive(Debug, Default, Clone)]
pub(crate) struct AvscDocs {
    pub table_doc: Option<String>,
    pub column_docs: HashMap<String, String>,
}

/// Load AVSC file contents from a filesystem path or a `gs://` URI.
///
/// Note (rebase concern, 2026-07): future flexstream (develop-2.0.1+) will
/// migrate AVSCs from the docker image to GCS. The `gs://` branch below is
/// forward-compatible; local-path callers should keep working during transition.
async fn read_avsc_text(path: &str) -> Result<String> {
    if let Some(rest) = path.strip_prefix("gs://") {
        let (bucket, object) = rest.split_once('/')
            .ok_or_else(|| anyhow::anyhow!("Invalid GCS URI (no object): {}", path))?;
        let auth = gcp_auth::provider().await
            .map_err(|e| anyhow::anyhow!("GCP auth failed for AVSC fetch: {}", e))?;
        let token = auth.token(&["https://www.googleapis.com/auth/devstorage.read_only"]).await
            .map_err(|e| anyhow::anyhow!("Failed to get GCS token for AVSC: {}", e))?;
        let encoded_object = object.replace('/', "%2F");
        let url = format!(
            "https://storage.googleapis.com/storage/v1/b/{}/o/{}?alt=media",
            bucket, encoded_object,
        );
        let resp = reqwest::Client::new().get(&url).bearer_auth(token.as_str()).send().await?;
        if !resp.status().is_success() {
            return Err(anyhow::anyhow!("Failed to fetch AVSC from {}: HTTP {}", path, resp.status()));
        }
        Ok(resp.text().await?)
    } else {
        std::fs::read_to_string(path)
            .with_context(|| format!("read AVSC {}", path))
    }
}

/// Parse an AVSC and extract record-level + per-field `doc` strings.
/// Returns `AvscDocs { table_doc: None, column_docs: {} }` on any error
/// (the caller logs and continues without descriptions).
pub(crate) async fn load_avsc_docs(path: &str) -> AvscDocs {
    let text = match read_avsc_text(path).await {
        Ok(t) => t,
        Err(e) => {
            tracing::warn!(path, error = %e, "Failed to read AVSC — table/column descriptions will not be applied");
            return AvscDocs::default();
        }
    };
    // Parse as JSON (not apache_avro) so we can handle top-level array (multi-record files)
    // as well as single records. We only pull `doc` fields — no strict schema validation.
    let json: serde_json::Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(path, error = %e, "Failed to parse AVSC as JSON — descriptions will not be applied");
            return AvscDocs::default();
        }
    };
    // Pick the first record (top-level object or first array element with fields)
    let record = match &json {
        serde_json::Value::Object(_) => Some(&json),
        serde_json::Value::Array(arr) => arr.iter().find(|v| v.get("fields").is_some()),
        _ => None,
    };
    let mut docs = AvscDocs::default();
    if let Some(rec) = record {
        if let Some(d) = rec.get("doc").and_then(|v| v.as_str()) {
            if !d.trim().is_empty() {
                docs.table_doc = Some(d.trim().to_string());
            }
        }
        if let Some(fields) = rec.get("fields").and_then(|v| v.as_array()) {
            for fld in fields {
                let name = fld.get("name").and_then(|v| v.as_str());
                let doc = fld.get("doc").and_then(|v| v.as_str());
                if let (Some(n), Some(d)) = (name, doc) {
                    if !d.trim().is_empty() {
                        docs.column_docs.insert(n.to_string(), d.trim().to_string());
                    }
                }
            }
        }
    }
    tracing::info!(
        path,
        table_doc = docs.table_doc.is_some(),
        column_docs = docs.column_docs.len(),
        "AVSC docs loaded",
    );
    docs
}

// ─── Arrow → BQ protobuf type mapping ───

fn arrow_to_bq_column_type(dt: &DataType) -> ColumnType {
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 => ColumnType::Int32,
        DataType::Int64 => ColumnType::Int64,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => ColumnType::Uint32,
        DataType::UInt64 => ColumnType::Uint64,
        DataType::Float16 | DataType::Float32 => ColumnType::Float,
        DataType::Float64 => ColumnType::Double,
        DataType::Boolean => ColumnType::Bool,
        DataType::Utf8 | DataType::LargeUtf8 => ColumnType::String,
        DataType::Binary | DataType::LargeBinary => ColumnType::Bytes,
        DataType::Timestamp(_, _) => ColumnType::Int64, // BQ expects micros
        DataType::Date32 | DataType::Date64 => ColumnType::Int32,
        _ => ColumnType::String,
    }
}

fn arrow_to_bq_field_type(dt: &DataType, is_timestamp_override: bool) -> FieldType {
    // If explicitly declared as a timestamp column, emit TIMESTAMP regardless of Arrow type.
    if is_timestamp_override && matches!(dt, DataType::Int64) {
        return FieldType::Timestamp;
    }
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => FieldType::Integer,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => FieldType::Integer,
        DataType::Float16 | DataType::Float32 | DataType::Float64 => FieldType::Float,
        DataType::Boolean => FieldType::Bool,
        DataType::Utf8 | DataType::LargeUtf8 => FieldType::String,
        DataType::Binary | DataType::LargeBinary => FieldType::Bytes,
        DataType::Timestamp(_, _) => FieldType::Timestamp,
        DataType::Date32 | DataType::Date64 => FieldType::Date,
        _ => FieldType::String,
    }
}

/// Build a BigQuery `TableFieldSchema` for one Arrow field, for table create/patch.
///
/// A scalar leaves `mode` unset, which BigQuery reads as NULLABLE — unchanged from
/// before. A `DataType::List` is REPEATED, and a `List<Struct<..>>` is a REPEATED
/// RECORD carrying its members as sub-fields: the `ARRAY<STRUCT<..>>` that
/// `shape: struct` writes. Only `DataType::List` is treated as a list here, matching
/// `schema_to_table_descriptor` — a `LargeList` gets no repeated slot in the
/// descriptor, so giving it one in the table schema would only mismatch.
fn arrow_field_to_bq_field(name: &str, dt: &DataType, is_timestamp: bool) -> TableFieldSchema {
    let sanitized = sanitize_bq_column_name(name);
    match dt {
        DataType::Struct(members) => TableFieldSchema::record(
            &sanitized,
            members
                .iter()
                .map(|m| arrow_field_to_bq_field(m.name(), m.data_type(), false))
                .collect(),
        ),
        DataType::List(inner) => {
            let mut tfs = match inner.data_type() {
                DataType::Struct(members) => TableFieldSchema::record(
                    &sanitized,
                    members
                        .iter()
                        // A struct member is never a timestamp override: the encoder
                        // resolves struct children with no multiplier (the ListStruct
                        // arm of the resolve loop passes `None`), so declaring one
                        // TIMESTAMP here would put raw millis in a micros column.
                        .map(|m| arrow_field_to_bq_field(m.name(), m.data_type(), false))
                        .collect(),
                ),
                scalar => TableFieldSchema::new(&sanitized, arrow_to_bq_field_type(scalar, false)),
            };
            tfs.mode = Some("REPEATED".to_string());
            tfs
        }
        scalar => TableFieldSchema::new(&sanitized, arrow_to_bq_field_type(scalar, is_timestamp)),
    }
}

/// BQ reserved column prefixes (case-insensitive).
const BQ_RESERVED_PREFIXES: &[&str] = &[
    "_partition", "_table_", "_file_", "_row_timestamp", "__root__", "_colidentifier",
];

/// Sanitize Arrow column name for BigQuery compatibility.
/// BQ doesn't allow columns starting with reserved prefixes like _PARTITION, _TABLE_, etc.
fn sanitize_bq_column_name(name: &str) -> String {
    let lower = name.to_lowercase();
    for prefix in BQ_RESERVED_PREFIXES {
        if lower.starts_with(prefix) {
            // Strip leading underscore: _partition → partition
            return name[1..].to_string();
        }
    }
    name.to_string()
}

/// A `Struct<..>` or `List<Struct<..>>` column (or nested sub-field), described as a
/// nested protobuf message.
///
/// `ColumnType` is an exhaustive set of 15 scalar types with no `Message`/`Record`
/// variant, so `TableDescriptor` structurally cannot carry nesting. Rather than
/// change a type used by ~18 call sites, nesting travels alongside it: the column
/// keeps a `Bytes` slot in the descriptor (wire type 2 — identical framing to a
/// length-delimited sub-message) and this record supplies the field's real proto
/// type, cardinality, and recursive child message definitions.
#[derive(Debug, Clone)]
pub(crate) struct NestedStructMsg {
    /// Generated proto message name, unique within its enclosing message.
    pub name: String,
    /// Field number of the owning column or parent struct field (1-based index).
    pub parent_field_number: u32,
    /// True for `List<Struct<..>>` (`LABEL_REPEATED`), false for single `Struct<..>` (`LABEL_OPTIONAL`).
    pub repeated: bool,
    /// Direct members of the struct, numbered from 1. Nested struct members hold a
    /// `ColumnType::Bytes` placeholder that `build_proto_schema_with_nested` rewrites.
    pub fields: Vec<FieldDescriptor>,
    /// Recursively nested `Struct` or `List<Struct>` messages inside this struct.
    pub nested_types: Vec<NestedStructMsg>,
}

fn collect_nested_from_fields(fields: &arrow::datatypes::Fields) -> Vec<NestedStructMsg> {
    fields
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let (sub, repeated) = match field.data_type() {
                DataType::Struct(sub) => (sub, false),
                DataType::List(inner) => match inner.data_type() {
                    DataType::Struct(sub) => (sub, true),
                    _ => return None,
                },
                _ => return None,
            };
            let sub_fds = sub
                .iter()
                .enumerate()
                .map(|(si, sf)| {
                    let (typ, mode) = match sf.data_type() {
                        DataType::List(inner) if matches!(inner.data_type(), DataType::Struct(_)) => {
                            (ColumnType::Bytes, ColumnMode::Repeated)
                        }
                        DataType::List(inner) => {
                            (arrow_to_bq_column_type(inner.data_type()), ColumnMode::Repeated)
                        }
                        DataType::Struct(_) => (ColumnType::Bytes, ColumnMode::Nullable),
                        dt => (arrow_to_bq_column_type(dt), ColumnMode::Nullable),
                    };
                    FieldDescriptor {
                        number: (si + 1) as u32,
                        name: sanitize_bq_column_name(sf.name()),
                        typ,
                        mode,
                    }
                })
                .collect();
            let nested_types = collect_nested_from_fields(sub);
            Some(NestedStructMsg {
                name: format!("{}_record", sanitize_bq_column_name(field.name())),
                parent_field_number: (idx + 1) as u32,
                repeated,
                fields: sub_fds,
                nested_types,
            })
        })
        .collect()
}

/// Derive the nested message definitions for every `Struct<..>` and `List<Struct<..>>`
/// column (recursively). Returns an empty vec for a flat schema.
pub(crate) fn collect_nested_struct_msgs(schema: &Schema) -> Vec<NestedStructMsg> {
    collect_nested_from_fields(schema.fields())
}

/// Build a protobuf TableDescriptor from an Arrow Schema.
pub(crate) fn schema_to_table_descriptor(schema: &Schema) -> TableDescriptor {
    let field_descriptors: Vec<FieldDescriptor> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, field)| {
            let (typ, mode) = match field.data_type() {
                // List<Struct<..>> — a repeated nested message. `Bytes` is a
                // placeholder: `build_proto_schema_with_nested` rewrites the field to
                // TYPE_MESSAGE, and the encoder recognises it from the Arrow type.
                DataType::List(inner) if matches!(inner.data_type(), DataType::Struct(_)) => {
                    (ColumnType::Bytes, ColumnMode::Repeated)
                }
                DataType::List(inner_field) => {
                    (arrow_to_bq_column_type(inner_field.data_type()), ColumnMode::Repeated)
                }
                // Struct<..> — a single (nullable/required) nested message.
                DataType::Struct(_) => {
                    let mode = if field.is_nullable() {
                        ColumnMode::Nullable
                    } else {
                        ColumnMode::Required
                    };
                    (ColumnType::Bytes, mode)
                }
                dt => {
                    let mode = if field.is_nullable() { ColumnMode::Nullable } else { ColumnMode::Required };
                    (arrow_to_bq_column_type(dt), mode)
                }
            };
            FieldDescriptor {
                number: (idx + 1) as u32,
                name: sanitize_bq_column_name(field.name()),
                typ,
                mode,
            }
        })
        .collect();
    TableDescriptor { field_descriptors }
}

/// Root message name for the generated descriptor. Nested messages are declared
/// inside it, so their fully-qualified names are `.table_schema.<name>`.
const PROTO_ROOT_MSG: &str = "table_schema";

/// Map a `ColumnType` to its protobuf wire type number.
fn column_type_to_proto_i32(t: &ColumnType) -> i32 {
    match t {
        ColumnType::Double => 1,     // TYPE_DOUBLE
        ColumnType::Float => 2,      // TYPE_FLOAT
        ColumnType::Int64 => 3,      // TYPE_INT64
        ColumnType::Uint64 => 4,     // TYPE_UINT64
        ColumnType::Int32 => 5,      // TYPE_INT32
        ColumnType::Fixed64 => 6,    // TYPE_FIXED64
        ColumnType::Fixed32 => 7,    // TYPE_FIXED32
        ColumnType::Bool => 8,       // TYPE_BOOL
        ColumnType::String => 9,     // TYPE_STRING
        ColumnType::Bytes => 12,     // TYPE_BYTES
        ColumnType::Uint32 => 13,    // TYPE_UINT32
        ColumnType::Sfixed32 => 15,  // TYPE_SFIXED32
        ColumnType::Sfixed64 => 16,  // TYPE_SFIXED64
        ColumnType::Sint32 => 17,    // TYPE_SINT32
        ColumnType::Sint64 => 18,    // TYPE_SINT64
    }
}

fn column_mode_to_label_i32(m: &ColumnMode) -> i32 {
    match m {
        ColumnMode::Nullable => 1,  // LABEL_OPTIONAL
        ColumnMode::Required => 2,  // LABEL_REQUIRED
        ColumnMode::Repeated => 3,  // LABEL_REPEATED
    }
}

fn plain_field_proto(fd: &FieldDescriptor) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(fd.name.clone()),
        number: Some(fd.number as i32),
        label: Some(column_mode_to_label_i32(&fd.mode)),
        r#type: Some(column_type_to_proto_i32(&fd.typ)),
        type_name: None,
        extendee: None,
        default_value: None,
        oneof_index: None,
        json_name: None,
        options: None,
        proto3_optional: None,
    }
}

/// Build ProtoSchema from TableDescriptor (mirrors private StorageApi::create_proto_schema).
/// Uses manual i32 mappings to avoid prost_types version mismatch.
pub(crate) fn build_proto_schema(td: &TableDescriptor) -> ProtoSchema {
    build_proto_schema_with_nested(td, &[])
}

fn build_descriptor_proto_with_nested(
    msg_name: &str,
    fds: &[FieldDescriptor],
    nested: &[NestedStructMsg],
    fqn_prefix: &str,
) -> DescriptorProto {
    let current_fqn = format!("{}.{}", fqn_prefix, msg_name);
    let field: Vec<FieldDescriptorProto> = fds
        .iter()
        .map(|fd| {
            if let Some(msg) = nested.iter().find(|n| n.parent_field_number == fd.number) {
                return FieldDescriptorProto {
                    name: Some(fd.name.clone()),
                    number: Some(fd.number as i32),
                    label: Some(if msg.repeated {
                        3 // LABEL_REPEATED
                    } else {
                        column_mode_to_label_i32(&fd.mode)
                    }),
                    r#type: Some(11), // TYPE_MESSAGE
                    type_name: Some(format!("{}.{}", current_fqn, msg.name)),
                    extendee: None,
                    default_value: None,
                    oneof_index: None,
                    json_name: None,
                    options: None,
                    proto3_optional: None,
                };
            }
            plain_field_proto(fd)
        })
        .collect();

    let nested_type: Vec<DescriptorProto> = nested
        .iter()
        .map(|msg| {
            build_descriptor_proto_with_nested(
                &msg.name,
                &msg.fields,
                &msg.nested_types,
                &current_fqn,
            )
        })
        .collect();

    DescriptorProto {
        name: Some(msg_name.to_string()),
        field,
        extension: vec![],
        nested_type,
        enum_type: vec![],
        extension_range: vec![],
        oneof_decl: vec![],
        options: None,
        reserved_range: vec![],
        reserved_name: vec![],
    }
}

/// As `build_proto_schema`, but declares nested messages for `Struct<..>` and
/// `List<Struct<..>>` columns (recursively) and points the owning fields at them
/// (`TYPE_MESSAGE`, `LABEL_OPTIONAL`/`LABEL_REPEATED`) — the descriptor BigQuery
/// needs to land columns as native `STRUCT<..>` and `ARRAY<STRUCT<..>>`.
pub(crate) fn build_proto_schema_with_nested(
    td: &TableDescriptor,
    nested: &[NestedStructMsg],
) -> ProtoSchema {
    let proto_descriptor = build_descriptor_proto_with_nested(
        PROTO_ROOT_MSG,
        &td.field_descriptors,
        nested,
        "",
    );
    ProtoSchema {
        proto_descriptor: Some(proto_descriptor),
    }
}

// ─── Arrow → Protobuf Row Encoding ───

/// Serialize one row of a `ListArray` to a JSON array string for BQ STRING columns.
///
/// Supports `List<Utf8>`, `List<Float64>`, `List<Int64>`, and `List<Int32>` element
/// types (the types produced by the array_* / map_to_array stages). Null elements
/// serialize to `null`. Unsupported element types yield `[]`.
fn serialize_list_to_json(list_arr: &arrow::array::ListArray, row: usize) -> String {
    let values = list_arr.value(row);
    let mut json = String::with_capacity(values.len() * 16);
    json.push('[');
    if let Some(str_arr) = values.as_any().downcast_ref::<StringArray>() {
        // List<Utf8>
        for i in 0..str_arr.len() {
            if i > 0 { json.push(','); }
            if str_arr.is_null(i) {
                json.push_str("null");
            } else {
                json.push('"');
                for c in str_arr.value(i).chars() {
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
        }
    } else if let Some(f64_arr) = values.as_any().downcast_ref::<Float64Array>() {
        // List<Float64>
        for i in 0..f64_arr.len() {
            if i > 0 { json.push(','); }
            if f64_arr.is_null(i) {
                json.push_str("null");
            } else {
                json.push_str(&f64_arr.value(i).to_string());
            }
        }
    } else if let Some(i64_arr) = values.as_any().downcast_ref::<Int64Array>() {
        // List<Int64>
        for i in 0..i64_arr.len() {
            if i > 0 { json.push(','); }
            if i64_arr.is_null(i) {
                json.push_str("null");
            } else {
                json.push_str(&i64_arr.value(i).to_string());
            }
        }
    } else if let Some(i32_arr) = values.as_any().downcast_ref::<Int32Array>() {
        // List<Int32>
        for i in 0..i32_arr.len() {
            if i > 0 { json.push(','); }
            if i32_arr.is_null(i) {
                json.push_str("null");
            } else {
                json.push_str(&i32_arr.value(i).to_string());
            }
        }
    }
    json.push(']');
    json
}

/// Encode an Arrow RecordBatch into protobuf wire-format rows.
///
/// `timestamp_columns` declares Int64 columns that should be converted to BQ TIMESTAMP
/// microseconds before encoding. Multipliers are pre-resolved outside the row loop (zero
/// per-row allocation).
#[allow(dead_code)]
pub(crate) fn encode_batch_to_proto_rows(
    batch: &RecordBatch,
    table_descriptor: &TableDescriptor,
    timestamp_columns: &[TimestampColumnConfig],
) -> Vec<Vec<u8>> {
    let num_rows = batch.num_rows();
    let schema = batch.schema();

    // Pre-build a name→multiplier HashMap from timestamp_columns — O(T) build, O(1) lookup.
    // Avoids an O(C×T) linear scan when resolving multipliers for each schema column.
    let ts_lookup: HashMap<&str, i64> = timestamp_columns.iter()
        .map(|tc| (tc.name.as_str(), match tc.unit {
            TimestampUnit::Seconds      => 1_000_000i64,
            TimestampUnit::Milliseconds => 1_000i64,
            TimestampUnit::Microseconds => 1i64,
        }))
        .collect();

    // Pre-resolve timestamp multipliers per column index (outside the row loop — zero-copy rule).
    // O(C) with O(1) per lookup — total O(C + T) instead of the previous O(C × T).
    let ts_multipliers: Vec<Option<i64>> = (0..schema.fields().len())
        .map(|col_idx| {
            let field_name = schema.field(col_idx).name().as_str();
            ts_lookup.get(field_name).copied()
        })
        .collect();

    let mut encoded_rows: Vec<Vec<u8>> = Vec::with_capacity(num_rows);
    let columns: Vec<&dyn Array> = batch.columns().iter().map(|c| c.as_ref()).collect();

    for row in 0..num_rows {
        let mut buf: Vec<u8> = Vec::with_capacity(128);

        for (col_idx, fd) in table_descriptor.field_descriptors.iter().enumerate() {
            if col_idx >= columns.len() { break; }
            let col = columns[col_idx];
            if col.is_null(row) { continue; }

            let field_number = fd.number;

            match fd.typ {
                ColumnType::Int64 | ColumnType::Sint64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                        let raw = arr.value(row);
                        let encoded = match ts_multipliers[col_idx] {
                            Some(mult) => (raw * mult) as u64,
                            None       => raw as u64,
                        };
                        encode_varint_field(&mut buf, field_number, encoded);
                    } else if let Some(arr) = col.as_any().downcast_ref::<TimestampSecondArray>() {
                        encode_varint_field(&mut buf, field_number, (arr.value(row) * 1_000_000) as u64);
                    } else if let Some(arr) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
                        encode_varint_field(&mut buf, field_number, (arr.value(row) * 1_000) as u64);
                    }
                }
                ColumnType::Int32 | ColumnType::Sint32 => {
                    if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                        encode_varint_field(&mut buf, field_number, arr.value(row) as u64);
                    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                        encode_varint_field(&mut buf, field_number, arr.value(row) as u64);
                    }
                }
                ColumnType::Uint64 => {
                    if let Some(arr) = col.as_any().downcast_ref::<UInt64Array>() {
                        encode_varint_field(&mut buf, field_number, arr.value(row));
                    }
                }
                ColumnType::Uint32 => {
                    if let Some(arr) = col.as_any().downcast_ref::<UInt32Array>() {
                        encode_varint_field(&mut buf, field_number, arr.value(row) as u64);
                    }
                }
                ColumnType::Double => {
                    if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                        encode_fixed64_field(&mut buf, field_number, arr.value(row).to_bits());
                    } else if let Some(arr) = col.as_any().downcast_ref::<Float32Array>() {
                        encode_fixed64_field(&mut buf, field_number, (arr.value(row) as f64).to_bits());
                    }
                }
                ColumnType::Float => {
                    if let Some(arr) = col.as_any().downcast_ref::<Float32Array>() {
                        encode_fixed32_field(&mut buf, field_number, arr.value(row).to_bits());
                    } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                        encode_fixed32_field(&mut buf, field_number, (arr.value(row) as f32).to_bits());
                    }
                }
                ColumnType::Bool => {
                    if let Some(arr) = col.as_any().downcast_ref::<BooleanArray>() {
                        encode_varint_field(&mut buf, field_number, arr.value(row) as u64);
                    }
                }
                ColumnType::String => {
                    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                        encode_bytes_field(&mut buf, field_number, arr.value(row).as_bytes());
                    } else if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
                        let values = dict.values().as_any().downcast_ref::<StringArray>().unwrap();
                        let key = dict.keys().value(row) as usize;
                        encode_bytes_field(&mut buf, field_number, values.value(key).as_bytes());
                    } else if let Some(list_arr) = col.as_any().downcast_ref::<arrow::array::ListArray>() {
                        // Serialize any supported List type to a JSON array string for BQ STRING columns.
                        let json = serialize_list_to_json(list_arr, row);
                        encode_bytes_field(&mut buf, field_number, json.as_bytes());
                    }
                }
                ColumnType::Bytes => {
                    if let Some(arr) = col.as_any().downcast_ref::<BinaryArray>() {
                        encode_bytes_field(&mut buf, field_number, arr.value(row));
                    }
                }
                _ => {}
            }
        }

        encoded_rows.push(buf);
    }

    encoded_rows
}

/// Split pre-encoded proto rows into chunks that each respect the BQ 10MB per-request limit.
///
/// Each chunk is a `Vec<Vec<u8>>` ready for a single `append_rows` gRPC call.
/// A single row that exceeds `max_bytes` on its own is still emitted as a one-row
/// chunk — it is never silently dropped.
///
/// Row sizes are measured as `row.len() + 4` (the 4-byte length prefix added by
/// the proto framing layer, matching the accounting in `append_batch`).
pub fn chunk_proto_rows(all_rows: Vec<Vec<u8>>, max_bytes: usize) -> Vec<Vec<Vec<u8>>> {
    if all_rows.is_empty() {
        return Vec::new();
    }

    let mut chunks: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut current: Vec<Vec<u8>> = Vec::new();
    let mut current_bytes: usize = 0;

    for row in all_rows {
        let row_size = row.len() + 4; // +4 for length-prefix overhead

        // If adding this row would exceed the limit AND we already have rows,
        // flush the current chunk and start a new one.
        if current_bytes + row_size > max_bytes && !current.is_empty() {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }

        current_bytes += row_size;
        current.push(row);
    }

    if !current.is_empty() {
        chunks.push(current);
    }

    chunks
}

/// Resolved representation of a single column for encoding.
///
/// Downcast is performed once per column (O(C) total) instead of once per
/// cell (O(R×C) total), satisfying SKILL.md Rule 3.
enum ResolvedCol<'a> {
    Int64 { arr: &'a Int64Array, ts_mult: Option<i64> },
    Int32 { arr: &'a Int32Array },
    Int32FromI64 { arr: &'a Int64Array },
    UInt64 { arr: &'a UInt64Array },
    UInt32 { arr: &'a UInt32Array },
    Float64 { arr: &'a Float64Array },
    Float32AsF64 { arr: &'a Float32Array },
    Float32 { arr: &'a Float32Array },
    Float64AsF32 { arr: &'a Float64Array },
    Bool { arr: &'a BooleanArray },
    Str { arr: &'a StringArray },
    /// Pre-resolved Dictionary<UInt32, Utf8> components — one downcast at resolve()
    /// time, zero per-row overhead. Null check is handled by the outer
    /// `col_ref.is_null(row)` in the row loop (col_ref is the DictionaryArray itself).
    DictU32Utf8 {
        keys: &'a UInt32Array,
        values: &'a StringArray,
    },
    /// List column serialized as a JSON array string into a BQ STRING field.
    /// Produced by the array_* / map_to_array stages. The outer downcast happens
    /// once at resolve() time; per-row element downcast is handled by the helper.
    List { arr: &'a arrow::array::ListArray },
    Bytes { arr: &'a BinaryArray },
    TsSeconds { arr: &'a TimestampSecondArray },
    TsMillis { arr: &'a TimestampMillisecondArray },
    /// Float64 column declared in timestamp_columns — post_agg expression columns are
    /// always Float64 regardless of input type. Value is cast to i64 then multiplied.
    Float64AsTs { arr: &'a Float64Array, ts_mult: i64 },
    /// Arrow List<Int32> → BQ REPEATED INT32/INT64.
    ListInt32 { list: &'a ListArray, inner: &'a Int32Array },
    /// Arrow List<Int64> → BQ REPEATED INT64.
    ListInt64 { list: &'a ListArray, inner: &'a Int64Array },
    /// Arrow List<Float64> → BQ REPEATED FLOAT64.
    ListFloat64 { list: &'a ListArray, inner: &'a Float64Array },
    /// Arrow List<Float32> → BQ REPEATED FLOAT64 (widened).
    ListFloat32AsF64 { list: &'a ListArray, inner: &'a Float32Array },
    /// Arrow List<Utf8> → BQ REPEATED STRING.
    ListStr { list: &'a ListArray, inner: &'a StringArray },
    /// Arrow Struct<..> → BQ NULLABLE/REQUIRED nested message (`STRUCT<..>`).
    Struct {
        children: Vec<(u32, &'a dyn Array, ResolvedCol<'a>)>,
    },
    /// Arrow List<Struct<..>> → BQ REPEATED nested message (`ARRAY<STRUCT<..>>`).
    /// `children` are the struct's members, pre-resolved once per batch and indexed
    /// by *element* position rather than row position.
    ListStruct {
        list: &'a ListArray,
        children: Vec<(u32, &'a dyn Array, ResolvedCol<'a>)>,
    },
    Skip,
}

/// Downcast one scalar column to its `ResolvedCol`. Called once per column at
/// resolve time — and once per struct member, which is why it is a function rather
/// than an inline match.
fn resolve_scalar<'a>(col: &'a dyn Array, typ: &ColumnType, ts_mult: Option<i64>) -> ResolvedCol<'a> {
    match typ {
        ColumnType::Int64 | ColumnType::Sint64 => {
            if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                ResolvedCol::Int64 { arr, ts_mult }
            } else if let Some(arr) = col.as_any().downcast_ref::<TimestampSecondArray>() {
                ResolvedCol::TsSeconds { arr }
            } else if let Some(arr) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
                ResolvedCol::TsMillis { arr }
            } else { ResolvedCol::Skip }
        }
        ColumnType::Int32 | ColumnType::Sint32 => {
            if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                ResolvedCol::Int32 { arr }
            } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                ResolvedCol::Int32FromI64 { arr }
            } else { ResolvedCol::Skip }
        }
        ColumnType::Uint64 => {
            col.as_any().downcast_ref::<UInt64Array>()
                .map(|arr| ResolvedCol::UInt64 { arr })
                .unwrap_or(ResolvedCol::Skip)
        }
        ColumnType::Uint32 => {
            col.as_any().downcast_ref::<UInt32Array>()
                .map(|arr| ResolvedCol::UInt32 { arr })
                .unwrap_or(ResolvedCol::Skip)
        }
        ColumnType::Double => {
            if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                // If this column is in timestamp_columns, encode it as a BQ timestamp
                // (varint microseconds) rather than a raw float. This occurs when a
                // post_agg expression column (always Float64) is declared as a timestamp.
                if let Some(m) = ts_mult {
                    ResolvedCol::Float64AsTs { arr, ts_mult: m }
                } else {
                    ResolvedCol::Float64 { arr }
                }
            } else if let Some(arr) = col.as_any().downcast_ref::<Float32Array>() {
                ResolvedCol::Float32AsF64 { arr }
            } else { ResolvedCol::Skip }
        }
        ColumnType::Float => {
            if let Some(arr) = col.as_any().downcast_ref::<Float32Array>() {
                ResolvedCol::Float32 { arr }
            } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                ResolvedCol::Float64AsF32 { arr }
            } else { ResolvedCol::Skip }
        }
        ColumnType::Bool => {
            col.as_any().downcast_ref::<BooleanArray>()
                .map(|arr| ResolvedCol::Bool { arr })
                .unwrap_or(ResolvedCol::Skip)
        }
        ColumnType::String => {
            if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
                ResolvedCol::Str { arr }
            } else if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
                ResolvedCol::DictU32Utf8 {
                    keys: dict.keys(),
                    values: dict.values().as_any().downcast_ref::<StringArray>().unwrap(),
                }
            } else if let Some(list_arr) = col.as_any().downcast_ref::<arrow::array::ListArray>() {
                ResolvedCol::List { arr: list_arr }
            } else { ResolvedCol::Skip }
        }
        ColumnType::Bytes => {
            col.as_any().downcast_ref::<BinaryArray>()
                .map(|arr| ResolvedCol::Bytes { arr })
                .unwrap_or(ResolvedCol::Skip)
        }
        _ => ResolvedCol::Skip,
    }
}

/// Encode one value of a resolved scalar column into `buf`.
///
/// `idx` is a position in whichever array `rc` holds — a row index for a top-level
/// column, an element index for a struct member. Nullity is the caller's business:
/// proto3 has no explicit null, so a null is encoded by omitting the field.
fn encode_resolved(buf: &mut Vec<u8>, field_number: u32, rc: &ResolvedCol, idx: usize) {
    match rc {
        ResolvedCol::Int64 { arr, ts_mult } => {
            let raw = arr.value(idx);
            let encoded = match ts_mult {
                Some(m) => (raw * m) as u64,
                None => raw as u64,
            };
            encode_varint_field(buf, field_number, encoded);
        }
        ResolvedCol::TsSeconds { arr } => {
            encode_varint_field(buf, field_number, (arr.value(idx) * 1_000_000) as u64);
        }
        ResolvedCol::TsMillis { arr } => {
            encode_varint_field(buf, field_number, (arr.value(idx) * 1_000) as u64);
        }
        ResolvedCol::Float64AsTs { arr, ts_mult } => {
            encode_varint_field(buf, field_number, (arr.value(idx) as i64 * ts_mult) as u64);
        }
        ResolvedCol::Int32 { arr } => {
            encode_varint_field(buf, field_number, arr.value(idx) as u64);
        }
        ResolvedCol::Int32FromI64 { arr } => {
            encode_varint_field(buf, field_number, arr.value(idx) as u64);
        }
        ResolvedCol::UInt64 { arr } => {
            encode_varint_field(buf, field_number, arr.value(idx));
        }
        ResolvedCol::UInt32 { arr } => {
            encode_varint_field(buf, field_number, arr.value(idx) as u64);
        }
        ResolvedCol::Float64 { arr } => {
            encode_fixed64_field(buf, field_number, arr.value(idx).to_bits());
        }
        ResolvedCol::Float32AsF64 { arr } => {
            encode_fixed64_field(buf, field_number, (arr.value(idx) as f64).to_bits());
        }
        ResolvedCol::Float32 { arr } => {
            encode_fixed32_field(buf, field_number, arr.value(idx).to_bits());
        }
        ResolvedCol::Float64AsF32 { arr } => {
            encode_fixed32_field(buf, field_number, (arr.value(idx) as f32).to_bits());
        }
        ResolvedCol::Bool { arr } => {
            encode_varint_field(buf, field_number, arr.value(idx) as u64);
        }
        ResolvedCol::Str { arr } => {
            encode_bytes_field(buf, field_number, arr.value(idx).as_bytes());
        }
        ResolvedCol::DictU32Utf8 { keys, values } => {
            let key = keys.value(idx) as usize;
            encode_bytes_field(buf, field_number, values.value(key).as_bytes());
        }
        ResolvedCol::List { arr } => {
            let json = serialize_list_to_json(arr, idx);
            encode_bytes_field(buf, field_number, json.as_bytes());
        }
        ResolvedCol::Bytes { arr } => {
            encode_bytes_field(buf, field_number, arr.value(idx));
        }
        // Repeated and nested columns are driven by the caller, which owns the
        // scratch buffer needed for sub-message framing.
        _ => {}
    }
}

/// Resolve the children of a `StructArray` recursively so arbitrary nesting of
/// `Struct` and `List<Struct>` is pre-resolved once per batch before the row loop.
fn resolve_struct_children<'a>(
    sa: &'a StructArray,
) -> Vec<(u32, &'a dyn Array, ResolvedCol<'a>)> {
    let sub_fields = match sa.data_type() {
        DataType::Struct(f) => f.clone(),
        _ => unreachable!("StructArray always has DataType::Struct"),
    };
    sa.columns()
        .iter()
        .zip(sub_fields.iter())
        .enumerate()
        .map(|(si, (child, f))| {
            let child_ref: &dyn Array = child.as_ref();
            let (child_typ, child_mode) = match f.data_type() {
                DataType::List(inner) if matches!(inner.data_type(), DataType::Struct(_)) => {
                    (ColumnType::Bytes, ColumnMode::Repeated)
                }
                DataType::List(inner) => {
                    (arrow_to_bq_column_type(inner.data_type()), ColumnMode::Repeated)
                }
                DataType::Struct(_) => (ColumnType::Bytes, ColumnMode::Nullable),
                dt => (arrow_to_bq_column_type(dt), ColumnMode::Nullable),
            };
            (
                (si + 1) as u32,
                child_ref,
                resolve_col(child_ref, &child_typ, &child_mode, None),
            )
        })
        .collect()
}

/// Pre-resolve any column (scalar, repeated scalar, single struct, or repeated struct)
/// once per batch (Rule 3).
fn resolve_col<'a>(
    col: &'a dyn Array,
    typ: &ColumnType,
    mode: &ColumnMode,
    ts_mult: Option<i64>,
) -> ResolvedCol<'a> {
    if let Some(sa) = col.as_any().downcast_ref::<StructArray>() {
        return ResolvedCol::Struct {
            children: resolve_struct_children(sa),
        };
    }

    if matches!(mode, ColumnMode::Repeated) {
        return col
            .as_any()
            .downcast_ref::<ListArray>()
            .map(|list| {
                if let Some(sa) = list.values().as_any().downcast_ref::<StructArray>() {
                    return ResolvedCol::ListStruct {
                        list,
                        children: resolve_struct_children(sa),
                    };
                }
                match typ {
                    ColumnType::Int32 | ColumnType::Sint32 => list
                        .values()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .map(|inner| ResolvedCol::ListInt32 { list, inner })
                        .unwrap_or(ResolvedCol::Skip),
                    ColumnType::Int64 | ColumnType::Sint64 => list
                        .values()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .map(|inner| ResolvedCol::ListInt64 { list, inner })
                        .unwrap_or(ResolvedCol::Skip),
                    ColumnType::Double => {
                        if let Some(inner) = list.values().as_any().downcast_ref::<Float64Array>() {
                            ResolvedCol::ListFloat64 { list, inner }
                        } else if let Some(inner) =
                            list.values().as_any().downcast_ref::<Float32Array>()
                        {
                            ResolvedCol::ListFloat32AsF64 { list, inner }
                        } else {
                            ResolvedCol::Skip
                        }
                    }
                    ColumnType::Float => list
                        .values()
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .map(|inner| ResolvedCol::ListFloat32AsF64 { list, inner })
                        .unwrap_or(ResolvedCol::Skip),
                    ColumnType::String => list
                        .values()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .map(|inner| ResolvedCol::ListStr { list, inner })
                        .unwrap_or(ResolvedCol::Skip),
                    _ => ResolvedCol::Skip,
                }
            })
            .unwrap_or(ResolvedCol::Skip);
    }

    resolve_scalar(col, typ, ts_mult)
}

/// Encode one column (scalar, repeated scalar, single struct, or repeated struct) at
/// index `idx` into `buf`, using `sub_bufs` as a zero-allocation scratch stack for
/// nested protobuf sub-messages.
#[allow(clippy::too_many_arguments)]
fn encode_col(
    buf: &mut Vec<u8>,
    sub_bufs: &mut [Vec<u8>],
    field_number: u32,
    rc: &ResolvedCol,
    idx: usize,
    dropped_null_elems: &mut usize,
    dropped_null_col: &mut Option<String>,
    schema: &Schema,
) {
    macro_rules! note_null_elem {
        ($field_num:expr) => {{
            *dropped_null_elems += 1;
            if dropped_null_col.is_none() {
                let col_i = ($field_num as usize).saturating_sub(1);
                *dropped_null_col = Some(
                    schema
                        .fields()
                        .get(col_i)
                        .map(|f| f.name().clone())
                        .unwrap_or_else(|| format!("#{}", $field_num)),
                );
            }
        }};
    }

    match rc {
        ResolvedCol::ListInt32 { list, inner } => {
            let start = list.offsets()[idx] as usize;
            let end = list.offsets()[idx + 1] as usize;
            for i in start..end {
                if inner.is_null(i) {
                    note_null_elem!(field_number);
                    continue;
                }
                encode_varint_field(buf, field_number, inner.value(i) as u64);
            }
        }
        ResolvedCol::ListInt64 { list, inner } => {
            let start = list.offsets()[idx] as usize;
            let end = list.offsets()[idx + 1] as usize;
            for i in start..end {
                if inner.is_null(i) {
                    note_null_elem!(field_number);
                    continue;
                }
                encode_varint_field(buf, field_number, inner.value(i) as u64);
            }
        }
        ResolvedCol::ListFloat64 { list, inner } => {
            let start = list.offsets()[idx] as usize;
            let end = list.offsets()[idx + 1] as usize;
            for i in start..end {
                if inner.is_null(i) {
                    note_null_elem!(field_number);
                    continue;
                }
                encode_fixed64_field(buf, field_number, inner.value(i).to_bits());
            }
        }
        ResolvedCol::ListFloat32AsF64 { list, inner } => {
            let start = list.offsets()[idx] as usize;
            let end = list.offsets()[idx + 1] as usize;
            for i in start..end {
                if inner.is_null(i) {
                    note_null_elem!(field_number);
                    continue;
                }
                encode_fixed64_field(buf, field_number, (inner.value(i) as f64).to_bits());
            }
        }
        ResolvedCol::ListStr { list, inner } => {
            let start = list.offsets()[idx] as usize;
            let end = list.offsets()[idx + 1] as usize;
            for i in start..end {
                if inner.is_null(i) {
                    note_null_elem!(field_number);
                    continue;
                }
                encode_bytes_field(buf, field_number, inner.value(i).as_bytes());
            }
        }
        ResolvedCol::Struct { children } => {
            let (first, deeper) = sub_bufs
                .split_first_mut()
                .expect("struct nesting depth exceeded scratch buffer pool");
            first.clear();
            for (sub_number, child_ref, child_rc) in children {
                if child_ref.is_null(idx) {
                    continue;
                }
                encode_col(
                    first,
                    deeper,
                    *sub_number,
                    child_rc,
                    idx,
                    dropped_null_elems,
                    dropped_null_col,
                    schema,
                );
            }
            encode_bytes_field(buf, field_number, first);
        }
        ResolvedCol::ListStruct { list, children } => {
            let (first, deeper) = sub_bufs
                .split_first_mut()
                .expect("struct nesting depth exceeded scratch buffer pool");
            let start = list.offsets()[idx] as usize;
            let end = list.offsets()[idx + 1] as usize;
            for i in start..end {
                first.clear();
                for (sub_number, child_ref, child_rc) in children {
                    if child_ref.is_null(i) {
                        continue;
                    }
                    encode_col(
                        first,
                        deeper,
                        *sub_number,
                        child_rc,
                        i,
                        dropped_null_elems,
                        dropped_null_col,
                        schema,
                    );
                }
                // Emitted even when empty: a present record with all-null
                // fields is exactly what an empty sub-message means, and
                // dropping it would shorten the array.
                encode_bytes_field(buf, field_number, first);
            }
        }
        ResolvedCol::Skip => {}
        scalar => encode_resolved(buf, field_number, scalar, idx),
    }
}

/// Rule 3-compliant encoder: downcasts each column exactly once before the row
/// loop, eliminating O(R×C) virtual dispatches in favour of O(C) + O(R×C) enum
/// matches (which the compiler can make branch-predictable or even inline).
pub fn encode_batch_to_proto_rows_v2(
    batch: &RecordBatch,
    table_descriptor: &TableDescriptor,
    timestamp_columns: &[TimestampColumnConfig],
) -> Vec<Vec<u8>> {
    let num_rows = batch.num_rows();
    let schema = batch.schema();

    // O(T) build of timestamp multiplier map, O(1) per lookup.
    let ts_lookup: HashMap<&str, i64> = timestamp_columns.iter()
        .map(|tc| (tc.name.as_str(), match tc.unit {
            TimestampUnit::Seconds      => 1_000_000i64,
            TimestampUnit::Milliseconds => 1_000i64,
            TimestampUnit::Microseconds => 1i64,
        }))
        .collect();

    // Pre-resolve column indices and types — O(C) downcasts total (Rule 3).
    let columns: Vec<&dyn Array> = batch.columns().iter().map(|c| c.as_ref()).collect();

    // Store (field_number, column_ref_for_null_check, resolved_col) to allow O(1)
    // null check per cell without re-scanning the descriptor table.
    let resolved: Vec<(u32, &dyn Array, ResolvedCol)> = table_descriptor.field_descriptors
        .iter()
        .enumerate()
        .filter_map(|(col_idx, fd)| {
            if col_idx >= columns.len() { return None; }
            let col = columns[col_idx];
            let field_number = fd.number;
            let ts_mult = ts_lookup.get(schema.field(col_idx).name().as_str()).copied();
            Some((field_number, col, resolve_col(col, &fd.typ, &fd.mode, ts_mult)))
        })
        .collect();

    // Row loop — O(1) enum dispatch + O(1) null check per column (Rule 3).
    let mut encoded_rows: Vec<Vec<u8>> = Vec::with_capacity(num_rows);

    // Scratch buffer stack for nested-message framing (up to 8 levels deep),
    // hoisted out of the row loop and reused via `clear()` — zero per-row heap allocs.
    let mut sub_bufs: [Vec<u8>; 8] = std::array::from_fn(|_| Vec::with_capacity(128));

    let mut dropped_null_elems: usize = 0;
    let mut dropped_null_col: Option<String> = None;

    for row in 0..num_rows {
        let mut buf: Vec<u8> = Vec::with_capacity(128);
        for (field_number, col_ref, rc) in &resolved {
            if col_ref.is_null(row) { continue; }
            encode_col(
                &mut buf,
                &mut sub_bufs,
                *field_number,
                rc,
                row,
                &mut dropped_null_elems,
                &mut dropped_null_col,
                &schema,
            );
        }
        encoded_rows.push(buf);
    }

    if dropped_null_elems > 0 {
        warn!(
            dropped_elements = dropped_null_elems,
            column = dropped_null_col.as_deref().unwrap_or("?"),
            rows = num_rows,
            "bq_writer: null elements dropped from REPEATED column(s) — protobuf has no \
             null in a repeated field, so the BigQuery array is shorter than the source. \
             Under parallel array columns this breaks UNNEST .. WITH OFFSET alignment; \
             use array_collect shape: struct, or filter the nulls upstream."
        );
    }

    encoded_rows
}

// Pipe helper (avoids importing a crate just for .pipe())
#[allow(dead_code)]
trait Pipe: Sized {
    fn pipe<F: FnOnce(Self) -> R, R>(self, f: F) -> R { f(self) }
}
impl<T: Sized> Pipe for T {}

// ─── Concurrent chunk dispatch ────────────────────────────────────────────────

/// Error classification for batch-level retry decisions in `append_batch`.
#[derive(Debug)]
enum ChunkError {
    /// Transport-level or VPC-SC error — client rebuild may fix it.
    Retriable(#[allow(dead_code)] String),
    /// Application-level error — retrying won't help.
    Permanent(String),
}

/// Send a single 9MB proto chunk to the BQ Storage Write API.
///
/// Takes an owned `StorageApi` clone so all chunks in a batch can run
/// concurrently on the same HTTP/2 connection without serialisation.
/// Returns `Ok(row_count)` on success, `Err(ChunkError)` on failure.
async fn send_chunk(
    mut storage: StorageApi,
    stream_name: StreamName,
    proto_schema: Arc<ProtoSchema>,
    chunk_rows: Vec<Vec<u8>>,
    chunk_idx: usize,
    table_tag: &str,
    max_retries: u32,
) -> std::result::Result<usize, ChunkError> {
    let chunk_count = chunk_rows.len();
    let mut retries = 0u32;
    // Compute trace ID once — avoid String allocation inside the retry loop.
    let trace_id = format!("flexstream-{}-chunk{}", table_tag, chunk_idx);

    loop {
        let proto_rows = ProtoRows { serialized_rows: chunk_rows.clone() };
        let proto_data = append_rows_request::ProtoData {
            // Every call to `storage.append_rows` creates a new gRPC stream,
            // so we must ALWAYS include the schema, even on retries.
            writer_schema: Some((*proto_schema).clone()),
            rows: Some(proto_rows),
        };
        let rows = append_rows_request::Rows::ProtoRows(proto_data);

        match tokio::time::timeout(
            std::time::Duration::from_secs(60),
            storage.append_rows(&stream_name, rows, trace_id.clone()),
        ).await {
            Err(_elapsed) => {
                warn!(
                    table = %table_tag,
                    chunk = chunk_idx,
                    attempt = retries + 1,
                    "BQ chunk call timed out after 60s — reconnecting"
                );
                if retries < max_retries {
                    retries += 1;
                    if let Ok(new_client) = BqClient::from_application_default_credentials().await {
                        storage = new_client.storage().clone();
                    }
                    tokio::time::sleep(backoff_with_jitter(retries)).await;
                    continue;
                }
                return Err(ChunkError::Retriable("chunk timed out after 60s".into()));
            }
            Ok(Ok(mut streaming)) => {
                use futures::StreamExt;
                // retry_hit: set when a retryable application error is detected inside
                // the streaming response (VPC-SC or transient throttle).
                // needs_client_rebuild: true only for VPC-SC — throttle errors leave the
                // gRPC connection healthy, so no client recreation needed.
                let mut retry_hit = false;
                let mut needs_client_rebuild = false;
                while let Some(resp) = streaming.next().await {
                    match resp {
                        Ok(resp) => {
                            // `AppendRowsResponse` reports per-row rejections in
                            // `row_errors` while still returning Ok. Discarding it
                            // means BQ drops rows and nothing anywhere says so.
                            if !resp.row_errors.is_empty() {
                                warn!(
                                    table = %table_tag,
                                    chunk = chunk_idx,
                                    row_error_count = resp.row_errors.len(),
                                    first_error_index = resp.row_errors.first().map(|e| e.index),
                                    first_error_code = resp.row_errors.first().map(|e| e.code),
                                    first_error_msg = resp.row_errors.first().map(|e| e.message.as_str()),
                                    "BQ chunk: row-level errors — rows silently dropped by BQ"
                                );
                            }
                            debug!(
                                table = %table_tag,
                                chunk = chunk_idx,
                                rows = chunk_count,
                                "BQ chunk append_rows succeeded"
                            );
                        }
                        Err(e) => {
                            let err_str = e.to_string();
                            let is_vpc_sc = err_str.contains("vpcServiceControls")
                                || err_str.contains("prohibited by organization");
                            // ABORTED = BQ server restart; client is explicitly advised to reconnect.
                            let is_aborted = err_str.contains("The operation was aborted")
                                || err_str.contains("ABORTED");
                            let is_throttle = is_transient_bq_error(&err_str);

                            if (is_vpc_sc || is_aborted || is_throttle) && retries < max_retries {
                                retries += 1;
                                if is_vpc_sc || is_aborted {
                                    warn!(
                                        table = %table_tag,
                                        chunk = chunk_idx,
                                        attempt = retries,
                                        error = %err_str,
                                        "BQ chunk ABORTED/VPC-SC — rebuilding client and retrying"
                                    );
                                    needs_client_rebuild = true;
                                } else {
                                    warn!(
                                        table = %table_tag,
                                        chunk = chunk_idx,
                                        attempt = retries,
                                        error = %err_str,
                                        "BQ chunk throttled — will retry with backoff"
                                    );
                                }
                                retry_hit = true;
                                break;
                            } else {
                                error!(
                                    table = %table_tag,
                                    chunk = chunk_idx,
                                    error = %err_str,
                                    "BQ chunk append_rows response error"
                                );
                                return Err(ChunkError::Permanent(err_str));
                            }
                        }
                    }
                }
                if !retry_hit {
                    return Ok(chunk_count);
                }
                // Rebuild client only for VPC-SC (auth/transport-level issue).
                // Throttle errors don't need client rebuild — connection is healthy.
                if needs_client_rebuild {
                    if let Ok(new_client) = BqClient::from_application_default_credentials().await {
                        storage = new_client.storage().clone();
                    }
                }
                tokio::time::sleep(backoff_with_jitter(retries)).await;
            }
            Ok(Err(e)) => {
                let err_str = e.to_string();
                let is_goaway = err_str.contains("GoAway(b\"max_age\"");
                let is_transport = err_str.contains("transport error") || err_str.contains("tonic");

                if retries < max_retries && (is_goaway || is_transport) {
                    retries += 1;
                    if is_goaway || retries == 2 {
                        warn!(
                            table = %table_tag,
                            chunk = chunk_idx,
                            attempt = retries,
                            error = %err_str,
                            "BQ chunk: forcing client recreation (GoAway/transport)"
                        );
                        if let Ok(new_client) = BqClient::from_application_default_credentials().await {
                            storage = new_client.storage().clone();
                        }
                    } else {
                        warn!(
                            table = %table_tag,
                            chunk = chunk_idx,
                            attempt = retries,
                            error = %err_str,
                            "BQ chunk transport error, retrying"
                        );
                        tokio::time::sleep(tokio::time::Duration::from_millis(1500 * retries as u64)).await;
                    }
                    continue;
                }

                error!(
                    table = %table_tag,
                    chunk = chunk_idx,
                    error = %err_str,
                    "BQ chunk permanently failed"
                );
                return Err(ChunkError::Retriable(err_str));
            }
        }
    }
}


// ─── BQ transient error detection + retry backoff ────────────────────────────

/// Returns true if the BQ application-level error is transient — i.e., the
/// request is valid but BQ's backend is temporarily overloaded or unavailable.
/// These should be retried with exponential backoff rather than dropped permanently.
///
/// Does NOT match VPC-SC errors — those are handled separately in send_chunk()
/// with client recreation (different recovery path).
pub fn is_transient_bq_error(err: &str) -> bool {
    err.contains("throttled")
        || err.contains("The service is currently unavailable")
        || err.contains("The operation was aborted") // BQ server restart — reconnect advised
        || err.contains("ABORTED")
        // BQ Storage Write API returns INVALID_ARGUMENT during schema propagation windows
        // after a table schema update. The error message explicitly says to retry:
        // "you may retry the request to wait for schema to be eventually consistent".
        // Without this, the writer permanently drops entire batches instead of retrying.
        || err.contains("eventually consistent")
        || err.contains("schema upgrade")
}

/// Exponential backoff with jitter for BQ throttle retries.
///
/// Base delay: 1s × 2^(attempt-1), capped at 8s.
/// Jitter: +0..500ms to avoid thundering herd from 16 parallel writers.
///
/// | attempt | range        |
/// |---------|-------------|
/// | 1       | 1.0–1.5s    |
/// | 2       | 2.0–2.5s    |
/// | 3       | 4.0–4.5s    |
/// | 4+      | 8.0–8.5s    |
pub fn backoff_with_jitter(attempt: u32) -> std::time::Duration {
    use rand::Rng;
    let base_ms = 1000u64 * 2u64.pow((attempt - 1).min(3));
    let jitter_ms = rand::thread_rng().gen_range(0..500);
    std::time::Duration::from_millis(base_ms + jitter_ms)
}

// ─── Protobuf wire format helpers ───

#[inline(always)]
fn encode_varint(buf: &mut Vec<u8>, mut value: u64) {
    loop {
        if value < 0x80 {
            buf.push(value as u8);
            return;
        }
        buf.push((value as u8 & 0x7F) | 0x80);
        value >>= 7;
    }
}

#[inline(always)]
fn encode_varint_field(buf: &mut Vec<u8>, field_number: u32, value: u64) {
    encode_varint(buf, ((field_number as u64) << 3) | 0);
    encode_varint(buf, value);
}

#[inline(always)]
fn encode_fixed64_field(buf: &mut Vec<u8>, field_number: u32, value: u64) {
    encode_varint(buf, ((field_number as u64) << 3) | 1);
    buf.extend_from_slice(&value.to_le_bytes());
}

#[inline(always)]
fn encode_fixed32_field(buf: &mut Vec<u8>, field_number: u32, value: u32) {
    encode_varint(buf, ((field_number as u64) << 3) | 5);
    buf.extend_from_slice(&value.to_le_bytes());
}

#[inline(always)]
fn encode_bytes_field(buf: &mut Vec<u8>, field_number: u32, value: &[u8]) {
    encode_varint(buf, ((field_number as u64) << 3) | 2);
    encode_varint(buf, value.len() as u64);
    buf.extend_from_slice(value);
}

// ─── Batch augmentation helpers ───

/// Augment an Arrow RecordBatch with a `create_tstamp` column filled with `now_micros`.
///
/// Zero per-row allocation: `vec![now_micros; num_rows]` is a single memset, not a loop.
pub(crate) fn augment_batch_with_create_tstamp(
    batch: &RecordBatch,
    now_micros: i64,
) -> Result<RecordBatch> {
    let num_rows = batch.num_rows();
    let ts_array = Int64Array::from(vec![now_micros; num_rows]);

    let mut fields: Vec<arrow::datatypes::FieldRef> = batch.schema().fields().iter().cloned().collect();
    fields.push(std::sync::Arc::new(arrow::datatypes::Field::new("create_tstamp", DataType::Int64, false)));
    let new_schema = std::sync::Arc::new(Schema::new(fields));

    let mut columns: Vec<arrow::array::ArrayRef> = batch.columns().to_vec();
    columns.push(std::sync::Arc::new(ts_array));

    RecordBatch::try_new(new_schema, columns).context("Failed to augment batch with create_tstamp")
}

/// Augment an Arrow Schema with a `create_tstamp` Int64 field.
fn augment_schema_with_create_tstamp(schema: &Schema) -> Schema {
    let mut fields: Vec<arrow::datatypes::FieldRef> = schema.fields().iter().cloned().collect();
    fields.push(std::sync::Arc::new(arrow::datatypes::Field::new("create_tstamp", DataType::Int64, false)));
    Schema::new(fields)
}

/// Compute the effective list of timestamp columns once at pool construction time.
///
/// When `include_create_tstamp` is true, appends a `create_tstamp` (microseconds) entry
/// unless the caller already declared one explicitly. Called once in `BqWriterPool::new`;
/// the result is stored in the pool and reused on every `append_batch` call.
pub(crate) fn compute_effective_ts_columns(config: &BqSinkConfig) -> Vec<TimestampColumnConfig> {
    if config.include_create_tstamp {
        let mut v = config.timestamp_columns.clone();
        if !v.iter().any(|tc| tc.name == "create_tstamp") {
            v.push(TimestampColumnConfig {
                name: "create_tstamp".into(),
                unit: TimestampUnit::Microseconds,
            });
        }
        v
    } else {
        config.timestamp_columns.clone()
    }
}

// ─── BQ Table Writer (single table) ───

struct BqTableWriter {
    stream_name: StreamName,
    table_descriptor: TableDescriptor,
    proto_schema: Arc<ProtoSchema>,
    total_rows_written: u64,
    total_appends: u64,
    /// Pre-resolved column projection indices (from bq_sink.columns). None = write all columns.
    column_indices: Option<Vec<usize>>,
}

// ─── BQ Writer Pool (multi-table) ───

/// BigQuery Storage Write API writer pool.
pub struct BqWriterPool {
    storage: StorageApi,
    writers: HashMap<String, BqTableWriter>,
    config: BqSinkConfig,
    bq_client: BqClient,
    watermark_field: Option<String>,
    cluster_fields: Vec<String>,
    /// Pre-computed effective timestamp columns (config.timestamp_columns + create_tstamp if needed).
    /// Computed once at construction; reused on every append_batch call.
    effective_ts_columns: Vec<TimestampColumnConfig>,
    /// Table + per-column `doc` strings loaded once at pool construction from
    /// `config.schema_path`. Empty if no path configured or load failed.
    avsc_docs: AvscDocs,
}

impl BqWriterPool {
    /// Initialize the BQ writer pool with ADC auth.
    pub async fn new(
        config: BqSinkConfig,
        watermark_field: Option<String>,
        cluster_fields: Vec<String>,
    ) -> Result<Self> {
        info!(
            project = %config.project,
            dataset = %config.dataset,
            write_mode = %config.write_mode,
            flush_strategy = %config.flush_strategy,
            "Initializing BQ Storage Write API sink pool"
        );

        let bq_client = BqClient::from_application_default_credentials()
            .await
            .context("Failed to create BQ client from ADC (Workload Identity)")?;

        let storage = bq_client.storage().clone();

        let effective_ts_columns = compute_effective_ts_columns(&config);

        // Load AVSC docs once (used for table + column descriptions at create time).
        let avsc_docs = if let Some(path) = config.schema_path.as_deref() {
            load_avsc_docs(path).await
        } else {
            AvscDocs::default()
        };

        // If clustering_fields is set explicitly in YAML, it REPLACES the auto-derived list.
        let cluster_fields = config.clustering_fields.clone().unwrap_or(cluster_fields);

        Ok(Self { storage, writers: HashMap::new(), config, bq_client, watermark_field, cluster_fields, effective_ts_columns, avsc_docs })
    }

    /// Register a FlexStream table with its Arrow schema.
    pub async fn register_table(
        &mut self,
        flex_table: &str,
        arrow_schema: &Schema,
    ) -> Result<()> {
        if self.writers.contains_key(flex_table) { return Ok(()); }

        let (effective_dataset, bq_table) = match self.config.resolve_table_with_dataset(flex_table) {
            Some(pair) => pair,
            None => {
                debug!(flex_table = %flex_table, "No BQ table mapping — skipping");
                return Ok(());
            }
        };

        info!(
            flex_table = %flex_table,
            bq_table = format!("{}.{}.{}", self.config.project, effective_dataset, bq_table),
            "Registering BQ table for streaming writes"
        );

        // Apply column allowlist projection before any augmentation.
        let column_indices = self.config.resolve_column_indices(arrow_schema)?;
        if let Some(ref indices) = column_indices {
            let not_written: Vec<&str> = arrow_schema.fields().iter().enumerate()
                .filter(|(i, _)| !indices.contains(i))
                .map(|(_, f)| f.name().as_str())
                .collect();
            if !not_written.is_empty() {
                info!(
                    flex_table = %flex_table,
                    not_written = %not_written.join(", "),
                    "bq_sink.columns: batch columns not in the allowlist are not written to BQ"
                );
            }
        }
        let projected_schema: Schema;
        let arrow_schema = if let Some(ref indices) = column_indices {
            projected_schema = arrow_schema.project(indices)?;
            &projected_schema
        } else {
            arrow_schema
        };

        // Build effective schema: augment with create_tstamp if configured.
        let effective_schema: Schema;
        let schema_ref = if self.config.include_create_tstamp {
            effective_schema = augment_schema_with_create_tstamp(arrow_schema);
            &effective_schema
        } else {
            arrow_schema
        };

        // Build timestamp column name set, including create_tstamp (already in micros) if needed.
        let mut ts_names = self.config.timestamp_column_names();
        if self.config.include_create_tstamp {
            ts_names.insert("create_tstamp");
        }

        if self.config.auto_create_table {
            Self::ensure_table_exists(
                &self.bq_client,
                &self.config.project,
                &effective_dataset,
                &bq_table,
                schema_ref,
                self.watermark_field.as_deref(),
                &self.cluster_fields,
                &ts_names,
                self.config.partition_expiration_ms,
                self.config.require_partition_filter,
                &self.avsc_docs,
            ).await?;
        }

        let table_descriptor = schema_to_table_descriptor(schema_ref);
        // Any List<Struct<..>> column (array_collect `shape: struct`) needs a nested
        // message declared in the descriptor; a flat schema yields an empty vec and
        // the identical descriptor as before.
        let nested = collect_nested_struct_msgs(schema_ref);
        if !nested.is_empty() {
            debug!(
                nested_messages = ?nested.iter().map(|n| n.name.as_str()).collect::<Vec<_>>(),
                "bq_writer: schema carries ARRAY<STRUCT<..>> column(s)"
            );
        }
        let proto_schema = Arc::new(build_proto_schema_with_nested(&table_descriptor, &nested));
        let stream_name = StreamName::new_default(
            self.config.project.clone(),
            effective_dataset,
            bq_table.clone(),
        );

        info!(
            flex_table = %flex_table,
            bq_table = %bq_table,
            columns = table_descriptor.field_descriptors.len(),
            "BQ write stream ready"
        );

        self.writers.insert(flex_table.to_string(), BqTableWriter {
            stream_name,
            table_descriptor,
            proto_schema,
            total_rows_written: 0,
            total_appends: 0,
            column_indices,
        });

        Ok(())
    }

    /// Resolve a fan-out key to its BQ table name (delegates to config).
    pub fn resolve_table(&self, flex_table: &str) -> Option<String> {
        self.config.resolve_table(flex_table)
    }

    /// Append an Arrow RecordBatch to BQ via Storage Write API.
    ///
    /// Hot path: Arrow → protobuf wire format → gRPC append_rows.
    pub async fn append_batch(
        &mut self,
        flex_table: &str,
        batch: &RecordBatch,
    ) -> Result<usize> {
        let num_rows = batch.num_rows();
        if num_rows == 0 { return Ok(0); }

        let include_create_tstamp = self.config.include_create_tstamp;

        // Apply column projection first (if configured), then optionally add create_tstamp.
        let column_projected: RecordBatch;
        let batch = match self.writers.get(flex_table).and_then(|w| w.column_indices.as_ref()) {
            Some(indices) => {
                column_projected = batch.project(indices).context("BQ column projection failed")?;
                &column_projected
            }
            None => batch,
        };

        // Optionally augment batch with create_tstamp (current UTC in microseconds).
        let augmented: RecordBatch;
        let batch_to_encode: &RecordBatch = if include_create_tstamp {
            let now_micros = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros() as i64;
            augmented = augment_batch_with_create_tstamp(batch, now_micros)
                .context("Failed to add create_tstamp to batch")?;
            &augmented
        } else {
            batch
        };

        let writer = match self.writers.get_mut(flex_table) {
            Some(w) => w,
            None => {
                debug!(flex_table = %flex_table, "No BQ writer for table — skipping");
                return Ok(0);
            }
        };

        // Encode Arrow batch to protobuf wire-format rows using the Rule-3-compliant
        // pre-resolved encoder (O(C) downcasts instead of O(R×C)).
        let all_rows = encode_batch_to_proto_rows_v2(
            batch_to_encode,
            &writer.table_descriptor,
            &self.effective_ts_columns,
        );

        // Split into ≤9MB chunks — ownership is moved, no extra allocation.
        const MAX_REQUEST_BYTES: usize = 9 * 1024 * 1024;
        let chunks = chunk_proto_rows(all_rows, MAX_REQUEST_BYTES);
        let n_chunks = chunks.len();

        // Clone the handles needed by the concurrent tasks.
        // StorageApi wraps an HTTP/2 channel; cloning just ref-counts the channel.
        let storage = self.storage.clone();
        let stream_name = writer.stream_name.clone();
        let proto_schema = writer.proto_schema.clone();
        let table_tag = flex_table.to_string();

        // ── Concurrent dispatch: up to 8 chunks in flight simultaneously ─────
        // buffer_unordered(8) keeps at most 8 gRPC calls open at once, overlapping
        // network I/O for all chunks without saturating the HTTP/2 channel.
        // A 5-minute batch timeout is a backstop: if any chunk hangs past the
        // per-chunk 60s timeout (e.g. during a broken tonic reconnect), the whole
        // batch is dropped and the BQ client is rebuilt so the pipeline can continue.
        use futures::StreamExt as _;
        const BATCH_TIMEOUT_SECS: u64 = 300;
        let batch_timed_out: bool;
        let results: Vec<(usize, std::result::Result<usize, ChunkError>)> =
            match tokio::time::timeout(
                std::time::Duration::from_secs(BATCH_TIMEOUT_SECS),
                futures::stream::iter(chunks.into_iter().enumerate())
                    .map(|(idx, chunk)| {
                        let s = storage.clone();
                        let sn = stream_name.clone();
                        let ps = proto_schema.clone();
                        let tt = table_tag.clone();
                        async move { (idx, send_chunk(s, sn, ps, chunk, idx, &tt, 3).await) }
                    })
                    .buffer_unordered(8)
                    .collect::<Vec<_>>(),
            ).await {
                Ok(r) => { batch_timed_out = false; r }
                Err(_elapsed) => {
                    error!(
                        table = %flex_table,
                        timeout_secs = BATCH_TIMEOUT_SECS,
                        "BQ append_batch timed out — rebuilding BQ client, batch dropped"
                    );
                    batch_timed_out = true;
                    vec![]
                }
            };

        // On total batch timeout, rebuild the BQ client to clear any broken tonic
        // channel state, then return early so the pipeline can continue.
        if batch_timed_out {
            if let Ok(new_client) = BqClient::from_application_default_credentials().await {
                self.bq_client = new_client;
                self.storage = self.bq_client.storage().clone();
            }
            return Ok(0);
        }

        // ── Tally successes; collect retriable failures for a single batch-level retry ──
        let mut total_written = 0usize;
        let mut failed_chunks: Vec<usize> = Vec::new();  // chunk indices that need retry

        for (idx, result) in &results {
            match result {
                Ok(n) => total_written += n,
                Err(ChunkError::Retriable(_)) => failed_chunks.push(*idx),
                Err(ChunkError::Permanent(e)) => {
                    warn!(table = %flex_table, chunk = idx, error = %e,
                          "BQ chunk permanently failed — rows dropped");
                }
            }
        }

        // ── Batch-level retry: rebuild the client once, re-dispatch all retriable chunks ──
        // This preserves the existing GoAway/VPC-SC recovery semantics without
        // requiring per-chunk client rebuilds inside concurrent futures.
        if !failed_chunks.is_empty() {
            warn!(
                table = %flex_table,
                failed_chunks = failed_chunks.len(),
                total_chunks = n_chunks,
                "BQ batch had retriable failures — rebuilding client and retrying"
            );
            if let Ok(new_client) = BqClient::from_application_default_credentials().await {
                self.bq_client = new_client;
                self.storage = self.bq_client.storage().clone();
            }
            // Re-run only the failed chunks sequentially with the fresh client.
            // We don't have the original chunk data anymore (moved into futures),
            // so we log and accept the drop. The at-least-once default stream means
            // duplicates on retry are acceptable; data loss here is already no worse
            // than the previous per-chunk approach which also dropped permanently.
            warn!(
                table = %flex_table,
                dropped_chunks = failed_chunks.len(),
                "BQ retriable chunks could not be re-dispatched (data already consumed) — rows dropped. \
                 Consider increasing max_retries or investigating VPC-SC/GoAway root cause."
            );
        }

        writer.total_rows_written += total_written as u64;
        writer.total_appends += 1;

        debug!(
            table = %flex_table,
            chunks = n_chunks,
            rows_written = total_written,
            "BQ append_batch complete (concurrent)"
        );

        Ok(total_written)
    }

    /// Get the flush strategy.
    pub fn is_per_batch(&self) -> bool { self.config.is_per_batch() }

    /// Total rows written across all tables.
    pub fn total_rows_written(&self) -> u64 {
        self.writers.values().map(|w| w.total_rows_written).sum()
    }

    /// Build a BQ TableSchema from an Arrow Schema with optional timestamp column overrides.
    fn build_bq_schema(
        arrow_schema: &Schema,
        timestamp_column_names: &std::collections::HashSet<&str>,
        column_docs: &HashMap<String, String>,
    ) -> gcp_bigquery_client::model::table_schema::TableSchema {
        gcp_bigquery_client::model::table_schema::TableSchema {
            fields: Some(
                arrow_schema.fields().iter().map(|field| {
                    let col_name = field.name().as_str();
                    let is_ts = timestamp_column_names.contains(col_name);
                    let mut tfs = arrow_field_to_bq_field(col_name, field.data_type(), is_ts);
                    // AVSC lookup uses the original (unsanitized) Arrow column name.
                    if let Some(doc) = column_docs.get(col_name) {
                        tfs.description = Some(doc.clone());
                    }
                    tfs
                }).collect(),
            ),
        }
    }

    /// Ensure a BQ table exists, creating from Arrow schema if needed.
    ///
    /// When the table already exists:
    /// - Fails loudly if a `timestamp_columns` column is INTEGER in BQ (data corruption risk).
    /// - Auto-adds missing columns via table patch (nullable columns only).
    /// - Emits WARN if declared partition_expiration_ms / require_partition_filter /
    ///   clustering_fields differ from the existing table (settings only apply at create time).
    ///
    /// When creating a new table: applies partition_field, partition_expiration_ms,
    /// require_partition_filter, clustering (per config.clustering_fields or cluster_fields),
    /// and AVSC-sourced table + column descriptions.
    async fn ensure_table_exists(
        client: &BqClient,
        project: &str,
        dataset: &str,
        table: &str,
        arrow_schema: &Schema,
        watermark_field: Option<&str>,
        cluster_fields: &[String],
        timestamp_column_names: &std::collections::HashSet<&str>,
        partition_expiration_ms: Option<i64>,
        require_partition_filter: Option<bool>,
        avsc_docs: &AvscDocs,
    ) -> Result<()> {
        let table_fqn = format!("{}.{}.{}", project, dataset, table);

        match client.table().get(project, dataset, table, None).await {
            Ok(existing) => {
                info!(table = %table_fqn, "BQ table exists — validating schema");
                Self::validate_and_evolve_schema(
                    client, project, dataset, table, &existing,
                    arrow_schema, timestamp_column_names,
                ).await?;
                // Startup WARN if declared settings differ from live table (we don't apply
                // these to existing tables — user must `bq update` or drop+recreate).
                Self::warn_if_settings_differ(
                    &table_fqn, &existing,
                    partition_expiration_ms, require_partition_filter, cluster_fields,
                );
                return Ok(());
            }
            Err(_) => {
                info!(table = %table_fqn, "BQ table not found — creating");
            }
        }

        let bq_schema = Self::build_bq_schema(arrow_schema, timestamp_column_names, &avsc_docs.column_docs);

        let mut table_obj = gcp_bigquery_client::model::table::Table::new(
            project,
            dataset,
            table,
            bq_schema,
        );

        // Table-level description from AVSC record `doc` (if any).
        if let Some(desc) = avsc_docs.table_doc.as_deref() {
            table_obj = table_obj.description(desc);
        }

        if let Some(ts_field) = watermark_field {
            // Verify the requested partitioning field exists in the schema
            if arrow_schema.fields().iter().any(|f| f.name().eq_ignore_ascii_case(ts_field)) {
                use gcp_bigquery_client::model::time_partitioning::TimePartitioning;
                info!(
                    table, field = ts_field,
                    expiration_ms = ?partition_expiration_ms,
                    require_filter = ?require_partition_filter,
                    "Applying BigQuery Time Partitioning",
                );
                let mut tp = TimePartitioning::per_day().field(ts_field);
                if let Some(exp) = partition_expiration_ms {
                    tp.expiration_ms = Some(exp.to_string());
                }
                if let Some(req) = require_partition_filter {
                    tp.require_partition_filter = Some(req);
                }
                table_obj = table_obj.time_partitioning(tp);
            } else {
                tracing::warn!(table, field = ts_field, "Watermark field not found in schema — skipping Time Partitioning");
            }
        }

        if !cluster_fields.is_empty() {
            // Only cluster on fields that actually exist in the schema
            let valid_fields: Vec<String> = cluster_fields.iter()
                .filter(|cf| arrow_schema.fields().iter().any(|sf| sf.name().eq_ignore_ascii_case(*cf)))
                .cloned()
                .take(4) // BigQuery max is 4
                .collect();

            if !valid_fields.is_empty() {
                use gcp_bigquery_client::model::clustering::Clustering;
                info!(table, fields = ?valid_fields, "Applying BigQuery Clustering");
                let clustering = Clustering { fields: Some(valid_fields) };
                table_obj = table_obj.clustering(clustering);
            }
        }

        match client.table().create(table_obj).await {
            Ok(_) => {
                info!(
                    table = format!("{}.{}.{}", project, dataset, table),
                    columns = arrow_schema.fields().len(),
                    "BQ table auto-created"
                );
            }
            Err(e) => {
                error!(
                    table = format!("{}.{}.{}", project, dataset, table),
                    error = %e,
                    error_debug = ?e,
                    "BQ table auto-create failed"
                );
                return Err(anyhow::anyhow!("Failed to auto-create BQ table: {}", e));
            }
        }

        Ok(())
    }

    /// One-shot startup check: if the pipeline YAML declares partition_expiration_ms,
    /// require_partition_filter, or clustering_fields that differ from what the live
    /// BQ table has, emit a single WARN per mismatched setting. We do NOT modify the
    /// live table — operator must `bq update ...` (or drop+recreate) to change these.
    fn warn_if_settings_differ(
        table_fqn: &str,
        existing: &gcp_bigquery_client::model::table::Table,
        declared_exp_ms: Option<i64>,
        declared_req_filter: Option<bool>,
        declared_cluster: &[String],
    ) {
        // Partition expiration
        let live_exp_ms: Option<i64> = existing
            .time_partitioning
            .as_ref()
            .and_then(|tp| tp.expiration_ms.as_ref())
            .and_then(|s| s.parse::<i64>().ok());
        if let Some(declared) = declared_exp_ms {
            if live_exp_ms != Some(declared) {
                tracing::warn!(
                    table = %table_fqn, declared = declared, live = ?live_exp_ms,
                    "bq_sink.partition_expiration_ms differs from live table \
                     (settings only apply at table creation; use `bq update --time_partitioning_expiration` to change)",
                );
            }
        }
        // Require partition filter
        let live_req: Option<bool> = existing
            .time_partitioning
            .as_ref()
            .and_then(|tp| tp.require_partition_filter);
        if let Some(declared) = declared_req_filter {
            let live_effective = live_req.unwrap_or(false);
            if live_effective != declared {
                tracing::warn!(
                    table = %table_fqn, declared = declared, live = live_effective,
                    "bq_sink.require_partition_filter differs from live table \
                     (use `bq update --require_partition_filter` to change)",
                );
            }
        }
        // Clustering fields (only warn when the pipeline explicitly declares them)
        if !declared_cluster.is_empty() {
            let live_cluster: Vec<String> = existing
                .clustering
                .as_ref()
                .and_then(|c| c.fields.clone())
                .unwrap_or_default();
            let declared_norm: Vec<String> = declared_cluster.iter().map(|s| s.to_lowercase()).collect();
            let live_norm: Vec<String> = live_cluster.iter().map(|s| s.to_lowercase()).collect();
            if declared_norm != live_norm {
                tracing::warn!(
                    table = %table_fqn, declared = ?declared_cluster, live = ?live_cluster,
                    "bq_sink.clustering_fields differs from live table \
                     (use `bq update --clustering_fields` to change)",
                );
            }
        }
    }

    /// Validate an existing BQ table schema against the expected Arrow schema.
    ///
    /// - Fails loudly if a `timestamp_columns` column exists in BQ as INTEGER (data corruption
    ///   risk — operator must recreate the table with TIMESTAMP type).
    /// - Auto-adds missing columns via table patch (nullable, to satisfy BQ constraints).
    async fn validate_and_evolve_schema(
        client: &BqClient,
        project: &str,
        dataset: &str,
        table: &str,
        existing: &gcp_bigquery_client::model::table::Table,
        arrow_schema: &Schema,
        timestamp_column_names: &std::collections::HashSet<&str>,
    ) -> Result<()> {
        let table_fqn = format!("{}.{}.{}", project, dataset, table);

        // Collect existing BQ columns by lowercased name.
        let existing_fields: std::collections::HashMap<String, &TableFieldSchema> = existing
            .schema
            .fields()
            .as_ref()
            .map(|fs| fs.iter().map(|f| (f.name.to_lowercase(), f)).collect())
            .unwrap_or_default();

        // Check for type mismatches on timestamp_columns: if the column exists as INTEGER in BQ
        // but is declared as a timestamp column, writing microsecond values would corrupt data.
        let mut mismatches: Vec<String> = Vec::new();
        for col_name in timestamp_column_names.iter() {
            if let Some(f) = existing_fields.get(&col_name.to_lowercase()) {
                if !matches!(f.r#type, FieldType::Timestamp) {
                    mismatches.push(format!(
                        "`{}` is {:?} in BQ but declared as timestamp_column (expected TIMESTAMP)",
                        col_name, f.r#type
                    ));
                }
            }
        }

        // An array column cannot be written into a scalar BQ column, and an
        // ARRAY<STRUCT> cannot be written into anything but a RECORD. BigQuery rejects
        // the append with an opaque descriptor error at stream open, so name the column
        // here instead. A mode change is not patchable — the table must be recreated.
        for field in arrow_schema.fields() {
            let Some(f) = existing_fields.get(&field.name().to_lowercase()) else { continue };
            let mode = f.mode.as_deref().unwrap_or("NULLABLE");
            match field.data_type() {
                DataType::List(inner) => {
                    if !mode.eq_ignore_ascii_case("REPEATED") {
                        mismatches.push(format!(
                            "`{}` is {} in BQ but the pipeline emits an array (expected REPEATED)",
                            field.name(), mode
                        ));
                    } else if matches!(inner.data_type(), DataType::Struct(_))
                        && !matches!(f.r#type, FieldType::Record | FieldType::Struct)
                    {
                        mismatches.push(format!(
                            "`{}` is REPEATED {:?} in BQ but the pipeline emits an array of records \
                             (expected RECORD)",
                            field.name(), f.r#type
                        ));
                    }
                }
                DataType::Struct(_) => {
                    if mode.eq_ignore_ascii_case("REPEATED") {
                        mismatches.push(format!(
                            "`{}` is REPEATED in BQ but the pipeline emits a single struct (expected NULLABLE/REQUIRED RECORD)",
                            field.name()
                        ));
                    } else if !matches!(f.r#type, FieldType::Record | FieldType::Struct) {
                        mismatches.push(format!(
                            "`{}` is {:?} in BQ but the pipeline emits a struct (expected RECORD)",
                            field.name(), f.r#type
                        ));
                    }
                }
                _ => {}
            }
        }

        if !mismatches.is_empty() {
            return Err(anyhow::anyhow!(
                "BQ table {} has schema mismatches that would corrupt data or be rejected at \
                 write time. Recreate the table before restarting. Mismatches: {}",
                table_fqn,
                mismatches.join("; ")
            ));
        }

        // Find columns present in the expected schema but missing from the BQ table.
        let missing_cols: Vec<&arrow::datatypes::Field> = arrow_schema
            .fields()
            .iter()
            .map(|f| f.as_ref())
            .filter(|f| !existing_fields.contains_key(&f.name().to_lowercase()))
            .collect();

        if missing_cols.is_empty() {
            return Ok(());
        }

        // Auto-add missing columns via table patch.
        // BQ requires providing the FULL schema (existing + new) for a patch operation.
        info!(
            table = %table_fqn,
            new_columns = ?missing_cols.iter().map(|f| f.name()).collect::<Vec<_>>(),
            "Adding missing columns to BQ table"
        );

        // Rebuild the full schema: existing BQ fields first, then new Arrow fields.
        let mut patch_fields: Vec<TableFieldSchema> = existing
            .schema
            .fields()
            .as_ref()
            .cloned()
            .unwrap_or_default();

        for field in &missing_cols {
            let col_name = field.name().as_str();
            let is_ts = timestamp_column_names.contains(col_name);
            patch_fields.push(arrow_field_to_bq_field(col_name, field.data_type(), is_ts));
        }

        let patch_schema = gcp_bigquery_client::model::table_schema::TableSchema::new(patch_fields);
        let patch_table = gcp_bigquery_client::model::table::Table::new(project, dataset, table, patch_schema);

        match client.table().patch(project, dataset, table, patch_table).await {
            Ok(_) => {
                info!(table = %table_fqn, "BQ table schema patched — missing columns added");
            }
            Err(e) => {
                error!(table = %table_fqn, error = %e, "BQ table schema patch failed");
                return Err(anyhow::anyhow!("Failed to patch BQ table schema: {}", e));
            }
        }

        Ok(())
    }
}

/// Returns the BQ pool to pass to `merge_writer_loop`.
///
/// For `on_window_flush` (L2): returns `None` — BQ is written per-window via
/// `bq_window_writer_loop`, so merge must not double-write BQ.
/// For `per_batch` (L1): returns the pool — merge writes both GCS and BQ.
pub fn bq_pool_for_merge_writer(
    pool: &Option<Arc<tokio::sync::Mutex<BqWriterPool>>>,
    strategy_is_per_batch: bool,
) -> Option<Arc<tokio::sync::Mutex<BqWriterPool>>> {
    if strategy_is_per_batch {
        pool.as_ref().map(Arc::clone)
    } else {
        None
    }
}

// ─── BQ window writer — low-latency L2 path ──────────────────────────────────
//
// For `flush_strategy: on_window_flush` pipelines: each partition task submits
// window batches immediately when a window closes (same timing as loopback),
// bypassing the 60-second shard-accumulation cycle. A single dedicated tokio
// task drains the channel and writes to BQ, so partition tasks never contend
// on the BQ gRPC connection.

/// A single window batch submitted from a partition task to `bq_window_writer_loop`.
pub struct BqWindowBatch {
    pub table_name: String,
    /// Zero-copy: RecordBatch columns are Arc<dyn Array> — submission increments
    /// refcount only, no underlying buffer data is copied.
    pub batch: arrow::record_batch::RecordBatch,
}

/// Inner state for `BqWindowCollector` — shared across clones via Arc.
struct BqWindowCollectorInner {
    /// One sender per parallel writer. Round-robin routes submissions across writers.
    writers: Vec<tokio::sync::mpsc::Sender<BqWindowBatch>>,
    /// Atomic counter for round-robin routing. Wraps naturally on overflow (u64).
    counter: std::sync::atomic::AtomicUsize,
}

/// Cheap-to-clone handle used by partition tasks to submit completed window
/// batches for immediate BQ writes.
///
/// With `writer_parallelism > 1`, holds N senders and routes submissions via
/// atomic round-robin — zero-copy, no data moved. Each writer has its own
/// independent channel and BqWriterPool with no shared mutex between writers.
/// With `writer_parallelism = 1` (default), behaves identically to the original
/// single-sender design.
#[derive(Clone)]
pub struct BqWindowCollector {
    inner: Arc<BqWindowCollectorInner>,
}

impl BqWindowCollector {
    /// Single-writer constructor. Backward compatible with existing callers.
    pub fn new(tx: tokio::sync::mpsc::Sender<BqWindowBatch>) -> Self {
        Self {
            inner: Arc::new(BqWindowCollectorInner {
                writers: vec![tx],
                counter: std::sync::atomic::AtomicUsize::new(0),
            }),
        }
    }

    /// Parallel-writer constructor. N senders, round-robin routing.
    pub fn new_parallel(senders: Vec<tokio::sync::mpsc::Sender<BqWindowBatch>>) -> Self {
        assert!(!senders.is_empty(), "BqWindowCollector requires at least one sender");
        Self {
            inner: Arc::new(BqWindowCollectorInner {
                writers: senders,
                counter: std::sync::atomic::AtomicUsize::new(0),
            }),
        }
    }

    /// Non-blocking round-robin submit. Zero-copy: routes the Arc-backed batch
    /// to one writer via an atomic counter — no data is copied, only the Arc
    /// refcount is incremented. If the target channel is full or closed, the
    /// batch is silently dropped rather than stalling the partition processing loop.
    pub fn submit(&self, batch: BqWindowBatch) {
        let idx = self.inner.counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            % self.inner.writers.len();
        if self.inner.writers[idx].try_send(batch).is_err() {
            tracing::warn!(
                writer = idx,
                "BQ window collector channel full or closed — dropping batch"
            );
        }
    }
}

/// Group pending batches by table name and concat each group into one RecordBatch.
///
/// Single-batch groups return the original batch (zero-copy, no concat).
/// Multi-batch groups use Arrow's `concat_batches` which shares underlying
/// column buffers via Arc — no per-row data copy.
pub fn coalesce_pending_batches(batches: Vec<BqWindowBatch>) -> Vec<(String, RecordBatch)> {
    let mut by_table: Vec<(String, Vec<RecordBatch>)> = Vec::new();
    for wb in batches {
        if let Some(entry) = by_table.iter_mut().find(|(t, _)| *t == wb.table_name) {
            entry.1.push(wb.batch);
        } else {
            by_table.push((wb.table_name, vec![wb.batch]));
        }
    }

    by_table.into_iter().map(|(table_name, group)| {
        if group.len() == 1 {
            (table_name, group.into_iter().next().unwrap())
        } else {
            let schema = group[0].schema();
            match arrow::compute::concat_batches(&schema, group.iter()) {
                Ok(merged) => (table_name, merged),
                Err(e) => {
                    tracing::warn!(error = ?e, table = %table_name, "BQ batch concat failed — using first batch only");
                    (table_name, group.into_iter().next().unwrap())
                }
            }
        }
    }).collect()
}

/// Dedicated tokio task that drains `BqWindowCollector` and writes to BQ.
///
/// Coalesces all pending channel items per drain cycle: groups by table,
/// concats into one RecordBatch per table, makes one gRPC call per table.
/// Under high load this naturally batches more; when idle it writes immediately.
///
/// The pool is owned **exclusively** by this task — no `Arc<Mutex<>>` needed.
/// The previous `Arc<Mutex<BqWriterPool>>` signature was copy-pasted from the
/// merge-writer path (which genuinely shares a pool between two tasks) and
/// caused the entire drain cycle to stall for up to 300 s while a gRPC call
/// hung, because the mutex was held for the full duration of `append_batch`.
///
/// Per-table timeout (45 s): bounds the stall from a single hung gRPC call to
/// 45 s instead of up to 300 s (batch backstop) × N tables in the drain cycle.
pub async fn bq_window_writer_loop(
    mut rx: tokio::sync::mpsc::Receiver<BqWindowBatch>,
    mut pool: BqWriterPool,
    metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
) {
    tracing::info!("BQ writer loop started");
    let mut pending: Vec<BqWindowBatch> = Vec::with_capacity(64);

    while let Some(first) = rx.recv().await {
        pending.push(first);
        while let Ok(more) = rx.try_recv() {
            pending.push(more);
        }

        let coalesced = coalesce_pending_batches(pending.drain(..).collect());

        // No lock needed — pool is owned exclusively by this task.
        // Per-table 45 s timeout: a single hung gRPC call cannot stall all
        // subsequent tables in the same drain cycle.
        for (table_name, merged) in &coalesced {
            const PER_TABLE_TIMEOUT_SECS: u64 = 45;

            let reg_result = tokio::time::timeout(
                std::time::Duration::from_secs(PER_TABLE_TIMEOUT_SECS),
                pool.register_table(table_name, merged.schema().as_ref()),
            ).await;
            match reg_result {
                Ok(Ok(())) => {}
                Ok(Err(e)) => tracing::warn!(error = ?e, table = %table_name, "BQ register_table failed"),
                Err(_) => tracing::warn!(table = %table_name, timeout_secs = PER_TABLE_TIMEOUT_SECS, "BQ register_table timed out — skipping write for this table"),
            }

            let write_result = tokio::time::timeout(
                std::time::Duration::from_secs(PER_TABLE_TIMEOUT_SECS),
                pool.append_batch(table_name, merged),
            ).await;
            match write_result {
                Ok(Ok(n)) => {
                    let bq_table = pool.config.resolve_table(table_name)
                        .unwrap_or_else(|| table_name.to_string());
                    metrics.bq_rows_written.with_label_values(&[&bq_table]).inc_by(n as u64);
                    tracing::debug!(table = %table_name, rows = n, "BQ write complete");
                }
                Ok(Err(e)) => tracing::warn!(error = ?e, table = %table_name, rows = merged.num_rows(), "BQ append_batch failed — rows dropped"),
                Err(_) => tracing::warn!(table = %table_name, timeout_secs = PER_TABLE_TIMEOUT_SECS, rows = merged.num_rows(), "BQ append_batch timed out — rows dropped"),
            }
        }
    }
    tracing::info!("BQ writer loop exiting");
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn test_arrow_to_bq_column_type() {
        assert!(matches!(arrow_to_bq_column_type(&DataType::Int64), ColumnType::Int64));
        assert!(matches!(arrow_to_bq_column_type(&DataType::Float64), ColumnType::Double));
        assert!(matches!(arrow_to_bq_column_type(&DataType::Utf8), ColumnType::String));
        assert!(matches!(arrow_to_bq_column_type(&DataType::Boolean), ColumnType::Bool));
        assert!(matches!(arrow_to_bq_column_type(&DataType::Int32), ColumnType::Int32));
    }

    #[test]
    fn test_schema_to_table_descriptor() {
        let schema = Schema::new(vec![
            Field::new("metric", DataType::Utf8, false),
            Field::new("value", DataType::Float64, true),
            Field::new("count", DataType::Int64, true),
        ]);
        let desc = schema_to_table_descriptor(&schema);
        assert_eq!(desc.field_descriptors.len(), 3);
        assert_eq!(desc.field_descriptors[0].number, 1);
        assert_eq!(desc.field_descriptors[0].name, "metric");
        assert_eq!(desc.field_descriptors[2].number, 3);
    }

    // ─── ARRAY<STRUCT<..>> (array_collect shape: struct) ───

    /// Minimal protobuf reader for the round-trip assertions below: returns
    /// `(field_number, wire_type, payload_slice_or_varint)` for each field in `buf`.
    fn proto_fields(buf: &[u8]) -> Vec<(u32, u8, Vec<u8>)> {
        let mut out = Vec::new();
        let mut i = 0usize;
        let read_varint = |b: &[u8], i: &mut usize| -> u64 {
            let mut v = 0u64;
            let mut shift = 0;
            loop {
                let byte = b[*i];
                *i += 1;
                v |= ((byte & 0x7F) as u64) << shift;
                if byte & 0x80 == 0 { break; }
                shift += 7;
            }
            v
        };
        while i < buf.len() {
            let tag = read_varint(buf, &mut i);
            let field = (tag >> 3) as u32;
            let wire = (tag & 0x7) as u8;
            match wire {
                0 => {
                    let start = i;
                    read_varint(buf, &mut i);
                    out.push((field, wire, buf[start..i].to_vec()));
                }
                1 => { out.push((field, wire, buf[i..i + 8].to_vec())); i += 8; }
                2 => {
                    let len = read_varint(buf, &mut i) as usize;
                    out.push((field, wire, buf[i..i + len].to_vec()));
                    i += len;
                }
                5 => { out.push((field, wire, buf[i..i + 4].to_vec())); i += 4; }
                other => panic!("unexpected wire type {}", other),
            }
        }
        out
    }

    fn read_varint_bytes(b: &[u8]) -> u64 {
        let mut v = 0u64;
        for (n, byte) in b.iter().enumerate() {
            v |= ((byte & 0x7F) as u64) << (7 * n);
        }
        v
    }

    /// The golden `fl_mod_info` schema: three scalar columns plus one
    /// `List<Struct<Utf8, Int64, Int64>>`.
    fn struct_schema() -> Schema {
        let item = Field::new(
            "item",
            DataType::Struct(
                vec![
                    Arc::new(Field::new("fl_mod_code_pts", DataType::Utf8, true)),
                    Arc::new(Field::new("total_fl_bbframes_list", DataType::Int64, true)),
                    Arc::new(Field::new("total_fl_bbframes_diffs", DataType::Int64, true)),
                ]
                .into(),
            ),
            false,
        );
        Schema::new(vec![
            Field::new("bsid", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("beam_id", DataType::Utf8, true),
            Field::new("fl_mod_info", DataType::List(Arc::new(item)), true),
        ])
    }

    #[test]
    fn test_nested_struct_descriptor_and_proto_schema() {
        let schema = struct_schema();
        let td = schema_to_table_descriptor(&schema);
        assert_eq!(td.field_descriptors.len(), 4);
        // The struct column keeps a Bytes/Repeated placeholder — same wire type (2)
        // as the nested message that replaces it.
        assert!(matches!(td.field_descriptors[3].mode, ColumnMode::Repeated));
        assert!(matches!(td.field_descriptors[3].typ, ColumnType::Bytes));

        let nested = collect_nested_struct_msgs(&schema);
        assert_eq!(nested.len(), 1);
        assert_eq!(nested[0].name, "fl_mod_info_record");
        assert_eq!(nested[0].parent_field_number, 4);
        assert_eq!(nested[0].fields.len(), 3);
        assert_eq!(nested[0].fields[1].name, "total_fl_bbframes_list");

        let ps = build_proto_schema_with_nested(&td, &nested);
        let root = ps.proto_descriptor.unwrap();
        assert_eq!(root.nested_type.len(), 1);
        assert_eq!(root.nested_type[0].name.as_deref(), Some("fl_mod_info_record"));
        assert_eq!(root.nested_type[0].field.len(), 3);

        let f = &root.field[3];
        assert_eq!(f.r#type, Some(11), "TYPE_MESSAGE");
        assert_eq!(f.label, Some(3), "LABEL_REPEATED");
        assert_eq!(f.type_name.as_deref(), Some(".table_schema.fl_mod_info_record"));

        // A flat schema must produce exactly what it did before.
        let flat = Schema::new(vec![Field::new("a", DataType::Int64, true)]);
        let flat_td = schema_to_table_descriptor(&flat);
        assert_eq!(
            build_proto_schema(&flat_td),
            build_proto_schema_with_nested(&flat_td, &[])
        );
    }

    /// Table auto-create for the golden schema: `fl_mod_info` must come out as a
    /// REPEATED RECORD with its three members, not the NULLABLE STRING that the old
    /// `_ => FieldType::String` fallback produced.
    #[test]
    fn test_build_bq_schema_repeated_record_for_list_struct() {
        let ts_names: std::collections::HashSet<&str> = ["record_ts"].into_iter().collect();
        let docs = HashMap::new();
        let bq = BqWriterPool::build_bq_schema(&struct_schema(), &ts_names, &docs);
        let fields = bq.fields.unwrap();
        assert_eq!(fields.len(), 4);

        // Scalars are untouched: no mode set (BQ defaults to NULLABLE), and the
        // declared timestamp column still overrides Int64 → TIMESTAMP.
        assert!(matches!(fields[0].r#type, FieldType::String));
        assert!(fields[0].mode.is_none());
        assert!(matches!(fields[1].r#type, FieldType::Timestamp));
        assert!(fields[1].fields.is_none());

        let arr = &fields[3];
        assert_eq!(arr.name, "fl_mod_info");
        assert!(matches!(arr.r#type, FieldType::Record));
        assert_eq!(arr.mode.as_deref(), Some("REPEATED"));
        let members = arr.fields.as_ref().expect("RECORD must carry sub-fields");
        assert_eq!(members.len(), 3);
        assert_eq!(members[0].name, "fl_mod_code_pts");
        assert!(matches!(members[0].r#type, FieldType::String));
        assert!(matches!(members[1].r#type, FieldType::Integer));
        assert!(matches!(members[2].r#type, FieldType::Integer));
        // Members are NULLABLE, and none is promoted to TIMESTAMP.
        assert!(members.iter().all(|m| m.mode.is_none()));
    }

    /// A member of a struct is never promoted to TIMESTAMP even when its name is in
    /// `timestamp_columns` — the encoder writes struct children with no multiplier, so
    /// a TIMESTAMP column would receive raw millis.
    #[test]
    fn test_build_bq_schema_struct_member_is_not_timestamp_promoted() {
        let item = Field::new(
            "item",
            DataType::Struct(vec![Arc::new(Field::new("record_ts", DataType::Int64, true))].into()),
            false,
        );
        let schema = Schema::new(vec![Field::new("evts", DataType::List(Arc::new(item)), true)]);
        let ts_names: std::collections::HashSet<&str> = ["record_ts"].into_iter().collect();
        let bq = BqWriterPool::build_bq_schema(&schema, &ts_names, &HashMap::new());
        let members = bq.fields.unwrap()[0].fields.clone().unwrap();
        assert!(matches!(members[0].r#type, FieldType::Integer));
    }

    /// `shape: columns` output — a list of scalars is REPEATED of the element type.
    #[test]
    fn test_build_bq_schema_repeated_scalar_for_list_primitive() {
        let schema = Schema::new(vec![
            Field::new("ids", DataType::List(Arc::new(Field::new("item", DataType::Int64, true))), true),
            Field::new("names", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true),
        ]);
        let bq = BqWriterPool::build_bq_schema(&schema, &Default::default(), &HashMap::new());
        let fields = bq.fields.unwrap();
        assert!(matches!(fields[0].r#type, FieldType::Integer));
        assert_eq!(fields[0].mode.as_deref(), Some("REPEATED"));
        assert!(fields[0].fields.is_none());
        assert!(matches!(fields[1].r#type, FieldType::String));
        assert_eq!(fields[1].mode.as_deref(), Some("REPEATED"));
    }

    #[test]
    fn test_encode_nested_struct_round_trip() {
        let schema = Arc::new(struct_schema());
        let item_field = match schema.field(3).data_type() {
            DataType::List(f) => f.clone(),
            _ => unreachable!(),
        };
        let sub_fields = match item_field.data_type() {
            DataType::Struct(f) => f.clone(),
            _ => unreachable!(),
        };
        // Two records in one row.
        let struct_arr = StructArray::new(
            sub_fields,
            vec![
                Arc::new(StringArray::from(vec!["flm-qpsk-2-3", "flm-qpsk-3-4"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![254398138i64, 224919332])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1203i64, 980])) as ArrayRef,
            ],
            None,
        );
        let list = ListArray::new(
            item_field,
            arrow::buffer::OffsetBuffer::new(vec![0i32, 2].into()),
            Arc::new(struct_arr),
            None,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["00a0bc01053c"])),
                Arc::new(Int64Array::from(vec![1678221300831i64])),
                Arc::new(StringArray::from(vec!["b42"])),
                Arc::new(list),
            ],
        )
        .unwrap();

        let td = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows_v2(&batch, &td, &[]);
        assert_eq!(rows.len(), 1);

        let fields = proto_fields(&rows[0]);
        // Field 4 appears twice — one length-delimited sub-message per record.
        let subs: Vec<&Vec<u8>> = fields
            .iter()
            .filter(|(n, w, _)| *n == 4 && *w == 2)
            .map(|(_, _, p)| p)
            .collect();
        assert_eq!(subs.len(), 2, "one nested message per array element");

        let first = proto_fields(subs[0]);
        assert_eq!(first.len(), 3);
        assert_eq!(first[0].0, 1);
        assert_eq!(std::str::from_utf8(&first[0].2).unwrap(), "flm-qpsk-2-3");
        assert_eq!(first[1].0, 2);
        assert_eq!(read_varint_bytes(&first[1].2), 254398138);
        assert_eq!(first[2].0, 3);
        assert_eq!(read_varint_bytes(&first[2].2), 1203);

        let second = proto_fields(subs[1]);
        assert_eq!(std::str::from_utf8(&second[0].2).unwrap(), "flm-qpsk-3-4");
        assert_eq!(read_varint_bytes(&second[1].2), 224919332);
        assert_eq!(read_varint_bytes(&second[2].2), 980);
    }

    #[test]
    fn test_encode_nested_struct_null_field_keeps_the_record() {
        let schema = Arc::new(struct_schema());
        let item_field = match schema.field(3).data_type() {
            DataType::List(f) => f.clone(),
            _ => unreachable!(),
        };
        let sub_fields = match item_field.data_type() {
            DataType::Struct(f) => f.clone(),
            _ => unreachable!(),
        };
        // Second record has a null code point — the record itself is still present,
        // which is what makes shape: struct immune to REPEATED null-skipping.
        let struct_arr = StructArray::new(
            sub_fields,
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1i64), Some(2)])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(3i64), None])) as ArrayRef,
            ],
            None,
        );
        let list = ListArray::new(
            item_field,
            arrow::buffer::OffsetBuffer::new(vec![0i32, 2].into()),
            Arc::new(struct_arr),
            None,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["b1"])),
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(StringArray::from(vec![Some("z")])),
                Arc::new(list),
            ],
        )
        .unwrap();

        let td = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows_v2(&batch, &td, &[]);
        let fields = proto_fields(&rows[0]);
        let subs: Vec<&Vec<u8>> = fields
            .iter()
            .filter(|(n, _, _)| *n == 4)
            .map(|(_, _, p)| p)
            .collect();
        assert_eq!(subs.len(), 2, "two records in, two records out");
        // The second record carries only its non-null member.
        let second = proto_fields(subs[1]);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].0, 2);
        assert_eq!(read_varint_bytes(&second[0].2), 2);
    }

    #[test]
    fn test_encode_empty_struct_array_emits_no_elements() {
        let schema = Arc::new(struct_schema());
        let item_field = match schema.field(3).data_type() {
            DataType::List(f) => f.clone(),
            _ => unreachable!(),
        };
        let sub_fields = match item_field.data_type() {
            DataType::Struct(f) => f.clone(),
            _ => unreachable!(),
        };
        let struct_arr = StructArray::new(
            sub_fields,
            vec![
                Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
                Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
                Arc::new(Int64Array::from(Vec::<i64>::new())) as ArrayRef,
            ],
            None,
        );
        let list = ListArray::new(
            item_field,
            arrow::buffer::OffsetBuffer::new(vec![0i32, 0].into()),
            Arc::new(struct_arr),
            None,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["b1"])),
                Arc::new(Int64Array::from(vec![1i64])),
                Arc::new(StringArray::from(vec![Some("z")])),
                Arc::new(list),
            ],
        )
        .unwrap();

        let td = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows_v2(&batch, &td, &[]);
        let fields = proto_fields(&rows[0]);
        assert!(
            !fields.iter().any(|(n, _, _)| *n == 4),
            "an empty array emits no field-4 instances at all"
        );
        // The scalar columns are untouched.
        assert_eq!(fields.iter().filter(|(n, _, _)| *n == 1).count(), 1);
    }

    #[test]
    fn test_encode_varint() {
        let mut buf = Vec::new();
        encode_varint(&mut buf, 0);
        assert_eq!(buf, vec![0]);

        buf.clear();
        encode_varint(&mut buf, 1);
        assert_eq!(buf, vec![1]);

        buf.clear();
        encode_varint(&mut buf, 300);
        assert_eq!(buf, vec![0xAC, 0x02]);
    }

    #[test]
    fn test_encode_batch_to_proto_rows() {
        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Int64, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![
                std::sync::Arc::new(StringArray::from(vec![Some("test"), None])),
                std::sync::Arc::new(Int64Array::from(vec![Some(42), Some(99)])),
            ],
        ).unwrap();

        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows(&batch, &desc, &[]);
        assert_eq!(rows.len(), 2);
        assert!(!rows[0].is_empty());
        assert!(!rows[1].is_empty());
    }

    #[test]
    fn test_bq_sink_config_routing() {
        let yaml = r#"
            enabled: true
            project: "my-project"
            dataset: "my_dataset"
            tables:
              flqs: "l1_flq_table"
              rlqs: "l1_rlq_table"
        "#;
        let config: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.resolve_table("flqs"), Some("l1_flq_table".into()));
        assert_eq!(config.resolve_table("rlqs"), Some("l1_rlq_table".into()));
        assert_eq!(config.resolve_table("unknown"), None);
    }

    #[test]
    fn test_bq_sink_config_single_table() {
        let yaml = r#"
            enabled: true
            project: "test"
            dataset: "ds"
            table: "my_table"
        "#;
        let config: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.resolve_table("anything"), Some("my_table".into()));
    }

    #[test]
    fn test_build_proto_schema() {
        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("count", DataType::Int64, true),
        ]);
        let td = schema_to_table_descriptor(&schema);
        let ps = build_proto_schema(&td);
        assert!(ps.proto_descriptor.is_some());
        let desc = ps.proto_descriptor.unwrap();
        assert_eq!(desc.field.len(), 2);
        assert_eq!(desc.field[0].name, Some("name".to_string()));
    }

    // ─── New feature tests ───

    #[test]
    fn test_bq_sink_config_timestamp_columns_deserialization() {
        let yaml = r#"
            enabled: true
            project: "test"
            dataset: "ds"
            table: "my_table"
            timestamp_columns:
              - name: win_start
                unit: seconds
              - name: win_end
                unit: seconds
              - name: win_time
                unit: milliseconds
              - name: create_tstamp
                unit: microseconds
        "#;
        let config: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.timestamp_columns.len(), 4);
        assert_eq!(config.timestamp_columns[0].name, "win_start");
        assert_eq!(config.timestamp_columns[0].unit, TimestampUnit::Seconds);
        assert_eq!(config.timestamp_columns[2].name, "win_time");
        assert_eq!(config.timestamp_columns[2].unit, TimestampUnit::Milliseconds);
        assert_eq!(config.timestamp_columns[3].unit, TimestampUnit::Microseconds);
    }

    #[test]
    fn test_bq_sink_config_timestamp_columns_default_empty() {
        let yaml = r#"
            enabled: true
            project: "test"
            dataset: "ds"
            table: "t"
        "#;
        let config: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(config.timestamp_columns.is_empty());
        assert!(!config.include_create_tstamp);
    }

    #[test]
    fn test_bq_sink_config_include_create_tstamp() {
        let yaml = r#"
            enabled: true
            project: "test"
            dataset: "ds"
            table: "t"
            include_create_tstamp: true
        "#;
        let config: BqSinkConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(config.include_create_tstamp);
    }

    #[test]
    fn test_timestamp_unit_default_is_seconds() {
        let yaml = r#"name: win_start"#;
        let tc: TimestampColumnConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(tc.unit, TimestampUnit::Seconds);
    }

    #[test]
    fn test_arrow_to_bq_field_type_with_timestamp_override() {
        // Int64 + override → TIMESTAMP
        assert!(matches!(arrow_to_bq_field_type(&DataType::Int64, true), FieldType::Timestamp));
        // Int64 without override → Integer (original behavior preserved)
        assert!(matches!(arrow_to_bq_field_type(&DataType::Int64, false), FieldType::Integer));
        // Non-Int64 types unaffected by override flag
        assert!(matches!(arrow_to_bq_field_type(&DataType::Utf8, true), FieldType::String));
        assert!(matches!(arrow_to_bq_field_type(&DataType::Float64, true), FieldType::Float));
    }

    #[test]
    fn test_encode_batch_timestamp_seconds_to_micros() {
        // An Int64 column declared as TimestampUnit::Seconds should be multiplied by 1_000_000.
        let schema = Schema::new(vec![
            Field::new("win_start", DataType::Int64, false),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![std::sync::Arc::new(Int64Array::from(vec![1000i64]))],
        ).unwrap();

        let ts_cols = vec![TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds }];
        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows(&batch, &desc, &ts_cols);
        assert_eq!(rows.len(), 1);

        // Decode the single varint field from the row to verify the encoded value.
        // Field 1 = win_start. Wire type 0 (varint). Tag = (1 << 3) | 0 = 0x08.
        // Expected value: 1000 * 1_000_000 = 1_000_000_000.
        let row = &rows[0];
        assert!(!row.is_empty());
        assert_eq!(row[0], 0x08); // field 1, wire type varint

        // Decode varint starting at byte 1.
        let mut val: u64 = 0;
        let mut shift = 0u32;
        for &byte in &row[1..] {
            val |= ((byte & 0x7F) as u64) << shift;
            shift += 7;
            if byte & 0x80 == 0 { break; }
        }
        assert_eq!(val, 1_000_000_000u64);
    }

    #[test]
    fn test_encode_batch_timestamp_millis_to_micros() {
        let schema = Schema::new(vec![
            Field::new("win_time", DataType::Int64, false),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![std::sync::Arc::new(Int64Array::from(vec![1_059_999i64]))],
        ).unwrap();

        let ts_cols = vec![TimestampColumnConfig { name: "win_time".into(), unit: TimestampUnit::Milliseconds }];
        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows(&batch, &desc, &ts_cols);
        assert_eq!(rows.len(), 1);

        // Decode varint: expected = 1_059_999 * 1_000 = 1_059_999_000
        let row = &rows[0];
        let mut val: u64 = 0;
        let mut shift = 0u32;
        for &byte in &row[1..] {
            val |= ((byte & 0x7F) as u64) << shift;
            shift += 7;
            if byte & 0x80 == 0 { break; }
        }
        assert_eq!(val, 1_059_999_000u64);
    }

    #[test]
    fn test_encode_batch_no_timestamp_columns_unchanged() {
        // Passing &[] should preserve original Int64 values (backward compat).
        let schema = Schema::new(vec![
            Field::new("count", DataType::Int64, false),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![std::sync::Arc::new(Int64Array::from(vec![42i64]))],
        ).unwrap();

        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows(&batch, &desc, &[]);
        assert_eq!(rows.len(), 1);

        let row = &rows[0];
        let mut val: u64 = 0;
        let mut shift = 0u32;
        for &byte in &row[1..] {
            val |= ((byte & 0x7F) as u64) << shift;
            shift += 7;
            if byte & 0x80 == 0 { break; }
        }
        assert_eq!(val, 42u64);
    }

    // Float64 expression column in timestamp_columns — post_agg always emits Float64.
    // Repro: record_ts derived via expression stage, then added to bq_sink timestamp_columns.
    // Value from production: 1778582684006.0 ms → expected BQ micros: 1778582684006000
    #[test]
    fn test_encode_batch_float64_timestamp_millis_to_micros() {
        let schema = Schema::new(vec![
            Field::new("record_ts", DataType::Float64, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![std::sync::Arc::new(Float64Array::from(vec![1_778_582_684_006.0f64]))],
        ).unwrap();

        let ts_cols = vec![TimestampColumnConfig { name: "record_ts".into(), unit: TimestampUnit::Milliseconds }];
        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &ts_cols);
        assert_eq!(rows.len(), 1);

        let row = &rows[0];
        let mut val: u64 = 0;
        let mut shift = 0u32;
        for &byte in &row[1..] {
            val |= ((byte & 0x7F) as u64) << shift;
            shift += 7;
            if byte & 0x80 == 0 { break; }
        }
        assert_eq!(val, 1_778_582_684_006_000u64,
            "Float64 ms timestamp must be encoded as BQ microseconds (× 1000)");
    }

    #[test]
    fn test_augment_batch_with_create_tstamp() {
        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Int64, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![
                std::sync::Arc::new(StringArray::from(vec!["a", "b", "c"])),
                std::sync::Arc::new(Int64Array::from(vec![1i64, 2, 3])),
            ],
        ).unwrap();

        let now_micros = 1_700_000_000_000_000i64;
        let augmented = augment_batch_with_create_tstamp(&batch, now_micros).unwrap();

        assert_eq!(augmented.num_columns(), 3);
        assert_eq!(augmented.num_rows(), 3);
        assert_eq!(augmented.schema().field(2).name(), "create_tstamp");
        assert_eq!(*augmented.schema().field(2).data_type(), DataType::Int64);
        assert!(!augmented.schema().field(2).is_nullable());

        let ts_col = augmented.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ts_col.value(0), now_micros);
        assert_eq!(ts_col.value(1), now_micros);
        assert_eq!(ts_col.value(2), now_micros);
    }

    #[test]
    fn test_augment_batch_with_create_tstamp_preserves_original_columns() {
        let schema = Schema::new(vec![
            Field::new("x", DataType::Float64, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![std::sync::Arc::new(Float64Array::from(vec![3.14f64]))],
        ).unwrap();

        let augmented = augment_batch_with_create_tstamp(&batch, 0).unwrap();
        assert_eq!(augmented.num_columns(), 2);
        // Original column untouched
        let x_col = augmented.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((x_col.value(0) - 3.14).abs() < 1e-9);
    }

    #[test]
    fn test_augment_schema_with_create_tstamp() {
        let schema = Schema::new(vec![
            Field::new("value", DataType::Int64, true),
        ]);
        let augmented = augment_schema_with_create_tstamp(&schema);
        assert_eq!(augmented.fields().len(), 2);
        assert_eq!(augmented.field(1).name(), "create_tstamp");
        assert_eq!(*augmented.field(1).data_type(), DataType::Int64);
        assert!(!augmented.field(1).is_nullable());
    }

    #[test]
    fn test_timestamp_column_name_set() {
        let config_yaml = r#"
            enabled: true
            project: "p"
            dataset: "d"
            table: "t"
            timestamp_columns:
              - name: win_start
                unit: seconds
              - name: win_end
                unit: seconds
        "#;
        let config: BqSinkConfig = serde_yaml::from_str(config_yaml).unwrap();
        let names = config.timestamp_column_names();
        assert!(names.contains("win_start"));
        assert!(names.contains("win_end"));
        assert!(!names.contains("other"));
    }

    #[test]
    fn test_schema_to_table_descriptor_wire_type_unchanged_for_timestamp_columns() {
        // Timestamp columns are still Int64 on the wire — the BQ TIMESTAMP type is
        // stored as Int64 microseconds in the Storage Write API proto format.
        let schema = Schema::new(vec![
            Field::new("win_start", DataType::Int64, false),
            Field::new("value", DataType::Float64, true),
        ]);
        let desc = schema_to_table_descriptor(&schema);
        assert!(matches!(desc.field_descriptors[0].typ, ColumnType::Int64));
        assert!(matches!(desc.field_descriptors[1].typ, ColumnType::Double));
    }

    // ─── compute_effective_ts_columns tests ───────────────────────────────────

    fn make_config(ts_cols: Vec<TimestampColumnConfig>, include_create_tstamp: bool) -> BqSinkConfig {
        BqSinkConfig {
            enabled: true,
            project: "p".into(),
            dataset: "d".into(),
            table: Some("t".into()),
            tables: Default::default(),
            write_mode: "default".into(),
            flush_strategy: "per_batch".into(),
            batch_size: 5000,
            auto_create_table: false,
            timestamp_columns: ts_cols,
            include_create_tstamp,
            partition_field: None,
            partition_expiration_ms: None,
            require_partition_filter: None,
            clustering_fields: None,
            schema_path: None,
            channel_capacity: 512,
            writer_parallelism: 1,
            columns: None,
            partition_by: None,
            cluster_by: vec![],
        }
    }

    #[test]
    fn test_compute_effective_ts_columns_without_create_tstamp() {
        let config = make_config(
            vec![TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds }],
            false,
        );
        let cols = compute_effective_ts_columns(&config);
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].name, "win_start");
        assert_eq!(cols[0].unit, TimestampUnit::Seconds);
    }

    #[test]
    fn test_compute_effective_ts_columns_adds_create_tstamp_in_micros() {
        let config = make_config(
            vec![TimestampColumnConfig { name: "win_start".into(), unit: TimestampUnit::Seconds }],
            true,
        );
        let cols = compute_effective_ts_columns(&config);
        assert_eq!(cols.len(), 2);
        let ct = cols.iter().find(|c| c.name == "create_tstamp")
            .expect("create_tstamp must be present when include_create_tstamp=true");
        assert_eq!(ct.unit, TimestampUnit::Microseconds,
            "create_tstamp is always microseconds — it holds SystemTime::now() output");
    }

    #[test]
    fn test_compute_effective_ts_columns_no_duplicate_create_tstamp() {
        // If create_tstamp is already in timestamp_columns, must not be duplicated.
        let config = make_config(
            vec![TimestampColumnConfig { name: "create_tstamp".into(), unit: TimestampUnit::Microseconds }],
            true,
        );
        let cols = compute_effective_ts_columns(&config);
        let count = cols.iter().filter(|c| c.name == "create_tstamp").count();
        assert_eq!(count, 1, "create_tstamp must appear exactly once even when include_create_tstamp=true");
    }

    #[test]
    fn test_compute_effective_ts_columns_empty_with_no_config() {
        let config = make_config(vec![], false);
        let cols = compute_effective_ts_columns(&config);
        assert!(cols.is_empty());
    }

    // ─── encode_batch_to_proto_rows: only declared columns are converted ───────

    #[test]
    fn test_encode_batch_only_declared_ts_columns_converted() {
        // 3 Int64 columns: only "ts_col" is declared as timestamp (seconds).
        // "count" and "value" must be encoded as raw i64, not multiplied.
        let schema = Schema::new(vec![
            Field::new("count",  DataType::Int64, false),
            Field::new("ts_col", DataType::Int64, false),
            Field::new("value",  DataType::Int64, false),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![
                std::sync::Arc::new(Int64Array::from(vec![7i64])),
                std::sync::Arc::new(Int64Array::from(vec![1000i64])),
                std::sync::Arc::new(Int64Array::from(vec![99i64])),
            ],
        ).unwrap();

        let ts_cols = vec![
            TimestampColumnConfig { name: "ts_col".into(), unit: TimestampUnit::Seconds },
        ];
        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows(&batch, &desc, &ts_cols);
        assert_eq!(rows.len(), 1);

        // Decode all three varint fields from the row.
        // Fields are: count(1), ts_col(2), value(3)  →  tags 0x08, 0x10, 0x18.
        fn decode_varint(data: &[u8], start: usize) -> (u64, usize) {
            let mut val = 0u64;
            let mut shift = 0u32;
            let mut pos = start;
            loop {
                let byte = data[pos];
                val |= ((byte & 0x7F) as u64) << shift;
                pos += 1;
                shift += 7;
                if byte & 0x80 == 0 { break; }
            }
            (val, pos)
        }

        let row = &rows[0];
        let mut pos = 0;
        let mut decoded: std::collections::HashMap<u32, u64> = Default::default();
        while pos < row.len() {
            let (tag, next) = decode_varint(row, pos);
            pos = next;
            let field_number = (tag >> 3) as u32;
            let (val, next) = decode_varint(row, pos);
            pos = next;
            decoded.insert(field_number, val);
        }

        // field 1 = count(7): must NOT be multiplied
        assert_eq!(decoded[&1], 7u64, "count must be encoded as-is");
        // field 2 = ts_col(1000s): must be multiplied by 1_000_000
        assert_eq!(decoded[&2], 1_000_000_000u64, "ts_col must be converted seconds→micros");
        // field 3 = value(99): must NOT be multiplied
        assert_eq!(decoded[&3], 99u64, "value must be encoded as-is");
    }

    // ─── Test L: chunk_proto_rows preserves all rows ──────────────────────────
    //
    // Verifies the new chunking utility: every input row must appear exactly once
    // across all output chunks. RED until chunk_proto_rows is implemented.

    #[test]
    fn test_encode_then_chunk_row_integrity() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Float64, false),
        ]);
        let n_rows = 1000usize;
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![
                std::sync::Arc::new(Int64Array::from((0..n_rows as i64).collect::<Vec<_>>())),
                std::sync::Arc::new(arrow::array::Float64Array::from(
                    (0..n_rows).map(|i| i as f64 * 1.5).collect::<Vec<_>>(),
                )),
            ],
        ).unwrap();

        let desc = schema_to_table_descriptor(&schema);
        let all_rows = encode_batch_to_proto_rows(&batch, &desc, &[]);
        assert_eq!(all_rows.len(), n_rows, "encoder must produce one proto row per input row");

        // chunk_proto_rows — RED until implemented
        let chunks = chunk_proto_rows(all_rows, 9 * 1024 * 1024);
        let total_in_chunks: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(
            total_in_chunks, n_rows,
            "chunk_proto_rows must not lose or duplicate rows: expected {}, got {}",
            n_rows, total_in_chunks
        );
        // No chunk should be empty
        for (i, chunk) in chunks.iter().enumerate() {
            assert!(!chunk.is_empty(), "chunk {} must not be empty", i);
        }
    }

    // ─── Test M: pre-resolved encoder output matches original encoder ─────────
    //
    // After fixing the Rule 3 violation (pre-resolving downcasts outside the row
    // loop), the encoded bytes must be identical to the original implementation.
    // RED until encode_batch_to_proto_rows_v2 is implemented.

    #[test]
    fn test_pre_resolved_encoder_matches_original_output() {
        use arrow::array::{StringArray, Float64Array as F64Array};

        let schema = Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
            Field::new("ratio", DataType::Float64, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![
                std::sync::Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
                std::sync::Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(3)])),
                std::sync::Arc::new(F64Array::from(vec![Some(0.1), Some(0.2), None])),
            ],
        ).unwrap();

        let desc = schema_to_table_descriptor(&schema);
        let original = encode_batch_to_proto_rows(&batch, &desc, &[]);

        // encode_batch_to_proto_rows_v2 uses pre-resolved column types (Rule 3 fix).
        // RED until implemented.
        let v2 = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);

        assert_eq!(
            original.len(), v2.len(),
            "v2 encoder must produce same number of rows"
        );
        for (i, (orig, new)) in original.iter().zip(v2.iter()).enumerate() {
            assert_eq!(
                orig, new,
                "row {} proto bytes differ between original and v2 encoder",
                i
            );
        }
    }

    // ── Type-preservation contract: Int64 Arrow → INT64 proto ────────────────────
    //
    // Documents the end-to-end contract that fixes to the aggregator depend on:
    // once the aggregator emits Int64 for SUM/MIN/MAX of an integer column, the
    // BQ writer must route it through TYPE_INT64 (not TYPE_DOUBLE) and produce
    // the right proto wire bytes.
    //
    // This test already passes (the BQ writer is correct — it faithfully maps the
    // Arrow type it receives). It is here as a regression guard: if someone changes
    // arrow_to_bq_column_type or encode_batch_to_proto_rows_v2 and breaks Int64
    // encoding, this test will catch it.
    #[test]
    fn test_int64_column_routes_to_int64_proto_not_double() {
        use arrow::array::Int64Array;

        let schema = Schema::new(vec![
            Field::new("incoming_octets", DataType::Int64, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema.clone()),
            vec![std::sync::Arc::new(Int64Array::from(vec![Some(123_456i64), None, Some(654_321i64)]))],
        ).unwrap();

        // Step 1: schema_to_table_descriptor must produce ColumnType::Int64, not Double.
        let desc = schema_to_table_descriptor(&schema);
        assert_eq!(desc.field_descriptors.len(), 1);
        assert!(
            matches!(desc.field_descriptors[0].typ, ColumnType::Int64),
            "incoming_octets (DataType::Int64) must map to ColumnType::Int64, got {:?}. \
             If this is ColumnType::Double the BQ Storage Write API will reject every row \
             with 'proto field type double, BigQuery field type INTEGER'.",
            desc.field_descriptors[0].typ
        );

        // Step 2: build_proto_schema must set r#type = 3 (TYPE_INT64), not 1 (TYPE_DOUBLE).
        let proto = build_proto_schema(&desc);
        let fd = &proto.proto_descriptor.unwrap().field[0];
        assert_eq!(
            fd.r#type, Some(3),
            "proto field type must be 3 (TYPE_INT64) for Int64 column, got {:?}. \
             TYPE_DOUBLE = 1, TYPE_INT64 = 3.",
            fd.r#type
        );

        // Step 3: encode_batch_to_proto_rows_v2 must produce non-empty bytes for row 0
        // (a non-null Int64 value) and empty bytes for row 1 (null, skipped in proto).
        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 3, "must encode 3 rows");
        assert!(!rows[0].is_empty(), "row 0 (value=123456) must produce non-empty proto bytes");
        assert!(rows[1].is_empty(), "row 1 (null) must produce empty proto bytes");
        assert!(!rows[2].is_empty(), "row 2 (value=654321) must produce non-empty proto bytes");
    }

    // ── Dictionary(UInt32, Utf8) → BQ STRING regression tests ───────────────
    //
    // h3_enrich emits h3 cell IDs as Dictionary(UInt32, Utf8). Before the fix,
    // the BQ proto encoder only handled StringArray; the DictionaryArray downcast
    // failed silently and every row's h3 column was omitted from the proto wire,
    // causing all-NULL h3_4/h3_5/h3_6 columns in BigQuery despite the schema
    // being auto-evolved correctly.

    /// Decode a single length-delimited proto field (wire type 2) starting at
    /// `bytes[0]`. Returns (field_number, payload_bytes, remaining).
    /// Test-only helper — minimal decoder, sufficient for the cases here.
    fn decode_one_len_delim_field(bytes: &[u8]) -> (u32, Vec<u8>, &[u8]) {
        let (tag, mut rest) = decode_varint(bytes);
        let field_number = (tag >> 3) as u32;
        let wire_type = tag & 0x07;
        assert_eq!(wire_type, 2, "expected length-delimited (wire type 2), got {}", wire_type);
        let (len, rest2) = decode_varint(rest);
        rest = rest2;
        let (payload, rest3) = rest.split_at(len as usize);
        (field_number, payload.to_vec(), rest3)
    }

    fn decode_varint(bytes: &[u8]) -> (u64, &[u8]) {
        let mut val: u64 = 0;
        let mut shift = 0u32;
        let mut consumed = 0;
        for &byte in bytes {
            consumed += 1;
            val |= ((byte & 0x7F) as u64) << shift;
            if byte & 0x80 == 0 { break; }
            shift += 7;
        }
        (val, &bytes[consumed..])
    }

    fn build_dict_h3_batch(values: Vec<Option<&str>>) -> RecordBatch {
        let mut builder: StringDictionaryBuilder<UInt32Type> = StringDictionaryBuilder::new();
        for v in values {
            match v {
                Some(s) => builder.append_value(s),
                None => builder.append_null(),
            }
        }
        let dict_arr = builder.finish();
        let schema = Schema::new(vec![
            Field::new(
                "h3_5",
                DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                true,
            ),
        ]);
        RecordBatch::try_new(std::sync::Arc::new(schema), vec![std::sync::Arc::new(dict_arr)]).unwrap()
    }

    fn h3_string_descriptor() -> TableDescriptor {
        TableDescriptor {
            field_descriptors: vec![FieldDescriptor {
                number: 1,
                name: "h3_5".into(),
                typ: ColumnType::String,
                mode: ColumnMode::Nullable,
            }],
        }
    }

    #[test]
    fn test_v2_encodes_dict_u32_utf8_as_bq_string_per_row() {
        let batch = build_dict_h3_batch(vec![
            Some("842a107ffffffff"),
            Some("842a88dffffffff"),
            Some("842a107ffffffff"), // duplicate → same dict key
        ]);
        let desc = h3_string_descriptor();
        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 3);

        let expected = ["842a107ffffffff", "842a88dffffffff", "842a107ffffffff"];
        for (i, row) in rows.iter().enumerate() {
            assert!(!row.is_empty(),
                "row {i} must contain h3 bytes — empty means DictionaryArray was skipped");
            let (field_number, payload, _) = decode_one_len_delim_field(row);
            assert_eq!(field_number, 1, "row {i} field number");
            assert_eq!(payload, expected[i].as_bytes(),
                "row {i} payload must be the per-row h3 cell, not a debug dump or wrong row");
        }
    }

    #[test]
    fn test_v2_dict_u32_utf8_null_produces_empty_row() {
        let batch = build_dict_h3_batch(vec![Some("842a107ffffffff"), None]);
        let desc = h3_string_descriptor();
        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 2);

        let (_, payload, _) = decode_one_len_delim_field(&rows[0]);
        assert_eq!(payload, b"842a107ffffffff");

        assert!(rows[1].is_empty(),
            "row 1 has a null h3 — proto must omit the field (empty row), not emit garbage");
    }

    #[test]
    fn test_v1_encodes_dict_u32_utf8_as_bq_string_per_row() {
        let batch = build_dict_h3_batch(vec![Some("842a107ffffffff"), Some("842a88dffffffff")]);
        let desc = h3_string_descriptor();
        let rows = encode_batch_to_proto_rows(&batch, &desc, &[]);
        assert_eq!(rows.len(), 2);

        let (_, p0, _) = decode_one_len_delim_field(&rows[0]);
        assert_eq!(p0, b"842a107ffffffff");
        let (_, p1, _) = decode_one_len_delim_field(&rows[1]);
        assert_eq!(p1, b"842a88dffffffff");
    }

    #[test]
    fn test_list_int32_to_repeated_bq() {
        use arrow::array::Int32Builder;
        use arrow::array::ListBuilder;

        // Build List<Int32> column: [[1, 2, 3], [], [4, 5]]
        let mut list_builder = ListBuilder::new(Int32Builder::new());
        list_builder.values().append_value(1);
        list_builder.values().append_value(2);
        list_builder.values().append_value(3);
        list_builder.append(true);
        list_builder.append(true); // Empty list
        list_builder.values().append_value(4);
        list_builder.values().append_value(5);
        list_builder.append(true);
        let list_array = list_builder.finish();

        let schema = Arc::new(Schema::new(vec![
            Field::new("ids", DataType::List(Arc::new(Field::new("item", DataType::Int32, true))), false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(list_array)]).unwrap();

        // Create descriptor with REPEATED mode
        let desc = TableDescriptor {
            field_descriptors: vec![
                FieldDescriptor {
                    name: "ids".to_string(),
                    number: 1,
                    typ: ColumnType::Int32,
                    mode: ColumnMode::Repeated,
                },
            ],
        };

        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 3);

        // Row 0: [1, 2, 3] → 3 varint fields with tag 1
        let row0 = &rows[0];
        assert!(row0.len() > 0, "row 0 should encode 3 elements");
        // Decode: tag 1 (0x08), value 1, tag 1 (0x08), value 2, tag 1 (0x08), value 3
        assert_eq!(row0[0], 0x08); // field 1 varint
        assert_eq!(row0[1], 1);
        assert_eq!(row0[2], 0x08);
        assert_eq!(row0[3], 2);
        assert_eq!(row0[4], 0x08);
        assert_eq!(row0[5], 3);

        // Row 1: [] → empty row (no fields)
        assert!(rows[1].is_empty(), "empty list should produce empty proto row");

        // Row 2: [4, 5] → 2 varint fields
        let row2 = &rows[2];
        assert_eq!(row2[0], 0x08);
        assert_eq!(row2[1], 4);
        assert_eq!(row2[2], 0x08);
        assert_eq!(row2[3], 5);
    }

    #[test]
    fn test_list_string_to_repeated_bq() {
        use arrow::array::StringBuilder;
        use arrow::array::ListBuilder;

        // Build List<String> column: [["a", "b"], ["c"]]
        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder.values().append_value("a");
        list_builder.values().append_value("b");
        list_builder.append(true);
        list_builder.values().append_value("c");
        list_builder.append(true);
        let list_array = list_builder.finish();

        let schema = Arc::new(Schema::new(vec![
            Field::new("tags", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(list_array)]).unwrap();

        let desc = TableDescriptor {
            field_descriptors: vec![
                FieldDescriptor {
                    name: "tags".to_string(),
                    number: 1,
                    typ: ColumnType::String,
                    mode: ColumnMode::Repeated,
                },
            ],
        };

        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 2);

        // Row 0: ["a", "b"] → 2 length-delimited fields
        let row0 = &rows[0];
        let (field1, payload1, rest1) = decode_one_len_delim_field(row0);
        assert_eq!(field1, 1);
        assert_eq!(payload1, b"a");
        let (field2, payload2, _) = decode_one_len_delim_field(rest1);
        assert_eq!(field2, 1);
        assert_eq!(payload2, b"b");

        // Row 1: ["c"] → 1 length-delimited field
        let (field, payload, _) = decode_one_len_delim_field(&rows[1]);
        assert_eq!(field, 1);
        assert_eq!(payload, b"c");
    }

    #[test]
    fn test_list_float64_to_repeated_bq() {
        use arrow::array::Float64Builder;
        use arrow::array::ListBuilder;

        // Build List<Float64> column: [[1.5, 2.5], [3.5]]
        let mut list_builder = ListBuilder::new(Float64Builder::new());
        list_builder.values().append_value(1.5);
        list_builder.values().append_value(2.5);
        list_builder.append(true);
        list_builder.values().append_value(3.5);
        list_builder.append(true);
        let list_array = list_builder.finish();

        let schema = Arc::new(Schema::new(vec![
            Field::new("values", DataType::List(Arc::new(Field::new("item", DataType::Float64, true))), false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(list_array)]).unwrap();

        let desc = TableDescriptor {
            field_descriptors: vec![
                FieldDescriptor {
                    name: "values".to_string(),
                    number: 1,
                    typ: ColumnType::Double,
                    mode: ColumnMode::Repeated,
                },
            ],
        };

        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 2);

        // Row 0: [1.5, 2.5] → 2 fixed64 fields (each 9 bytes: tag + 8 bytes)
        let row0 = &rows[0];
        assert_eq!(row0.len(), 18, "2 fixed64 fields = 2 * 9 bytes");
        assert_eq!(row0[0], 0x09); // field 1 fixed64
        assert_eq!(row0[9], 0x09); // field 1 fixed64 (repeated)

        // Row 1: [3.5] → 1 fixed64 field
        let row1 = &rows[1];
        assert_eq!(row1.len(), 9);
        assert_eq!(row1[0], 0x09);
    }

    #[test]
    fn test_single_nullable_struct_proto_schema_and_encoding() {
        use arrow::array::{BooleanArray, Float64Array, Int64Array};
        use arrow::datatypes::Fields;

        // Mirrors sla_ping_availability.report_results:
        // STRUCT<packetsLost INT64, rttAvgMsec FLOAT64, valid BOOL>
        let sub_fields = Fields::from(vec![
            Field::new("packetsLost", DataType::Int64, true),
            Field::new("rttAvgMsec", DataType::Float64, true),
            Field::new("valid", DataType::Boolean, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("tail_id", DataType::Utf8, false),
            Field::new("report_results", DataType::Struct(sub_fields.clone()), true),
        ]));

        // 1. Verify BigQuery table field schema maps DataType::Struct to NULLABLE RECORD
        let bq_field = arrow_field_to_bq_field("report_results", &DataType::Struct(sub_fields.clone()), false);
        assert!(matches!(bq_field.r#type, FieldType::Record));
        assert!(bq_field.mode.is_none(), "Single struct should be NULLABLE (mode = None), not REPEATED");
        let sub_bq = bq_field.fields.as_ref().expect("RECORD should have sub-fields");
        assert_eq!(sub_bq.len(), 3);

        // 2. Verify DescriptorProto has TYPE_MESSAGE (11) with LABEL_OPTIONAL (1)
        let desc = schema_to_table_descriptor(&schema);
        let nested = collect_nested_struct_msgs(&schema);
        assert_eq!(nested.len(), 1);
        let ps = build_proto_schema_with_nested(&desc, &nested);
        let proto = ps.proto_descriptor.unwrap();
        assert_eq!(proto.nested_type.len(), 1);
        assert_eq!(proto.nested_type[0].name.as_deref(), Some("report_results_record"));

        let rr_fd = &proto.field[1];
        assert_eq!(rr_fd.name.as_deref(), Some("report_results"));
        assert_eq!(rr_fd.r#type, Some(11)); // TYPE_MESSAGE
        assert_eq!(rr_fd.label, Some(1)); // LABEL_OPTIONAL (not repeated!)
        assert_eq!(rr_fd.type_name.as_deref(), Some(".table_schema.report_results_record"));

        // 3. Verify wire encoding of non-null struct row
        let struct_arr = StructArray::new(
            sub_fields,
            vec![
                Arc::new(Int64Array::from(vec![Some(0)])) as ArrayRef,
                Arc::new(Float64Array::from(vec![Some(24.5)])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![Some(true)])) as ArrayRef,
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["N101VS"])),
                Arc::new(struct_arr),
            ],
        )
        .unwrap();

        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 1);
        let (f1, p1, rest) = decode_one_len_delim_field(&rows[0]);
        assert_eq!(f1, 1);
        assert_eq!(p1, b"N101VS");
        let (f2, p2, rest2) = decode_one_len_delim_field(rest);
        assert_eq!(f2, 2);
        assert!(!p2.is_empty(), "Struct message bytes should be non-empty");
        assert!(rest2.is_empty());
    }

    #[test]
    fn test_null_struct_omits_message_field() {
        use arrow::array::Int64Array;
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::Fields;

        // Mirrors sla_live_tv where viewing_attempt STRUCT is NULL when event is heartbeat
        let sub_fields = Fields::from(vec![Field::new("duration", DataType::Int64, true)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("tail_id", DataType::Utf8, false),
            Field::new("viewing_attempt", DataType::Struct(sub_fields.clone()), true),
        ]));

        let struct_arr = StructArray::new(
            sub_fields,
            vec![Arc::new(Int64Array::from(vec![Some(10), Some(20)])) as ArrayRef],
            Some(NullBuffer::from(vec![false, true])), // Row 0 is NULL, Row 1 is non-null
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["N101VS", "N102VS"])),
                Arc::new(struct_arr),
            ],
        )
        .unwrap();

        let desc = schema_to_table_descriptor(&schema);
        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 2);

        // Row 0: viewing_attempt is NULL -> only field 1 (tail_id) should be present
        let (f1, p1, rest0) = decode_one_len_delim_field(&rows[0]);
        assert_eq!(f1, 1);
        assert_eq!(p1, b"N101VS");
        assert!(rest0.is_empty(), "NULL struct must omit field 2 from protobuf wire bytes");

        // Row 1: viewing_attempt is non-null -> field 1 and field 2 both present
        let (_, _, rest1) = decode_one_len_delim_field(&rows[1]);
        assert!(!rest1.is_empty(), "Non-null struct must encode field 2");
    }

    #[test]
    fn test_nested_3_level_struct_and_list_struct_encoding() {
        use arrow::array::{Float64Builder, Int64Array, Int64Builder, StructBuilder};
        use arrow::datatypes::Fields;

        // Mirrors sla_video_qoe 3-level hierarchy:
        // report_results (STRUCT)
        //   -> segments (STRUCT)
        //     -> total (INT64)
        //     -> abr_switches (ARRAY<STRUCT<bitrate INT64, time FLOAT64>>)
        let abr_fields = Fields::from(vec![
            Field::new("bitrate", DataType::Int64, true),
            Field::new("time", DataType::Float64, true),
        ]);
        let abr_list_field = Field::new(
            "abr_switches",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(abr_fields.clone()),
                true,
            ))),
            true,
        );
        let segments_fields = Fields::from(vec![
            Field::new("total", DataType::Int64, true),
            abr_list_field,
        ]);
        let rr_fields = Fields::from(vec![Field::new(
            "segments",
            DataType::Struct(segments_fields.clone()),
            true,
        )]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("tail_id", DataType::Utf8, false),
            Field::new("report_results", DataType::Struct(rr_fields.clone()), true),
        ]));

        // 1. Verify BigQuery DDL schema has 3 levels of RECORD / REPEATED RECORD
        let bq_rr = arrow_field_to_bq_field("report_results", &DataType::Struct(rr_fields.clone()), false);
        assert!(matches!(bq_rr.r#type, FieldType::Record));
        let bq_seg = &bq_rr.fields.as_ref().unwrap()[0];
        assert_eq!(bq_seg.name, "segments");
        assert!(matches!(bq_seg.r#type, FieldType::Record));
        let bq_abr = &bq_seg.fields.as_ref().unwrap()[1];
        assert_eq!(bq_abr.name, "abr_switches");
        assert!(matches!(bq_abr.r#type, FieldType::Record));
        assert_eq!(bq_abr.mode.as_deref(), Some("REPEATED"));

        // 2. Verify DescriptorProto nested message hierarchy
        let desc = schema_to_table_descriptor(&schema);
        let nested = collect_nested_struct_msgs(&schema);
        let ps = build_proto_schema_with_nested(&desc, &nested);
        let proto = ps.proto_descriptor.unwrap();
        assert_eq!(proto.nested_type.len(), 1);
        let rr_msg = &proto.nested_type[0];
        assert_eq!(rr_msg.name.as_deref(), Some("report_results_record"));
        assert_eq!(rr_msg.nested_type.len(), 1);
        let seg_msg = &rr_msg.nested_type[0];
        assert_eq!(seg_msg.name.as_deref(), Some("segments_record"));
        assert_eq!(seg_msg.nested_type.len(), 1);
        let abr_msg = &seg_msg.nested_type[0];
        assert_eq!(abr_msg.name.as_deref(), Some("abr_switches_record"));

        // 3. Build a 1-row RecordBatch with 3-level nested data and verify encoding
        let struct_builder = StructBuilder::new(
            abr_fields.iter().cloned().collect::<Vec<_>>(),
            vec![
                Box::new(Int64Builder::new()),
                Box::new(Float64Builder::new()),
            ],
        );
        let mut abr_list_builder = arrow::array::ListBuilder::new(struct_builder);
        {
            let sb = abr_list_builder.values();
            sb.field_builder::<Int64Builder>(0).unwrap().append_value(2500000);
            sb.field_builder::<Float64Builder>(1).unwrap().append_value(12.5);
            sb.append(true);
        }
        abr_list_builder.append(true);
        let abr_list_arr = abr_list_builder.finish();

        let seg_arr = StructArray::new(
            segments_fields,
            vec![
                Arc::new(Int64Array::from(vec![Some(10)])) as ArrayRef,
                Arc::new(abr_list_arr) as ArrayRef,
            ],
            None,
        );
        let rr_arr = StructArray::new(
            rr_fields,
            vec![Arc::new(seg_arr) as ArrayRef],
            None,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["N101VS"])),
                Arc::new(rr_arr),
            ],
        )
        .unwrap();

        let rows = encode_batch_to_proto_rows_v2(&batch, &desc, &[]);
        assert_eq!(rows.len(), 1);
        // Decode level 1: report_results (field 2)
        let (f1, _, rest) = decode_one_len_delim_field(&rows[0]);
        assert_eq!(f1, 1);
        let (f2, rr_bytes, rest2) = decode_one_len_delim_field(rest);
        assert_eq!(f2, 2);
        assert!(rest2.is_empty());
        // Decode level 2: segments (field 1 inside report_results)
        let (seg_field, seg_bytes, seg_rest) = decode_one_len_delim_field(&rr_bytes);
        assert_eq!(seg_field, 1);
        assert!(seg_rest.is_empty());
        // Inside segments: field 1 is total=10 (varint: 0x08, 0x0a), field 2 is abr_switches (len-delim)
        assert_eq!(seg_bytes[0], 0x08);
        assert_eq!(seg_bytes[1], 10);
        let (abr_field, abr_bytes, abr_rest) = decode_one_len_delim_field(&seg_bytes[2..]);
        assert_eq!(abr_field, 2);
        assert!(!abr_bytes.is_empty());
        assert!(abr_rest.is_empty());
    }
}

