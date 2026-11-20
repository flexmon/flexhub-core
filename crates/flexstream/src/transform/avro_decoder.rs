//! Avro → Arrow columnar decoder.
//!
//! Decodes a batch of Confluent-serialized Avro messages directly into
//! Arrow RecordBatches, avoiding per-row object allocation.

use anyhow::{Context, Result};
use apache_avro::{from_avro_datum, types::Value as AvroValue, Schema as AvroSchema};
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
#[allow(unused_imports)]
use arrow_schema::FieldRef;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::warn;

use crate::source::schema_registry::SchemaRegistryClient;

/// Per-batch decode accounting.
///
/// The fallback path — decoding with the startup schema because a message carried no
/// Confluent schema id, or because its id could not be fetched — is the one remaining
/// place where field *order* decides the answer. Two schemas of the same shape with two
/// same-typed fields transposed both decode without error, so a wrong choice here
/// yields a healthy pod, the right row count and wrong values. It therefore has to be
/// measured rather than assumed rare; [`FallbackReporter`] turns these counts into a
/// metric and a log line.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DecodeStats {
    /// Messages in the batch.
    pub total: usize,
    /// Messages decoded with `fallback_schema` rather than their own schema.
    pub fallback: usize,
    /// Of `fallback`, those carrying no Confluent prefix at all (a producer that does
    /// not use the convention — no id will ever appear for this source).
    pub unframed: usize,
}

/// Decode a batch of Avro payloads into an Arrow RecordBatch.
///
/// Thin wrapper over [`decode_batch_with_stats`] for callers that do not account for
/// fallback decodes (tests, and any path where the schema is known to be exact).
pub fn decode_batch(
    payloads: &[&[u8]],
    schema_cache: &HashMap<i32, Arc<AvroSchema>>,
    fallback_schema: &AvroSchema,
    arrow_schema: &Schema,
) -> Result<RecordBatch> {
    decode_batch_with_stats(payloads, schema_cache, fallback_schema, arrow_schema).map(|(b, _)| b)
}

/// Decode a batch of Avro payloads into an Arrow RecordBatch, reporting how many
/// messages had to fall back to `fallback_schema`.
///
/// Each payload is expected to be Confluent wire-format encoded:
/// [0x00][4-byte schema ID][avro binary data]
///
/// `schema_cache` maps Confluent schema IDs to their parsed AvroSchemas.
/// When a message's schema ID is present in the cache, that schema is used for
/// decoding — enabling correct handling of producers with older or newer schema
/// versions (e.g. bakery rollouts where old satellites still encode with schema
/// v12 while new ones use v14). Messages with an unknown schema ID or no valid
/// Confluent prefix fall back to `fallback_schema`.
pub fn decode_batch_with_stats(
    payloads: &[&[u8]],
    schema_cache: &HashMap<i32, Arc<AvroSchema>>,
    fallback_schema: &AvroSchema,
    arrow_schema: &Schema,
) -> Result<(RecordBatch, DecodeStats)> {
    let num_rows = payloads.len();
    let mut stats = DecodeStats { total: num_rows, ..Default::default() };

    // Pre-allocate builders for each column
    let mut builders: Vec<TypedBuilder> = arrow_schema
        .fields()
        .iter()
        .map(|field| make_builder(field.data_type(), num_rows))
        .collect();

    // Pre-compute per-schema field index mappings for all unique schema_ids in
    // this batch. Keyed by schema_id (-1 = no valid Confluent prefix → fallback).
    // Built once per unique schema, reused for all messages of that schema.
    let mut index_by_schema: HashMap<i32, Vec<Option<usize>>> = HashMap::new();
    for payload in payloads {
        let sid = SchemaRegistryClient::extract_schema_id(payload).unwrap_or(-1);
        if !index_by_schema.contains_key(&sid) {
            let avro = schema_cache.get(&sid).map(|s| s.as_ref()).unwrap_or(fallback_schema);
            index_by_schema.insert(sid, build_field_index(avro, arrow_schema));
        }
    }

    // Decode each message and append to builders
    for payload in payloads {
        let wire_id = SchemaRegistryClient::extract_schema_id(payload);
        let sid = wire_id.unwrap_or(-1);
        let decode_schema = match schema_cache.get(&sid) {
            Some(s) => s.as_ref(),
            None => {
                stats.fallback += 1;
                if wire_id.is_none() {
                    stats.unframed += 1;
                }
                fallback_schema
            }
        };
        let mapping = index_by_schema.get(&sid).map(|v| v.as_slice());

        let avro_bytes = SchemaRegistryClient::strip_confluent_prefix(payload);
        let mut reader = &avro_bytes[..];

        match from_avro_datum(decode_schema, &mut reader, None) {
            Ok(value) => {
                append_avro_value_to_builders(&value, arrow_schema, &mut builders, mapping)?;
            }
            Err(e) => {
                warn!(error = %e, "Failed to decode Avro datum, appending nulls — schema mismatch? Check if producer schema evolved past the registered schema.");
                for builder in builders.iter_mut() {
                    builder.append_null();
                }
            }
        }
    }

    // Finish builders into arrays
    let arrays: Vec<Arc<dyn arrow::array::Array>> = builders
        .iter_mut()
        .map(|b| b.finish())
        .collect();

    let batch = RecordBatch::try_new(Arc::new(arrow_schema.clone()), arrays)
        .context("Failed to create RecordBatch from decoded Avro")?;
    Ok((batch, stats))
}

/// Reports [`DecodeStats`] for one source.
///
/// Warns the first time a source falls back, then stays quiet and lets the
/// `flexstream_avro_fallback_decodes_total` counter carry the volume — a per-batch
/// warning on a source whose producer does not use the Confluent convention would be
/// every batch forever. The counter is the running total; this type deliberately keeps
/// no tally of its own, since a second copy that nothing exposes is only a way to
/// disagree with the metric.
pub struct FallbackReporter {
    source: String,
    warned: bool,
}

impl FallbackReporter {
    pub fn new(source: impl Into<String>) -> Self {
        Self { source: source.into(), warned: false }
    }

    /// Report one batch's stats, emitting the first-fallback warning if warranted.
    ///
    /// Returns immediately on the healthy path — the Prometheus label lookup is not
    /// paid for when nothing fell back.
    pub fn record(&mut self, stats: DecodeStats, metrics: &crate::metrics::prometheus::FlexStreamMetrics) {
        if stats.fallback == 0 {
            return;
        }
        metrics
            .avro_fallback_decodes
            .with_label_values(&[self.source.as_str()])
            .inc_by(stats.fallback as u64);

        if !self.warned {
            self.warned = true;
            if stats.unframed == stats.fallback {
                warn!(
                    source = %self.source,
                    messages = stats.fallback,
                    "Messages carry no Confluent schema id — decoding with the startup schema. \
                     This producer does not stamp schema ids, so field ORDER decides the result \
                     and a transposed pair of same-typed fields would decode silently. Watch \
                     flexstream_avro_fallback_decodes_total."
                );
            } else {
                warn!(
                    source = %self.source,
                    messages = stats.fallback,
                    unframed = stats.unframed,
                    "Messages could not be decoded by their own schema id — falling back to the \
                     startup schema. Either the id is missing from the wire or the registry \
                     lookup failed. Watch flexstream_avro_fallback_decodes_total."
                );
            }
        }
    }
}

/// Build a field index mapping: for each Arrow field, what position is it in the Avro schema?
/// Used to efficiently map decoded Avro record fields to Arrow column builders.
fn build_field_index(avro_schema: &AvroSchema, arrow_schema: &Schema) -> Vec<Option<usize>> {
    if let AvroSchema::Record(record) = avro_schema {
        arrow_schema
            .fields()
            .iter()
            .map(|f| record.fields.iter().position(|af| af.name == *f.name()))
            .collect()
    } else {
        vec![None; arrow_schema.fields().len()]
    }
}

/// Merge multiple Arrow schemas into a single unified schema (superset of all fields).
///
/// Used for UNION source support — all sources' schemas are merged so that batches
/// from any source can be projected to a common schema. When two sources declare
/// the same field name with different types, the unified type is promoted to the
/// wider of the two (preserving precision):
///   - any Float* + any numeric → Float64
///   - Int64 + Int32/Int16/Int8 → Int64
///   - Int32 + Int16/Int8 → Int32
///   - same type → unchanged
///   - otherwise → first occurrence wins (downstream cast may fail)
///
/// Without promotion, a Float64 column in source N silently casts to Int64 if
/// source 0 declared the same column as Int64 — losing the fractional part and
/// breaking strict-typed sinks (e.g., BQ Storage Write API).
pub fn merge_arrow_schemas(schemas: &[&Schema]) -> Schema {
    use arrow::datatypes::DataType;

    fn promote(a: &DataType, b: &DataType) -> DataType {
        if a == b { return a.clone(); }
        let is_float = |dt: &DataType| matches!(dt, DataType::Float16 | DataType::Float32 | DataType::Float64);
        let is_int = |dt: &DataType| matches!(dt,
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64);
        // Any float vs any numeric → Float64 (preserves precision of both sides).
        if (is_float(a) && (is_float(b) || is_int(b))) || (is_float(b) && (is_float(a) || is_int(a))) {
            return DataType::Float64;
        }
        // Both ints — widen to the larger signed int.
        if is_int(a) && is_int(b) {
            let rank = |dt: &DataType| match dt {
                DataType::Int8 | DataType::UInt8 => 1,
                DataType::Int16 | DataType::UInt16 => 2,
                DataType::Int32 | DataType::UInt32 => 3,
                DataType::Int64 | DataType::UInt64 => 4,
                _ => 0,
            };
            return if rank(a) >= rank(b) { a.clone() } else { b.clone() };
        }
        // Heterogeneous types we don't try to reconcile — keep the first.
        a.clone()
    }

    let mut seen: HashMap<String, Field> = HashMap::new();
    let mut order: Vec<String> = Vec::new();

    for schema in schemas {
        for field in schema.fields() {
            match seen.get(field.name()) {
                None => {
                    let unified_field = Field::new(field.name(), field.data_type().clone(), true);
                    order.push(field.name().clone());
                    seen.insert(field.name().clone(), unified_field);
                }
                Some(existing) => {
                    let promoted = promote(existing.data_type(), field.data_type());
                    if &promoted != existing.data_type() {
                        seen.insert(field.name().clone(), Field::new(field.name(), promoted, true));
                    }
                }
            }
        }
    }

    let fields: Vec<Field> = order.iter().map(|name| seen[name].clone()).collect();
    Schema::new(fields)
}

/// Project a decoded RecordBatch from a source-specific schema to a unified schema.
///
/// Columns present in both schemas are copied. Columns in the unified schema but
/// missing from the source batch are filled with null arrays. Column order matches
/// the unified schema.
pub fn project_batch_to_unified(batch: &RecordBatch, unified_schema: Arc<Schema>) -> Result<RecordBatch> {
    let source_schema = batch.schema();

    let arrays: Vec<Arc<dyn arrow::array::Array>> = unified_schema
        .fields()
        .iter()
        .map(|field| {
            if let Ok(idx) = source_schema.index_of(field.name()) {
                let col = batch.column(idx);
                if col.data_type() == field.data_type() {
                    Arc::clone(col)
                } else {
                    arrow::compute::cast(col.as_ref(), field.data_type())
                        .unwrap_or_else(|_| new_null_array(field.data_type(), batch.num_rows()))
                }
            } else {
                new_null_array(field.data_type(), batch.num_rows())
            }
        })
        .collect();

    RecordBatch::try_new(unified_schema, arrays)
        .context("Failed to project batch to unified schema")
}

/// Map an Avro schema to an Arrow schema.
pub fn avro_to_arrow_schema(avro_schema: &AvroSchema) -> Result<Schema> {
    let fields: Vec<Field> = match avro_schema {
        AvroSchema::Record(record) => {
            record
                .fields
                .iter()
                .filter_map(|f| avro_type_to_arrow_field(&f.name, &f.schema))
                .collect()
        }
        _ => anyhow::bail!("Expected a Record schema at top level"),
    };

    Ok(Schema::new(fields))
}

/// Convert an Avro field type to an Arrow Field.
fn avro_type_to_arrow_field(name: &str, schema: &AvroSchema) -> Option<Field> {
    let dt = avro_type_to_arrow_datatype(schema)?;
    Some(Field::new(name, dt, true)) // all fields nullable
}

/// Convert an Avro type to an Arrow DataType.
fn avro_type_to_arrow_datatype(schema: &AvroSchema) -> Option<DataType> {
    match schema {
        AvroSchema::Null => None,
        AvroSchema::Boolean => Some(DataType::Boolean),
        AvroSchema::Int => Some(DataType::Int32),
        AvroSchema::Long => Some(DataType::Int64),
        AvroSchema::Float => Some(DataType::Float32),
        AvroSchema::Double => Some(DataType::Float64),
        AvroSchema::String | AvroSchema::Bytes => Some(DataType::Utf8),
        // Avro logical types backed by long
        AvroSchema::TimestampMillis | AvroSchema::TimestampMicros
            | AvroSchema::TimestampNanos | AvroSchema::Date
            | AvroSchema::TimeMillis | AvroSchema::TimeMicros => Some(DataType::Int64),
        AvroSchema::Union(union_schema) => {
            // Common pattern: union of [null, type] → nullable type
            union_schema
                .variants()
                .iter()
                .find(|v| !matches!(v, AvroSchema::Null))
                .and_then(|v| avro_type_to_arrow_datatype(v))
        }
        AvroSchema::Map(_) => Some(DataType::Utf8), // serialize MAP as JSON string
        AvroSchema::Array(inner) => {
            if let Some(inner_dt) = avro_type_to_arrow_datatype(&inner.items) {
                match inner_dt {
                    DataType::Int32 => Some(DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))),
                    DataType::Int64 => Some(DataType::List(Arc::new(Field::new("item", DataType::Int64, true)))),
                    DataType::Float32 => Some(DataType::List(Arc::new(Field::new("item", DataType::Float32, true)))),
                    DataType::Float64 => Some(DataType::List(Arc::new(Field::new("item", DataType::Float64, true)))),
                    DataType::Utf8 => Some(DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))),
                    _ => Some(DataType::Utf8), // Fallback: serialize complex nested arrays as JSON string
                }
            } else {
                Some(DataType::Utf8)
            }
        }
        AvroSchema::Enum(_) => Some(DataType::Utf8), // enum → string (dictionary later)
        AvroSchema::Fixed(fixed) => {
            match fixed.size {
                1 => Some(DataType::UInt8),
                2 => Some(DataType::UInt16),
                4 => Some(DataType::UInt32),
                8 => Some(DataType::UInt64),
                _ => Some(DataType::Binary),
            }
        }
        AvroSchema::Record(_) => Some(DataType::Utf8), // nested record → JSON string
        _ => Some(DataType::Utf8), // fallback
    }
}

/// Pre-resolved builder variants bridging virtual dispatches for Arrow arrays
pub enum TypedBuilder {
    Boolean(BooleanBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    UInt8(UInt8Builder),
    UInt16(UInt16Builder),
    UInt32(UInt32Builder),
    UInt64(UInt64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
    DictionaryUInt16(arrow::array::StringDictionaryBuilder<arrow::datatypes::UInt16Type>),
    DictionaryUInt32(arrow::array::StringDictionaryBuilder<arrow::datatypes::UInt32Type>),
    TimestampSecond(TimestampSecondBuilder),
    TimestampMillisecond(TimestampMillisecondBuilder),
    ListInt32(ListBuilder<Int32Builder>),
    ListInt64(ListBuilder<Int64Builder>),
    ListFloat32(ListBuilder<Float32Builder>),
    ListFloat64(ListBuilder<Float64Builder>),
    ListUtf8(ListBuilder<StringBuilder>),
}

impl TypedBuilder {
    #[inline(always)]
    pub fn append_null(&mut self) {
        match self {
            Self::Boolean(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::UInt8(b) => b.append_null(),
            Self::UInt16(b) => b.append_null(),
            Self::UInt32(b) => b.append_null(),
            Self::UInt64(b) => b.append_null(),
            Self::Float32(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
            Self::DictionaryUInt16(b) => b.append_null(),
            Self::DictionaryUInt32(b) => b.append_null(),
            Self::TimestampSecond(b) => b.append_null(),
            Self::TimestampMillisecond(b) => b.append_null(),
            Self::ListInt32(b) => b.append_null(),
            Self::ListInt64(b) => b.append_null(),
            Self::ListFloat32(b) => b.append_null(),
            Self::ListFloat64(b) => b.append_null(),
            Self::ListUtf8(b) => b.append_null(),
        }
    }

    pub fn finish(&mut self) -> Arc<dyn arrow::array::Array> {
        match self {
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::UInt8(b) => Arc::new(b.finish()),
            Self::UInt16(b) => Arc::new(b.finish()),
            Self::UInt32(b) => Arc::new(b.finish()),
            Self::UInt64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::DictionaryUInt16(b) => Arc::new(b.finish()),
            Self::DictionaryUInt32(b) => Arc::new(b.finish()),
            Self::TimestampSecond(b) => Arc::new(b.finish()),
            Self::TimestampMillisecond(b) => Arc::new(b.finish()),
            Self::ListInt32(b) => Arc::new(b.finish()),
            Self::ListInt64(b) => Arc::new(b.finish()),
            Self::ListFloat32(b) => Arc::new(b.finish()),
            Self::ListFloat64(b) => Arc::new(b.finish()),
            Self::ListUtf8(b) => Arc::new(b.finish()),
        }
    }
}

/// Create an appropriate ArrayBuilder for a given Arrow DataType.
fn make_builder(dt: &DataType, capacity: usize) -> TypedBuilder {
    match dt {
        DataType::Boolean => TypedBuilder::Boolean(BooleanBuilder::with_capacity(capacity)),
        DataType::Int32 => TypedBuilder::Int32(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => TypedBuilder::Int64(Int64Builder::with_capacity(capacity)),
        DataType::UInt8 => TypedBuilder::UInt8(UInt8Builder::with_capacity(capacity)),
        DataType::UInt16 => TypedBuilder::UInt16(UInt16Builder::with_capacity(capacity)),
        DataType::UInt32 => TypedBuilder::UInt32(UInt32Builder::with_capacity(capacity)),
        DataType::UInt64 => TypedBuilder::UInt64(UInt64Builder::with_capacity(capacity)),
        DataType::Float32 => TypedBuilder::Float32(Float32Builder::with_capacity(capacity)),
        DataType::Float64 => TypedBuilder::Float64(Float64Builder::with_capacity(capacity)),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => TypedBuilder::TimestampSecond(TimestampSecondBuilder::with_capacity(capacity)),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => TypedBuilder::TimestampMillisecond(TimestampMillisecondBuilder::with_capacity(capacity)),
        DataType::Dictionary(k, v) if **k == DataType::UInt16 && **v == DataType::Utf8 => TypedBuilder::DictionaryUInt16(arrow::array::StringDictionaryBuilder::new()),
        DataType::Dictionary(k, v) if **k == DataType::UInt32 && **v == DataType::Utf8 => TypedBuilder::DictionaryUInt32(arrow::array::StringDictionaryBuilder::new()),
        DataType::Utf8 => TypedBuilder::Utf8(StringBuilder::new()),
        DataType::List(field) => {
            match field.data_type() {
                DataType::Int32 => TypedBuilder::ListInt32(ListBuilder::new(Int32Builder::with_capacity(capacity))),
                DataType::Int64 => TypedBuilder::ListInt64(ListBuilder::new(Int64Builder::with_capacity(capacity))),
                DataType::Float32 => TypedBuilder::ListFloat32(ListBuilder::new(Float32Builder::with_capacity(capacity))),
                DataType::Float64 => TypedBuilder::ListFloat64(ListBuilder::new(Float64Builder::with_capacity(capacity))),
                DataType::Utf8 => TypedBuilder::ListUtf8(ListBuilder::new(StringBuilder::new())),
                _ => TypedBuilder::Utf8(StringBuilder::new()),
            }
        }
        _ => TypedBuilder::Utf8(StringBuilder::new()),
    }
}

/// Append an Avro record value to the column builders.
fn append_avro_value_to_builders(
    value: &AvroValue,
    schema: &Schema,
    builders: &mut [TypedBuilder],
    schema_to_avro_index: Option<&[Option<usize>]>,
) -> Result<()> {
    match value {
        AvroValue::Record(fields) => {
            if let Some(mapping) = schema_to_avro_index {
                // Name-based mapping (pre-computed by build_field_index): always preferred.
                // Correct even when encode schema and Arrow schema have the same field count
                // but different field order (e.g. producer registered under topic_name subject,
                // consumer built Arrow schema from upstream stream metadata via topic_id subject).
                for (i, avro_idx) in mapping.iter().enumerate() {
                    if let Some(idx) = avro_idx {
                        if let Some((_, avro_val)) = fields.get(*idx) {
                            append_avro_to_builder(avro_val, schema.field(i).data_type(), &mut builders[i]);
                            continue;
                        }
                    }
                    builders[i].append_null();
                }
            } else if fields.len() == schema.fields().len() {
                // Positional fast-path: only when no mapping is available, meaning the encode
                // schema and Arrow schema are known to be identical (same subject, same version).
                for (i, (_, avro_val)) in fields.iter().enumerate() {
                    append_avro_to_builder(avro_val, schema.field(i).data_type(), &mut builders[i]);
                }
            } else {
                // Fallback: fully dynamic lookup (rarely hit but present for structural safety)
                let field_map: HashMap<&str, &AvroValue> =
                    fields.iter().map(|(k, v)| (k.as_str(), v)).collect();
                for (i, field) in schema.fields().iter().enumerate() {
                    if let Some(avro_val) = field_map.get(field.name().as_str()) {
                        append_avro_to_builder(avro_val, field.data_type(), &mut builders[i]);
                    } else {
                        builders[i].append_null();
                    }
                }
            }
        }
        _ => {
            // Not a record — append nulls
            for builder in builders.iter_mut() {
                builder.append_null();
            }
        }
    }
    Ok(())
}

/// Append a single Avro value to the appropriate builder.
fn append_avro_to_builder(value: &AvroValue, dt: &DataType, builder: &mut TypedBuilder) {
    match (value, dt) {
        (AvroValue::Boolean(v), DataType::Boolean) => {
            if let TypedBuilder::Boolean(b) = builder { b.append_value(*v); }
        }
        (AvroValue::Int(v), DataType::Int32) => {
            if let TypedBuilder::Int32(b) = builder { b.append_value(*v); }
        }
        (AvroValue::Long(v), DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_value(*v); }
        }
        (AvroValue::TimestampMillis(v) | AvroValue::TimestampMicros(v), DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_value(*v); }
        }
        (AvroValue::TimestampMillis(v) | AvroValue::TimestampMicros(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _)) => {
            if let TypedBuilder::TimestampMillisecond(b) = builder { b.append_value(*v); }
        }
        (AvroValue::TimestampMillis(v) | AvroValue::TimestampMicros(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _)) => {
            if let TypedBuilder::TimestampSecond(b) = builder { b.append_value(*v / 1000); }
        }
        (AvroValue::Long(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _)) => {
            if let TypedBuilder::TimestampMillisecond(b) = builder { b.append_value(*v); }
        }
        (AvroValue::Long(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _)) => {
            // Note: Data is often millisecond precision from Kafka, if we map a raw long into TimestampSecond, 
            // we assume it is already unix seconds, or truncate it. Assume user specified the type they wanted.
            if let TypedBuilder::TimestampSecond(b) = builder { b.append_value(*v); }
        }
        (AvroValue::Int(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _)) => {
            if let TypedBuilder::TimestampSecond(b) = builder { b.append_value(*v as i64); }
        }
        (AvroValue::Date(v) | AvroValue::TimeMillis(v), DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_value(*v as i64); }
        }
        (AvroValue::Float(v), DataType::Float32) => {
            if let TypedBuilder::Float32(b) = builder { b.append_value(*v); }
        }
        (AvroValue::Double(v), DataType::Float64) => {
            if let TypedBuilder::Float64(b) = builder { b.append_value(*v); }
        }
        (AvroValue::String(v), DataType::Utf8) => {
            if let TypedBuilder::Utf8(b) = builder { b.append_value(v); }
        }
        (AvroValue::String(v), DataType::Dictionary(k, v_type)) if **k == DataType::UInt16 && **v_type == DataType::Utf8 => {
            if let TypedBuilder::DictionaryUInt16(b) = builder { b.append_value(v); }
        }
        (AvroValue::String(v), DataType::Dictionary(k, v_type)) if **k == DataType::UInt32 && **v_type == DataType::Utf8 => {
            if let TypedBuilder::DictionaryUInt32(b) = builder { b.append_value(v); }
        }
        (AvroValue::Union(_, inner), _) => {
            append_avro_to_builder(inner, dt, builder);
        }
        (AvroValue::Null, _) => {
            builder.append_null();
        }
        (AvroValue::Enum(_, symbol), DataType::Utf8) => {
            if let TypedBuilder::Utf8(b) = builder { b.append_value(symbol); }
        }
        (AvroValue::Enum(_, symbol), DataType::Dictionary(k, v_type)) if **k == DataType::UInt16 && **v_type == DataType::Utf8 => {
            if let TypedBuilder::DictionaryUInt16(b) = builder { b.append_value(symbol); }
        }
        (AvroValue::Enum(_, symbol), DataType::Dictionary(k, v_type)) if **k == DataType::UInt32 && **v_type == DataType::Utf8 => {
            if let TypedBuilder::DictionaryUInt32(b) = builder { b.append_value(symbol); }
        }
        (AvroValue::Array(items), DataType::List(field)) => {
            match (field.data_type(), builder) {
                (DataType::Int32, TypedBuilder::ListInt32(b)) => {
                    let values = b.values();
                    for item in items {
                        match item {
                            AvroValue::Int(v)    => values.append_value(*v),
                            AvroValue::Long(v)   => values.append_value(*v as i32),
                            AvroValue::Float(v)  => values.append_value(*v as i32),
                            AvroValue::Double(v) => values.append_value(*v as i32),
                            _                    => values.append_null(),
                        }
                    }
                    b.append(true);
                }
                (DataType::Int64, TypedBuilder::ListInt64(b)) => {
                    let values = b.values();
                    for item in items {
                        match item {
                            AvroValue::Long(v)   => values.append_value(*v),
                            AvroValue::Int(v)    => values.append_value(*v as i64),
                            AvroValue::Float(v)  => values.append_value(*v as i64),
                            AvroValue::Double(v) => values.append_value(*v as i64),
                            _                    => values.append_null(),
                        }
                    }
                    b.append(true);
                }
                (DataType::Float32, TypedBuilder::ListFloat32(b)) => {
                    let values = b.values();
                    for item in items {
                        match item {
                            AvroValue::Float(v) => values.append_value(*v),
                            AvroValue::Double(v) => values.append_value(*v as f32),
                            AvroValue::Int(v) => values.append_value(*v as f32),
                            AvroValue::Long(v) => values.append_value(*v as f32),
                            _ => values.append_null(),
                        }
                    }
                    b.append(true);
                }
                (DataType::Float64, TypedBuilder::ListFloat64(b)) => {
                    let values = b.values();
                    for item in items {
                        match item {
                            AvroValue::Double(v) => values.append_value(*v),
                            AvroValue::Float(v)  => values.append_value(*v as f64),
                            AvroValue::Int(v)    => values.append_value(*v as f64),
                            AvroValue::Long(v)   => values.append_value(*v as f64),
                            _                    => values.append_null(),
                        }
                    }
                    b.append(true);
                }
                (DataType::Utf8, TypedBuilder::ListUtf8(b)) => {
                    let values = b.values();
                    for item in items {
                        if let AvroValue::String(s) = item {
                            values.append_value(s);
                        } else {
                            values.append_value(&avro_value_to_json(item).to_string());
                        }
                    }
                    b.append(true);
                }
                _ => {} // Fallback for unsupported list type
            }
        }
        (AvroValue::Map(_) | AvroValue::Array(_) | AvroValue::Record(_), DataType::Utf8) => {
            let json_val = avro_value_to_json(value);
            let json_str = json_val.to_string();
            if let TypedBuilder::Utf8(b) = builder { b.append_value(&json_str); }
        }
        (AvroValue::Int(v), DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_value(*v as i64); }
        }
        (AvroValue::Long(v), DataType::Float64) => {
            if let TypedBuilder::Float64(b) = builder { b.append_value(*v as f64); }
        }
        (AvroValue::Int(v), DataType::Float64) => {
            if let TypedBuilder::Float64(b) = builder { b.append_value(*v as f64); }
        }
        (AvroValue::Double(v), DataType::Float32) => {
            if let TypedBuilder::Float32(b) = builder { b.append_value(*v as f32); }
        }
        (AvroValue::Long(v), DataType::Float32) => {
            if let TypedBuilder::Float32(b) = builder { b.append_value(*v as f32); }
        }
        (AvroValue::Int(v), DataType::Float32) => {
            if let TypedBuilder::Float32(b) = builder { b.append_value(*v as f32); }
        }
        (AvroValue::Float(v), DataType::Float64) => {
            if let TypedBuilder::Float64(b) = builder { b.append_value(*v as f64); }
        }
        (AvroValue::Float(v), DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_value(*v as i64); }
        }
        (AvroValue::Double(v), DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_value(*v as i64); }
        }
        (AvroValue::Long(v), DataType::Int32) => {
            if let TypedBuilder::Int32(b) = builder { b.append_value(*v as i32); }
        }
        (AvroValue::Fixed(_, bytes), DataType::Int64 | DataType::UInt64) => {
            let val = match bytes.len() {
                1 => bytes[0] as i64,
                2 => i16::from_le_bytes([bytes[0], bytes[1]]) as i64,
                4 => i32::from_le_bytes(bytes[..4].try_into().unwrap_or([0;4])) as i64,
                8 => i64::from_le_bytes(bytes[..8].try_into().unwrap_or([0;8])),
                _ => 0i64,
            };
            if let TypedBuilder::Int64(b) = builder { b.append_value(val); }
        }
        (AvroValue::Fixed(_, bytes), DataType::Float64) => {
            let val = match bytes.len() {
                1 => bytes[0] as f64,
                2 => i16::from_le_bytes([bytes[0], bytes[1]]) as f64,
                4 => i32::from_le_bytes(bytes[..4].try_into().unwrap_or([0;4])) as f64,
                8 => i64::from_le_bytes(bytes[..8].try_into().unwrap_or([0;8])) as f64,
                _ => 0.0,
            };
            if let TypedBuilder::Float64(b) = builder { b.append_value(val); }
        }
        (AvroValue::Fixed(_, bytes), DataType::Int32 | DataType::UInt32) => {
            let val = match bytes.len() {
                1 => bytes[0] as i32,
                2 => i16::from_le_bytes([bytes[0], bytes[1]]) as i32,
                4 => i32::from_le_bytes(bytes[..4].try_into().unwrap_or([0;4])),
                8 => i64::from_le_bytes(bytes[..8].try_into().unwrap_or([0;8])) as i32,
                _ => 0i32,
            };
            if let TypedBuilder::Int32(b) = builder { b.append_value(val); }
        }
        _ => {
            builder.append_null();
        }
    }
}

/// Convert an Avro value to a serde_json::Value for proper JSON serialization.
fn avro_value_to_json(value: &AvroValue) -> serde_json::Value {
    match value {
        AvroValue::Null => serde_json::Value::Null,
        AvroValue::Boolean(b) => serde_json::Value::Bool(*b),
        AvroValue::Int(i) => serde_json::json!(*i),
        AvroValue::Long(l) => serde_json::json!(*l),
        AvroValue::Float(f) => serde_json::json!(*f),
        AvroValue::Double(d) => serde_json::json!(*d),
        AvroValue::String(s) => serde_json::Value::String(s.clone()),
        AvroValue::Bytes(b) => {
            serde_json::Value::String(b.iter().map(|byte| format!("{:02x}", byte)).collect())
        }
        AvroValue::Enum(_, symbol) => serde_json::Value::String(symbol.clone()),
        AvroValue::Union(_, inner) => avro_value_to_json(inner),
        AvroValue::Array(items) => {
            serde_json::Value::Array(items.iter().map(avro_value_to_json).collect())
        }
        AvroValue::Map(map) => {
            let obj: serde_json::Map<String, serde_json::Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), avro_value_to_json(v)))
                .collect();
            serde_json::Value::Object(obj)
        }
        AvroValue::Record(fields) => {
            let obj: serde_json::Map<String, serde_json::Value> = fields
                .iter()
                .map(|(k, v)| (k.clone(), avro_value_to_json(v)))
                .collect();
            serde_json::Value::Object(obj)
        }
        AvroValue::Fixed(_, bytes) => {
            // Schemas in this codebase use Avro Fixed to encode width-fixed C
            // integers (uint8_t, uint16_t, uint32_t, uint64_t, etc.). When such
            // a field appears inside a nested record being serialized to JSON,
            // emit the numeric value so downstream json_unnest can recover it
            // via simd_json's as_i64. This mirrors the top-level Fixed→Int
            // handler above. Sizes outside {1,2,4,8} fall back to hex.
            match bytes.len() {
                1 => serde_json::json!(bytes[0] as u64),
                2 => serde_json::json!(u16::from_le_bytes([bytes[0], bytes[1]]) as u64),
                4 => serde_json::json!(
                    u32::from_le_bytes(bytes[..4].try_into().unwrap_or([0; 4])) as u64
                ),
                8 => serde_json::json!(
                    u64::from_le_bytes(bytes[..8].try_into().unwrap_or([0; 8]))
                ),
                _ => serde_json::Value::String(
                    bytes.iter().map(|byte| format!("{:02x}", byte)).collect(),
                ),
            }
        }
        _ => serde_json::Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::{to_avro_datum, types::Value as AvroValue, Schema as AvroSchema};
    use arrow::array::StringArray;

    // Wrap bare Avro bytes in the 5-byte Confluent wire-format prefix so
    // strip_confluent_prefix in decode_batch skips it correctly.
    fn confluent_wrap(avro_bytes: Vec<u8>) -> Vec<u8> {
        let mut payload = vec![0x00, 0x00, 0x00, 0x00, 0x01];
        payload.extend(avro_bytes);
        payload
    }

    fn nullable_string_schema() -> AvroSchema {
        AvroSchema::parse_str(r#"{
            "type": "record",
            "name": "TestRecord",
            "fields": [
                {"name": "device_name", "type": ["null", "string"], "default": null},
                {"name": "quota_state", "type": ["null", "string"], "default": null}
            ]
        }"#).unwrap()
    }

    fn encode(schema: &AvroSchema, record: AvroValue) -> Vec<u8> {
        confluent_wrap(to_avro_datum(schema, record).unwrap())
    }

    // ── Fallback accounting ──────────────────────────────────────────────────
    //
    // The fallback path decodes by field POSITION against a schema the message never
    // claimed. When the two schemas happen to share a shape, that succeeds and writes
    // wrong values with no error — so the only defence is knowing how often it happens.
    // These tests pin the counts that feed `flexstream_avro_fallback_decodes_total`.

    fn two_string_record(name: &str, first: &str, second: &str) -> AvroSchema {
        AvroSchema::parse_str(&format!(r#"{{
            "type": "record",
            "name": "{name}",
            "fields": [
                {{"name": "{first}",  "type": ["null", "string"], "default": null}},
                {{"name": "{second}", "type": ["null", "string"], "default": null}}
            ]
        }}"#)).unwrap()
    }

    fn two_strings(a: &str, b: &str) -> AvroValue {
        AvroValue::Record(vec![
            ("device_name".to_string(), AvroValue::Union(1, Box::new(AvroValue::String(a.into())))),
            ("quota_state".to_string(), AvroValue::Union(1, Box::new(AvroValue::String(b.into())))),
        ])
    }

    #[test]
    fn test_decode_stats_counts_message_decoded_by_its_own_id() {
        // schema_id 1 is in the cache, so the message is decoded by the schema it
        // actually claims — the fallback was not used and must not be counted.
        let schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&schema).unwrap();
        let payload = encode(&schema, two_strings("a", "b"));

        let mut cache: HashMap<i32, Arc<AvroSchema>> = HashMap::new();
        cache.insert(1, Arc::new(schema.clone()));

        let (_, stats) = decode_batch_with_stats(&[payload.as_slice()], &cache, &schema, &arrow_schema).unwrap();
        assert_eq!(stats, DecodeStats { total: 1, fallback: 0, unframed: 0 });
    }

    #[test]
    fn test_decode_stats_counts_uncached_id_as_fallback_but_not_unframed() {
        // The message carries schema_id 1 but the registry lookup never populated the
        // cache, so it is decoded by the startup schema. That is a fallback — but the
        // producer IS framing its messages, so it is recoverable (fix the lookup),
        // unlike an unframed producer. The two are counted separately for that reason.
        let schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&schema).unwrap();
        let payload = encode(&schema, two_strings("a", "b"));

        let (_, stats) = decode_batch_with_stats(
            &[payload.as_slice()], &HashMap::new(), &schema, &arrow_schema,
        ).unwrap();
        assert_eq!(stats, DecodeStats { total: 1, fallback: 1, unframed: 0 });
    }

    #[test]
    fn test_decode_stats_counts_unframed_message() {
        // No Confluent prefix at all: no id will ever appear for this producer.
        let schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&schema).unwrap();
        let bare = to_avro_datum(&schema, two_strings("a", "b")).unwrap();

        let (_, stats) = decode_batch_with_stats(
            &[bare.as_slice()], &HashMap::new(), &schema, &arrow_schema,
        ).unwrap();
        assert_eq!(stats, DecodeStats { total: 1, fallback: 1, unframed: 1 });
    }

    #[test]
    fn test_decode_stats_mixed_batch() {
        let schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&schema).unwrap();
        let framed = encode(&schema, two_strings("a", "b"));
        let bare = to_avro_datum(&schema, two_strings("c", "d")).unwrap();

        let mut cache: HashMap<i32, Arc<AvroSchema>> = HashMap::new();
        cache.insert(1, Arc::new(schema.clone()));

        let payloads = [framed.as_slice(), bare.as_slice(), framed.as_slice()];
        let (batch, stats) = decode_batch_with_stats(&payloads, &cache, &schema, &arrow_schema).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(stats, DecodeStats { total: 3, fallback: 1, unframed: 1 });
    }

    #[test]
    fn test_fallback_decode_of_transposed_schema_succeeds_silently() {
        // The failure this accounting exists for: the startup schema declares the same
        // two same-typed fields in the opposite order. Decoding does not fail, does not
        // warn, and produces transposed values. Only the fallback COUNT reveals it.
        let producer_schema = two_string_record("TestRecord", "device_name", "quota_state");
        let startup_schema = two_string_record("TestRecord", "quota_state", "device_name");
        let arrow_schema = avro_to_arrow_schema(&startup_schema).unwrap();

        let bare = to_avro_datum(&producer_schema, two_strings("mydevice", "ACTIVE")).unwrap();
        let (batch, stats) = decode_batch_with_stats(
            &[bare.as_slice()], &HashMap::new(), &startup_schema, &arrow_schema,
        ).unwrap();

        assert_eq!(stats.fallback, 1, "must be counted — nothing else reports this");
        let quota = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(
            quota.value(0), "mydevice",
            "decode succeeds and silently transposes the values: this is the failure mode, \
             asserted so it stays visible if anyone changes the fallback path"
        );
    }

    // ── NULL preservation ────────────────────────────────────────────────────

    #[test]
    fn test_avro_null_produces_arrow_null() {
        let avro_schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

        let record = AvroValue::Record(vec![
            ("device_name".to_string(), AvroValue::Union(0, Box::new(AvroValue::Null))),
            ("quota_state".to_string(), AvroValue::Union(0, Box::new(AvroValue::Null))),
        ]);
        let payload = encode(&avro_schema, record);
        let batch = decode_batch(&[payload.as_slice()], &HashMap::new(), &avro_schema, &arrow_schema).unwrap();

        let device_name = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let quota_state = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(device_name.is_null(0), "Avro null → Arrow null (device_name)");
        assert!(quota_state.is_null(0), "Avro null → Arrow null (quota_state)");
    }

    // ── UNION path: native non-null int survives decode → merge → project ─────

    #[test]
    fn test_union_projection_preserves_mach3_sdfid() {
        use arrow::array::Int32Array;

        // Primary (smac-like) schema: also has sdfid (int) so the unified schema's
        // sdfid type/position is taken from here (first source in the merge).
        let smac_avro = AvroSchema::parse_str(r#"{
            "type": "record", "name": "smac", "fields": [
                {"name": "macaddr", "type": "string"},
                {"name": "sdfid", "type": "int"},
                {"name": "cid_type", "type": ["null","string"], "default": null},
                {"name": "byte_count", "type": "long"}
            ]
        }"#).unwrap();

        // mach3 loopback schema (subset of the real l2_smac_distributed_mach3):
        // sdfid is a REQUIRED int at position 2; cid_type is nullable string.
        let mach3_avro = AvroSchema::parse_str(r#"{
            "type": "record", "name": "l2_smac_distributed_mach3", "fields": [
                {"name": "mac_addr", "type": "string"},
                {"name": "bsid", "type": "string"},
                {"name": "sdfid", "type": "int"},
                {"name": "cid_type", "type": ["null","string"], "default": null},
                {"name": "bytes", "type": "double"},
                {"name": "region", "type": ["null","string"], "default": null}
            ]
        }"#).unwrap();

        let smac_arrow = avro_to_arrow_schema(&smac_avro).unwrap();
        let mach3_arrow = avro_to_arrow_schema(&mach3_avro).unwrap();
        let unified = Arc::new(merge_arrow_schemas(&[&smac_arrow, &mach3_arrow]));

        // Encode a real-ish mach3 record with sdfid=3345, cid_type="fl_xport".
        let record = AvroValue::Record(vec![
            ("mac_addr".to_string(), AvroValue::String("00a0bc97874a".to_string())),
            ("bsid".to_string(),     AvroValue::String("120018000002".to_string())),
            ("sdfid".to_string(),    AvroValue::Int(3345)),
            ("cid_type".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("fl_xport".to_string())))),
            ("bytes".to_string(),    AvroValue::Double(105252.0)),
            ("region".to_string(),   AvroValue::Union(1, Box::new(AvroValue::String("eu".to_string())))),
        ]);
        let payload = encode(&mach3_avro, record);

        // Decode with the mach3 schema (as the union consumer does for src_idx=2)...
        let decoded = decode_batch(&[payload.as_slice()], &HashMap::new(), &mach3_avro, &mach3_arrow).unwrap();
        let d_idx = decoded.schema().index_of("sdfid").unwrap();
        let d_sdfid = decoded.column(d_idx).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(d_sdfid.value(0), 3345, "decode_batch must read mach3 sdfid=3345");

        // ...then project onto the unified schema (the union path in kafka_source).
        let projected = project_batch_to_unified(&decoded, Arc::clone(&unified)).unwrap();
        let p_idx = projected.schema().index_of("sdfid").unwrap();
        let p_sdfid = projected.column(p_idx).as_any().downcast_ref::<Int32Array>().unwrap();
        assert!(!p_sdfid.is_null(0), "unified sdfid must not be null after projection");
        assert_eq!(p_sdfid.value(0), 3345, "unified projection must preserve mach3 sdfid=3345 (not 0)");
    }

    // ── Empty-string preservation ────────────────────────────────────────────

    #[test]
    fn test_avro_empty_string_produces_arrow_empty_string() {
        let avro_schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

        let record = AvroValue::Record(vec![
            ("device_name".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("".to_string())))),
            ("quota_state".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("".to_string())))),
        ]);
        let payload = encode(&avro_schema, record);
        let batch = decode_batch(&[payload.as_slice()], &HashMap::new(), &avro_schema, &arrow_schema).unwrap();

        let device_name = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let quota_state = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(!device_name.is_null(0), "Avro \"\" must NOT become Arrow null (device_name)");
        assert_eq!(device_name.value(0), "", "Avro \"\" → Arrow \"\" (device_name)");
        assert!(!quota_state.is_null(0), "Avro \"\" must NOT become Arrow null (quota_state)");
        assert_eq!(quota_state.value(0), "", "Avro \"\" → Arrow \"\" (quota_state)");
    }

    // ── NULL and empty-string are distinct across rows ────────────────────────

    #[test]
    fn test_null_and_empty_string_are_distinct() {
        let avro_schema = nullable_string_schema();
        let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

        let null_row = AvroValue::Record(vec![
            ("device_name".to_string(), AvroValue::Union(0, Box::new(AvroValue::Null))),
            ("quota_state".to_string(), AvroValue::Union(0, Box::new(AvroValue::Null))),
        ]);
        let empty_row = AvroValue::Record(vec![
            ("device_name".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("".to_string())))),
            ("quota_state".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("".to_string())))),
        ]);
        let value_row = AvroValue::Record(vec![
            ("device_name".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("iPhone".to_string())))),
            ("quota_state".to_string(), AvroValue::Union(1, Box::new(AvroValue::String("Under_Under".to_string())))),
        ]);

        let p0 = encode(&avro_schema, null_row);
        let p1 = encode(&avro_schema, empty_row);
        let p2 = encode(&avro_schema, value_row);
        let batch = decode_batch(
            &[p0.as_slice(), p1.as_slice(), p2.as_slice()],
            &HashMap::new(), &avro_schema, &arrow_schema,
        ).unwrap();

        let col = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(col.is_null(0),         "row 0 (Avro null)  → Arrow null");
        assert!(!col.is_null(1),        "row 1 (Avro \"\")  → Arrow non-null");
        assert_eq!(col.value(1), "",    "row 1 (Avro \"\")  → Arrow \"\"");
        assert!(!col.is_null(2),        "row 2 (Avro value) → Arrow non-null");
        assert_eq!(col.value(2), "iPhone", "row 2 value preserved");
    }

    // ── Numeric array decoding: array<int> → List<Int32>, array<double> → List<Float64> ──
    // Regression: 2.0.1 decoder only produced real Arrow Lists for array<float>/array<string>;
    // array<int>/array<long>/array<double> fell through to a Utf8/JSON fallback, so the stream
    // join never saw a List and array_enrich failed with "is Utf8, expected List<Int32>".

    fn nullable_numeric_array_schema() -> AvroSchema {
        AvroSchema::parse_str(r#"{
            "type": "record",
            "name": "TestRecord",
            "fields": [
                {"name": "reb_ids",  "type": ["null", {"type": "array", "items": "int"}],    "default": null},
                {"name": "speeds",   "type": ["null", {"type": "array", "items": "double"}], "default": null}
            ]
        }"#).unwrap()
    }

    #[test]
    fn test_avro_numeric_arrays_produce_arrow_lists() {
        use arrow::array::{ListArray, Int32Array, Float64Array};

        let avro_schema = nullable_numeric_array_schema();
        let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

        // Schema must map array<int> → List<Int32>, array<double> → List<Float64> (not Utf8).
        assert_eq!(
            arrow_schema.field(0).data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
            "array<int> must map to List<Int32>",
        );
        assert_eq!(
            arrow_schema.field(1).data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            "array<double> must map to List<Float64>",
        );

        let record = AvroValue::Record(vec![
            ("reb_ids".to_string(), AvroValue::Union(1, Box::new(AvroValue::Array(vec![
                AvroValue::Int(10), AvroValue::Int(20), AvroValue::Int(30),
            ])))),
            ("speeds".to_string(), AvroValue::Union(1, Box::new(AvroValue::Array(vec![
                AvroValue::Double(1.5), AvroValue::Double(2.5),
            ])))),
        ]);
        let payload = encode(&avro_schema, record);
        let batch = decode_batch(&[payload.as_slice()], &HashMap::new(), &avro_schema, &arrow_schema).unwrap();

        let ids = batch.column(0).as_any().downcast_ref::<ListArray>()
            .expect("reb_ids must decode to a ListArray, not a Utf8/JSON fallback");
        assert!(!ids.is_null(0));
        let ids0 = ids.value(0);
        let ids0 = ids0.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids0.values(), &[10, 20, 30], "array<int> values preserved as List<Int32>");

        let speeds = batch.column(1).as_any().downcast_ref::<ListArray>()
            .expect("speeds must decode to a ListArray, not a Utf8/JSON fallback");
        assert!(!speeds.is_null(0));
        let speeds0 = speeds.value(0);
        let speeds0 = speeds0.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(speeds0.values(), &[1.5, 2.5], "array<double> values preserved as List<Float64>");
    }
}
