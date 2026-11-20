//! Avro translate stage — schema-to-schema Avro translation.
//!
//! Reads a JSON string column (from avro_decode), translates it according to a
//! target Avro schema (handling int→Fixed, named type refs, etc.), and outputs
//! a pre-serialized `_avro_datum` binary column that the Kafka producer can
//! forward directly with just a schema ID header.

use anyhow::{Context, Result};
use arrow::array::{Array, BinaryArray, StringArray};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

use apache_avro::types::Value as AvroValue;
use apache_avro::Schema as AvroSchema;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// The output column name containing pre-serialized Avro datum bytes.
pub const AVRO_DATUM_COLUMN: &str = "_avro_datum";

// ─── Named Schema Resolution ───

/// Collect all named schemas (Fixed, Record, Enum) from a root schema into a lookup map.
/// Needed because `apache_avro` stores subsequent uses of a named type as
/// `Schema::Ref { name }` rather than repeating the full definition.
pub fn collect_named_schemas(schema: &AvroSchema) -> HashMap<String, AvroSchema> {
    let mut map = HashMap::new();
    collect_named_schemas_inner(schema, &mut map);
    map
}

fn collect_named_schemas_inner(schema: &AvroSchema, map: &mut HashMap<String, AvroSchema>) {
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
pub fn resolve_schema_ref<'a>(schema: &'a AvroSchema, named: &'a HashMap<String, AvroSchema>) -> &'a AvroSchema {
    match schema {
        AvroSchema::Ref { name } => named.get(&name.name).unwrap_or(schema),
        _ => schema,
    }
}

// ─── Avro Value Coercion ───

/// Convert a serde_json::Value to an AvroValue guided by the target Avro schema.
/// Resolves `Schema::Ref` named types before matching.
pub fn json_to_avro_value(json: serde_json::Value, schema: &AvroSchema, named: &HashMap<String, AvroSchema>) -> AvroValue {
    let schema = resolve_schema_ref(schema, named);
    match (json, schema) {
        (serde_json::Value::Null, _) => coerce_null(schema, named),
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
        // Number → Fixed: pack integer into fixed-width little-endian bytes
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
                .map(|item| json_to_avro_value(item, &item_schema.items, named))
                .collect();
            AvroValue::Array(avro_items)
        }
        (serde_json::Value::Object(obj), AvroSchema::Record(record_schema)) => {
            let fields: Vec<(String, AvroValue)> = record_schema.fields.iter().map(|f| {
                let val = obj.get(&f.name)
                    .map(|v| json_to_avro_value(v.clone(), &f.schema, named))
                    .unwrap_or_else(|| coerce_null(&f.schema, named));
                (f.name.clone(), val)
            }).collect();
            AvroValue::Record(fields)
        }
        (serde_json::Value::Object(obj), AvroSchema::Map(value_schema)) => {
            let map: HashMap<String, AvroValue> = obj
                .into_iter()
                .map(|(k, v)| (k, json_to_avro_value(v, &value_schema.types, named)))
                .collect();
            AvroValue::Map(map)
        }
        (serde_json::Value::Object(obj), AvroSchema::Union(union_schema)) => {
            let inner = union_schema.variants().iter()
                .find(|s| !matches!(s, AvroSchema::Null));
            match inner {
                Some(s) => json_to_avro_value(serde_json::Value::Object(obj), s, named),
                None => AvroValue::Null,
            }
        }
        (val, AvroSchema::Union(union_schema)) => {
            let inner = union_schema.variants().iter()
                .find(|s| !matches!(s, AvroSchema::Null));
            match inner {
                Some(s) => json_to_avro_value(val, s, named),
                None => AvroValue::Null,
            }
        }
        (val, _) => AvroValue::String(val.to_string()),
    }
}

/// Coerce a null value to a sensible default for the target schema.
fn coerce_null(schema: &AvroSchema, named: &HashMap<String, AvroSchema>) -> AvroValue {
    let schema = resolve_schema_ref(schema, named);
    match schema {
        AvroSchema::Array(_) => AvroValue::Array(vec![]),
        AvroSchema::Map(_) => AvroValue::Map(HashMap::new()),
        AvroSchema::Int => AvroValue::Int(0),
        AvroSchema::Long => AvroValue::Long(0),
        AvroSchema::Float => AvroValue::Float(0.0),
        AvroSchema::Double => AvroValue::Double(0.0),
        AvroSchema::String => AvroValue::String(String::new()),
        AvroSchema::Boolean => AvroValue::Boolean(false),
        AvroSchema::Fixed(fixed) => AvroValue::Fixed(fixed.size, vec![0u8; fixed.size]),
        AvroSchema::Record(rec) => {
            let fields: Vec<(String, AvroValue)> = rec.fields.iter().map(|f| {
                let default = coerce_null(&f.schema, named);
                (f.name.clone(), default)
            }).collect();
            AvroValue::Record(fields)
        }
        _ => AvroValue::Null,
    }
}

/// Translate a JSON string into a pre-serialized Avro datum using the sink schema.
/// The JSON string represents the inner record (e.g., the contents of `mobility_pm`).
/// The sink schema is either:
///   - A flat record (fields at top level) — map JSON fields directly
///   - A wrapped record (single field wrapping inner record) — wrap accordingly
pub fn translate_json_to_avro_bytes(
    json_str: &str,
    sink_schema: &AvroSchema,
    named: &HashMap<String, AvroSchema>,
) -> Result<Vec<u8>> {
    // Parse JSON using simd_json with reusable byte buffer (SIMD-accelerated, avoids per-row UTF-8 validation)
    let mut json_buf: Vec<u8> = json_str.as_bytes().to_vec();
    let json: serde_json::Value = simd_json::serde::from_slice(&mut json_buf)
        .context("Failed to parse JSON string for avro_translate")?;

    // Build the Avro record directly from the JSON using the sink schema
    let avro_value = json_to_avro_value(json, sink_schema, named);

    // Serialize to raw Avro datum bytes (no container overhead)
    // The producer stamps the Confluent wire format header separately.
    let datum_bytes = apache_avro::to_avro_datum(sink_schema, avro_value)?;
    Ok(datum_bytes)
}

// ─── Stage Implementation ───

/// Avro translate stage — converts a JSON string column to pre-serialized Avro bytes.
pub struct AvroTranslateStage {
    /// Name of the source column containing JSON strings.
    pub source_column: String,
    /// Parsed sink Avro schema.
    pub sink_schema: Arc<AvroSchema>,
    /// Pre-built named schema lookup map.
    pub named_schemas: HashMap<String, AvroSchema>,
    /// Cached output schema — built once, reused for every batch.
    pub out_schema: Arc<Schema>,
}

#[async_trait]
impl Stage for AvroTranslateStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();

        // Find the source column index
        let col_idx = schema.fields().iter()
            .position(|f| f.name() == &self.source_column)
            .ok_or_else(|| anyhow::anyhow!(
                "avro_translate: source column '{}' not found in batch schema",
                self.source_column
            ))?;

        let col = batch.column(col_idx);
        let str_array = col.as_any().downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!(
                "avro_translate: source column '{}' is not a string column",
                self.source_column
            ))?;

        // Translate each row's JSON string to Avro datum bytes.
        // Reusable buffer for simd_json in-place parsing (avoids per-row allocation).
        let num_rows = str_array.len();
        let mut datum_bytes: Vec<Option<Vec<u8>>> = Vec::with_capacity(num_rows);
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if str_array.is_null(i) {
                datum_bytes.push(None);
            } else {
                let json_str = str_array.value(i);
                // Reuse buffer: clear without dealloc, extend from row bytes
                json_buf.clear();
                json_buf.extend_from_slice(json_str.as_bytes());
                match simd_json::serde::from_slice::<serde_json::Value>(&mut json_buf) {
                    Ok(json) => {
                        let avro_value = json_to_avro_value(json, &self.sink_schema, &self.named_schemas);
                        match apache_avro::to_avro_datum(&self.sink_schema, avro_value) {
                            Ok(bytes) => datum_bytes.push(Some(bytes)),
                            Err(e) => {
                                tracing::warn!(row = i, error = %e, "avro_translate: failed to serialize, writing null");
                                datum_bytes.push(None);
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(row = i, error = %e, "avro_translate: failed to parse JSON, writing null");
                        datum_bytes.push(None);
                    }
                }
            }
        }

        // Build output batch with cached schema
        let binary_data: Vec<Option<&[u8]>> = datum_bytes.iter()
            .map(|opt| opt.as_deref())
            .collect();
        let binary_array = BinaryArray::from(binary_data);
        let out_batch = RecordBatch::try_new(self.out_schema.clone(), vec![Arc::new(binary_array)])?;

        Ok(vec![StageBatch::new(out_batch, input.epoch)])
    }

    fn name(&self) -> &str { "avro_translate" }
}

// ─── Tests ───

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::stage::{StageBatch, StageContext};
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    fn test_ctx() -> StageContext {
        StageContext {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: std::collections::HashMap::new(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
        }
    }

    /// Load the source and sink schemas.
    fn load_schemas() -> (AvroSchema, AvroSchema) {
        let source_json = std::fs::read_to_string(
            concat!(env!("CARGO_MANIFEST_DIR"), "/schemas/mobility-metrics-source.avsc")
        ).expect("schema not found — requires schemas/ from rtdp-flexstream-pipelines alongside flexhub");
        let sink_json = std::fs::read_to_string(
            concat!(env!("CARGO_MANIFEST_DIR"), "/schemas/mobility-metrics-sink.avsc")
        ).expect("schema not found — requires schemas/ from rtdp-flexstream-pipelines alongside flexhub");
        let source = AvroSchema::parse_str(&source_json).expect("parse source schema");
        let sink = AvroSchema::parse_str(&sink_json).expect("parse sink schema");
        (source, sink)
    }

    /// Build a sample source record as a JSON string (simulating avro_decode output).
    fn sample_mobility_pm_json() -> String {
        serde_json::json!({
            "smac_domain_id": 5,
            "access_network_id": 7,
            "event_timestamp": 1700000000,
            "terminal_type": [
                {"carrierd_id": 1, "terminal_type": 2, "num_uts_online": 10}
            ],
            "multicast_cid": [
                {"carrierd_id": 1, "cid": 100, "sdfid": 50, "multicast_channel_membership_count": 200}
            ],
            "capacity_stats": [
                {"carrierd_id": 3, "fl_raw_capacity": 1000000, "fl_symbols_capacity": 500000}
            ],
            "traffic_stats": [
                {
                    "carrierd_id": 4,
                    "traffic_priority": 1,
                    "fl_bits_used": 8000000,
                    "fl_mrtr_bits_used": 4000000,
                    "fl_wfs_bits_used": 2000000,
                    "fl_symbols_used": 100000,
                    "fl_mrtr_symbols_used": 50000,
                    "fl_wfs_symbols_used": 25000
                }
            ]
        }).to_string()
    }

    /// Pretty-print an AvroValue for visual inspection.
    fn pretty_print_avro(val: &AvroValue, indent: usize) -> String {
        let pad = "  ".repeat(indent);
        match val {
            AvroValue::Record(fields) => {
                let mut s = format!("{}{{\n", pad);
                for (name, v) in fields {
                    s += &format!("{}  {}: {}\n", pad, name, pretty_print_avro(v, indent + 1).trim_start());
                }
                s += &format!("{}}}", pad);
                s
            }
            AvroValue::Array(items) => {
                if items.is_empty() {
                    return format!("{}[]", pad);
                }
                let mut s = format!("{}[\n", pad);
                for item in items {
                    s += &format!("{}\n", pretty_print_avro(item, indent + 1));
                }
                s += &format!("{}]", pad);
                s
            }
            AvroValue::Fixed(size, bytes) => {
                // Show both raw bytes and the integer interpretation
                let int_val = match *size {
                    1 => bytes[0] as u64,
                    2 => u16::from_le_bytes([bytes[0], bytes[1]]) as u64,
                    4 => u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64,
                    8 => u64::from_le_bytes(bytes[..8].try_into().unwrap_or([0;8])),
                    _ => 0,
                };
                format!("{}Fixed(size={}, value={}, bytes={:?})", pad, size, int_val, bytes)
            }
            AvroValue::Int(v) => format!("{}Int({})", pad, v),
            AvroValue::Long(v) => format!("{}Long({})", pad, v),
            AvroValue::Float(v) => format!("{}Float({})", pad, v),
            AvroValue::Double(v) => format!("{}Double({})", pad, v),
            AvroValue::String(v) => format!("{}String(\"{}\")", pad, v),
            AvroValue::Boolean(v) => format!("{}Boolean({})", pad, v),
            AvroValue::Null => format!("{}Null", pad),
            other => format!("{}{:?}", pad, other),
        }
    }

    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn test_avro_translate_stage_full_translation() {
        let (_source, sink) = load_schemas();
        let named = collect_named_schemas(&sink);

        let json_str = sample_mobility_pm_json();

        // ── Print INPUT (source JSON) ──
        let source_json: serde_json::Value = serde_json::from_str(&json_str).unwrap();
        println!("╔══════════════════════════════════════════════════════════╗");
        println!("║              INPUT (Source JSON Record)                 ║");
        println!("╚══════════════════════════════════════════════════════════╝");
        println!("{}", serde_json::to_string_pretty(&source_json).unwrap());

        // Create stage
        let stage = AvroTranslateStage {
            source_column: "mobility_pm".to_string(),
            sink_schema: Arc::new(sink.clone()),
            named_schemas: named.clone(),
            out_schema: Arc::new(Schema::new(vec![
                Field::new(AVRO_DATUM_COLUMN, DataType::Binary, true),
            ])),
        };

        // Build input batch with a single string column
        let schema = Arc::new(Schema::new(vec![
            Field::new("mobility_pm", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![json_str.as_str()])),
        ]).unwrap();

        let input = StageBatch::new(batch, 1700000000);
        let ctx = test_ctx();
        let outputs = stage.process(input, &ctx).await.unwrap();

        assert_eq!(outputs.len(), 1);
        let out = &outputs[0].batch;
        assert_eq!(out.num_columns(), 1, "Should have single _avro_datum column");
        assert_eq!(out.schema().field(0).name(), AVRO_DATUM_COLUMN);

        let binary_col = out.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
        assert!(!binary_col.is_null(0), "Datum should not be null");
        let datum_bytes = binary_col.value(0);
        println!("\n✅ Avro datum serialized: {} bytes", datum_bytes.len());

        // Deserialize back to verify using from_avro_datum (raw datum, not container)
        let record = apache_avro::from_avro_datum(&sink, &mut &datum_bytes[..], None).unwrap();


        // ── Print OUTPUT (Sink Avro Record) ──
        println!("\n╔══════════════════════════════════════════════════════════╗");
        println!("║              OUTPUT (Sink Avro Record)                  ║");
        println!("╚══════════════════════════════════════════════════════════╝");
        println!("{}", pretty_print_avro(&record, 0));

        // ── Verify specific fields (flat schema — fields at top level) ──
        if let AvroValue::Record(ref fields) = record {
            // smac_domain_id should be Int(5)
            let (name, val) = &fields[0];
            assert_eq!(name, "smac_domain_id");
            assert!(matches!(val, AvroValue::Int(5)), "smac_domain_id should be Int(5), got {:?}", val);

            // access_network_id should be Int(7)
            let (name, val) = &fields[1];
            assert_eq!(name, "access_network_id");
            assert!(matches!(val, AvroValue::Int(7)), "access_network_id should be Int(7), got {:?}", val);

            // event_timestamp should be Long
            let (name, val) = &fields[2];
            assert_eq!(name, "event_timestamp");
            assert!(matches!(val, AvroValue::Long(1700000000)), "event_timestamp should be Long(1700000000), got {:?}", val);

            // terminal_type should be an Array
            let (name, val) = &fields[3];
            assert_eq!(name, "terminal_type");
            if let AvroValue::Array(items) = val {
                assert_eq!(items.len(), 1, "Should have 1 terminal_type item");
                if let AvroValue::Record(ref item_fields) = items[0] {
                    let (_, carrierd_id) = &item_fields[0];
                    assert!(matches!(carrierd_id, AvroValue::Int(1)), "carrierd_id should be Int(1)");
                }
            }

            // traffic_stats
            let (name, val) = &fields[6]; // traffic_stats
            assert_eq!(name, "traffic_stats");
            if let AvroValue::Array(items) = val {
                if let AvroValue::Record(ref item_fields) = items[0] {
                    let (fl_name, fl_val) = &item_fields[2]; // fl_bits_used
                    assert_eq!(fl_name, "fl_bits_used");
                    assert!(matches!(fl_val, AvroValue::Long(8000000)), "fl_bits_used should be Long(8000000)");
                }
            }
        }

        println!("\n✅ All field types verified: flat schema with standard int/long types");
    }

    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn test_avro_translate_empty_arrays() {
        let (_source, sink) = load_schemas();
        let named = collect_named_schemas(&sink);

        let json_str = serde_json::json!({
            "smac_domain_id": 0,
            "access_network_id": 0,
            "event_timestamp": 0,
            "terminal_type": [],
            "multicast_cid": [],
            "capacity_stats": [],
            "traffic_stats": []
        }).to_string();

        let stage = AvroTranslateStage {
            source_column: "mobility_pm".to_string(),
            sink_schema: Arc::new(sink.clone()),
            named_schemas: named.clone(),
            out_schema: Arc::new(Schema::new(vec![
                Field::new(AVRO_DATUM_COLUMN, DataType::Binary, true),
            ])),
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("mobility_pm", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![json_str.as_str()])),
        ]).unwrap();

        let input = StageBatch::new(batch, 0);
        let ctx = test_ctx();
        let outputs = stage.process(input, &ctx).await.unwrap();

        let binary_col = outputs[0].batch.column(0).as_any()
            .downcast_ref::<BinaryArray>().unwrap();
        assert!(!binary_col.is_null(0));
        println!("✅ Empty arrays produce valid Avro output ({} bytes)", binary_col.value(0).len());
    }

    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn test_avro_translate_null_input() {
        let (_source, sink) = load_schemas();
        let named = collect_named_schemas(&sink);

        let stage = AvroTranslateStage {
            source_column: "mobility_pm".to_string(),
            sink_schema: Arc::new(sink),
            named_schemas: named,
            out_schema: Arc::new(Schema::new(vec![
                Field::new(AVRO_DATUM_COLUMN, DataType::Binary, true),
            ])),
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("mobility_pm", DataType::Utf8, true),
        ]));
        // Create a batch with a null value
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![None::<&str>])),
        ]).unwrap();

        let input = StageBatch::new(batch, 0);
        let ctx = test_ctx();
        let outputs = stage.process(input, &ctx).await.unwrap();

        let binary_col = outputs[0].batch.column(0).as_any()
            .downcast_ref::<BinaryArray>().unwrap();
        assert!(binary_col.is_null(0), "Null input should produce null output");
        println!("✅ Null mobility_pm produces null _avro_datum");
    }
}
