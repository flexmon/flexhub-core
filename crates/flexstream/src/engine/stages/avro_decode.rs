//! Avro decode stage — field rename + type coercion for raw Avro RecordBatches.
//!
//! The partition task decodes raw Kafka `&[u8]` payloads into an Arrow RecordBatch
//! before the chain starts. This stage then renames and type-coerces columns
//! as specified by `avro_fields` in the YAML config.
//!
//! This normalizes raw Avro field names (e.g. `timestamp`) to canonical names
//! (e.g. `record_ts`) so all downstream stages use a consistent schema.

use anyhow::Result;
use arrow::array::{Array, Float64Builder, Int32Array, Int64Array, Int64Builder, ListArray, StringArray, StringBuilder, TimestampSecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

use crate::config::pipeline::FieldMapping;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Avro decode stage with field coercion.
///
/// Passes through ALL columns from the raw Avro batch, but renames and
/// type-coerces columns listed in `field_mappings`. Columns not listed
/// pass through unchanged — this preserves `data`, `tags`, etc. for
/// downstream `map_extract` and `json_unnest` stages.
pub struct AvroDecodeStage {
    pub field_mappings: Vec<FieldMapping>,
    /// O(1) lookup: source field name → index in field_mappings.
    source_map: HashMap<String, usize>,
    /// O(1) lookup: output field name → index in field_mappings.
    output_map: HashMap<String, usize>,
}

impl AvroDecodeStage {
    pub fn new(field_mappings: Vec<FieldMapping>) -> Self {
        let source_map = field_mappings.iter().enumerate()
            .map(|(i, m)| (m.source.clone(), i))
            .collect();
        let output_map = field_mappings.iter().enumerate()
            .map(|(i, m)| (m.output.clone(), i))
            .collect();
        Self { field_mappings, source_map, output_map }
    }
}

#[async_trait]
impl Stage for AvroDecodeStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        if self.field_mappings.is_empty() {
            return Ok(vec![input]);
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
        let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);

            // O(1) lookup via pre-built source_map instead of O(M) linear scan.
            if let Some(mapping) = self.source_map.get(field.name().as_str()).map(|&i| &self.field_mappings[i]) {
                // Apply rename + type coercion
                let (new_field, new_col) = coerce_column(field.as_ref(), col, mapping)?;
                new_fields.push(Arc::new(new_field));
                new_columns.push(new_col);
            } else {
                // Pass through unchanged — Arc<Field> refcount only
                new_fields.push(field.clone());
                new_columns.push(col.clone());
            }
        }

        // Apply divisor: unconditionally divide ALL timestamp values (e.g. µs→s)
        for (col_idx, field) in new_fields.iter().enumerate() {
            if let Some(mapping) = self.output_map.get(field.name().as_str()).map(|&i| &self.field_mappings[i]) {
                if let Some(divisor) = mapping.divisor {
                    if let DataType::Timestamp(TimeUnit::Second, _) = field.data_type() {
                        let ts_arr = new_columns[col_idx].as_any().downcast_ref::<TimestampSecondArray>()
                            .ok_or_else(|| anyhow::anyhow!("Expected TimestampSecondArray for divisor on '{}'", mapping.output))?;
                        let values: Vec<i64> = (0..ts_arr.len()).map(|i| ts_arr.value(i) / divisor).collect();
                        new_columns[col_idx] = Arc::new(TimestampSecondArray::from(values)) as Arc<dyn Array>;
                    }
                }
            }
        }

        // Apply union_divisor: conditionally divide timestamp values for union source rows
        let source_idx_col = batch.schema().index_of("__source_index__").ok()
            .map(|i| batch.column(i).clone());

        for (col_idx, field) in new_fields.iter().enumerate() {
            if let Some(mapping) = self.output_map.get(field.name().as_str()).map(|&i| &self.field_mappings[i]) {
                if let Some(divisor) = mapping.union_divisor {
                    if let Some(ref src_col) = source_idx_col {
                        let src_arr = src_col.as_any().downcast_ref::<Int32Array>()
                            .or_else(|| {
                                // Try via Int64 if __source_index__ is i64
                                None
                            });
                        if let DataType::Timestamp(TimeUnit::Second, _) = field.data_type() {
                            let ts_arr = new_columns[col_idx].as_any().downcast_ref::<TimestampSecondArray>()
                                .ok_or_else(|| anyhow::anyhow!("Expected TimestampSecondArray for union_divisor on '{}'", mapping.output))?;
                            let mut values: Vec<i64> = Vec::with_capacity(ts_arr.len());
                            if let Some(src_i32) = src_arr {
                                for i in 0..ts_arr.len() {
                                    let v = ts_arr.value(i);
                                    if src_i32.value(i) > 0 {
                                        values.push(v / divisor);
                                    } else {
                                        values.push(v);
                                    }
                                }
                            } else if let Some(src_i64) = src_col.as_any().downcast_ref::<Int64Array>() {
                                for i in 0..ts_arr.len() {
                                    let v = ts_arr.value(i);
                                    if src_i64.value(i) > 0 {
                                        values.push(v / divisor);
                                    } else {
                                        values.push(v);
                                    }
                                }
                            }
                            if !values.is_empty() {
                                new_columns[col_idx] = Arc::new(TimestampSecondArray::from(values)) as Arc<dyn Array>;
                            }
                        }
                    }
                }
            }
        }

        let new_schema = Arc::new(Schema::new(new_fields));
        let new_batch = RecordBatch::try_new(new_schema, new_columns)?;
        Ok(vec![StageBatch::new(new_batch, input.epoch)])
    }

    fn name(&self) -> &str { "avro_decode" }
}

/// Rename and type-coerce a single column based on its FieldMapping.
pub fn coerce_column(
    field: &Field,
    col: &Arc<dyn Array>,
    mapping: &FieldMapping,
) -> Result<(Field, Arc<dyn Array>)> {
    // Build output field — target type moves in directly, no clone needed for common cases.
    let new_field = Field::new(&mapping.output, match mapping.field_type.as_str() {
        "timestamp_s"     => DataType::Timestamp(TimeUnit::Second, None),
        "timestamp_ms"    => DataType::Timestamp(TimeUnit::Millisecond, None),
        "enum32"          => DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
        "i32"             => DataType::Int32,
        "i64"             => DataType::Int64,
        "f32" | "float32" => DataType::Float32,
        "f64" | "float64" => DataType::Float64,
        "string"          => DataType::Utf8,
        _                 => field.data_type().clone(),
    }, field.is_nullable());

    // Type coercion
    let new_col = if new_field.data_type() == field.data_type() {
        // Same type — just rename (handled by new_field)
        col.clone()
    } else {
        match (new_field.data_type(), field.data_type()) {
            // Zero-copy: Int64 and Timestamp(Second/Millisecond) share the same i64 buffer
            // layout — arrow::compute::cast reinterprets the buffer without copying values.
            (DataType::Timestamp(TimeUnit::Second, _), DataType::Int64) => {
                arrow::compute::cast(col, &DataType::Timestamp(TimeUnit::Second, None))?
            }
            (DataType::Timestamp(TimeUnit::Millisecond, _), DataType::Int64) => {
                arrow::compute::cast(col, &DataType::Timestamp(TimeUnit::Millisecond, None))?
            }
            // Utf8 -> Enum32 (Dictionary)
            (DataType::Dictionary(k, v), DataType::Utf8) if k.as_ref() == &DataType::UInt32 && v.as_ref() == &DataType::Utf8 => {
                arrow::compute::cast(col, &DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)))?
            }
            // Utf8 → Int64 (parse string to integer, e.g. statpush value fields)
            (DataType::Int64, DataType::Utf8) => {
                let str_arr = col.as_any().downcast_ref::<StringArray>()
                    .ok_or_else(|| anyhow::anyhow!("Expected StringArray for i64 coercion on field '{}'", mapping.source))?;
                let mut builder = Int64Builder::with_capacity(str_arr.len());
                for i in 0..str_arr.len() {
                    if str_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(str_arr.value(i).parse::<i64>().unwrap_or(0));
                    }
                }
                Arc::new(builder.finish()) as Arc<dyn Array>
            }
            // Utf8 → Float64 (parse string to double)
            (DataType::Float64, DataType::Utf8) => {
                let str_arr = col.as_any().downcast_ref::<StringArray>()
                    .ok_or_else(|| anyhow::anyhow!("Expected StringArray for f64 coercion on field '{}'", mapping.source))?;
                let mut builder = Float64Builder::with_capacity(str_arr.len());
                for i in 0..str_arr.len() {
                    if str_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(str_arr.value(i).parse::<f64>().unwrap_or(0.0));
                    }
                }
                Arc::new(builder.finish()) as Arc<dyn Array>
            }
            // Int32 → Int64 (widening; e.g. an Avro `int` timestamp declared as
            // `type: i64` so the watermark/window logic — which operates on i64 —
            // can consume it). arrow's Int32→Int64 cast is a lossless widen.
            (DataType::Int64, DataType::Int32) => {
                arrow::compute::cast(col, &DataType::Int64)?
            }
            // Int32 → Utf8 (e.g. Avro int field written to BQ STRING column)
            (DataType::Utf8, DataType::Int32) => {
                arrow::compute::cast(col, &DataType::Utf8)?
            }
            // Int64 → Utf8 (e.g. Avro long field written to BQ STRING column)
            (DataType::Utf8, DataType::Int64) => {
                arrow::compute::cast(col, &DataType::Utf8)?
            }
            // Float64 → Float32 (Explicit declarative downcast for WebGPU spatial arrays)
            (DataType::Float32, DataType::Float64) if mapping.allow_downcast => {
                arrow::compute::cast(col, &DataType::Float32)?
            }
            // List<Utf8> → Utf8: serialize the string list as a JSON array.
            // Used when an Avro ARRAY<Record> field (decoded as List<Utf8> where each
            // element is a JSON-serialised record) is declared as `type: string` in the
            // YAML so that a downstream json_unnest stage can expand it.
            (DataType::Utf8, DataType::List(item_field))
                if item_field.data_type() == &DataType::Utf8 =>
            {
                let list_arr = col.as_any().downcast_ref::<ListArray>()
                    .ok_or_else(|| anyhow::anyhow!("Expected ListArray for List→Utf8 coercion of '{}'", mapping.source))?;
                let values = list_arr.values();
                let str_values = values.as_any().downcast_ref::<StringArray>()
                    .ok_or_else(|| anyhow::anyhow!("Expected StringArray inside ListArray for '{}'", mapping.source))?;
                let mut builder = StringBuilder::new();
                for i in 0..list_arr.len() {
                    if list_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let offsets = list_arr.offsets();
                        let start = offsets[i] as usize;
                        let end = offsets[i + 1] as usize;
                        let mut json = String::with_capacity(64 * (end - start));
                        json.push('[');
                        for (j, idx) in (start..end).enumerate() {
                            if j > 0 { json.push(','); }
                            if str_values.is_null(idx) {
                                json.push_str("null");
                            } else {
                                json.push_str(str_values.value(idx));
                            }
                        }
                        json.push(']');
                        builder.append_value(&json);
                    }
                }
                Arc::new(builder.finish()) as Arc<dyn Array>
            }

            // For other type combinations, we no longer silently cast
            _ => {
                anyhow::bail!(
                    "Strict type enforcement failed in Avro decoding for field '{}'. Avro parsed '{:?}' but mapping expects '{:?}'. Please update your `avro_fields` mapping to exactly correspond with the native Avro type.",
                    mapping.source,
                    field.data_type(),
                    new_field.data_type()
                )
            }
        }
    };

    Ok((new_field, new_col))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;

    fn mapping(field_type: &str) -> FieldMapping {
        FieldMapping {
            source: "timestamp".to_string(),
            output: "record_ts".to_string(),
            field_type: field_type.to_string(),
            allow_downcast: false,
            divisor: None,
            union_divisor: None,
            transform: None,
            unit: None,
        }
    }

    /// An Avro `int` (Int32) timestamp declared as `type: i64` must widen to Int64
    /// so the aggregator watermark (which only understands Int64/Timestamp) can flush
    /// windows. Previously this hit the strict-enforcement bail arm.
    #[test]
    fn coerces_int32_to_int64_for_watermark() {
        let field = Field::new("timestamp", DataType::Int32, false);
        let col: Arc<dyn Array> = Arc::new(Int32Array::from(vec![1_700_000_000, 1_700_000_060]));
        let (new_field, new_col) = coerce_column(&field, &col, &mapping("i64")).unwrap();
        assert_eq!(new_field.data_type(), &DataType::Int64);
        assert_eq!(new_field.name(), "record_ts");
        let out = new_col.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.value(0), 1_700_000_000);
        assert_eq!(out.value(1), 1_700_000_060);
    }
}
