use std::collections::HashMap;
use std::sync::Arc;
use anyhow::Result;
use async_trait::async_trait;
use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use tracing::{debug, trace, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Value mapping stage — inline key-value lookups with O(1) HashMap access.
///
/// Pre-resolves column indices and downcasts ONCE per batch. Builds output arrays
/// in batch mode with no per-row allocations.
pub struct ValueMapStage {
    pub target_table: Option<String>,
    pub mappings: Vec<ValueMapping>,
}

pub struct ValueMapping {
    pub source: String,
    pub output: String,
    pub output_type: DataType,
    pub default: Option<MapValue>,
    pub map: HashMap<String, MapValue>,  // Pre-built HashMap for O(1) lookup
}

#[derive(Clone)]
pub enum MapValue {
    Int64(i64),
    Float64(f64),
    String(String),
}

#[async_trait]
impl Stage for ValueMapStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        debug!(
            "ValueMap called table_name={:?} target_table={:?} rows={} mappings={}",
            input.table_name,
            self.target_table,
            input.batch.num_rows(),
            self.mappings.len()
        );

        // Target table filter
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target) {
                trace!(
                    "ValueMap skipped - table mismatch table_name={:?} target={:?}",
                    input.table_name, target
                );
                return Ok(vec![input]);
            }
        }

        debug!(
            "ValueMap processing table={:?} mappings={:?}",
            input.table_name,
            self.mappings.iter().map(|m| (&m.source, &m.output)).collect::<Vec<_>>()
        );

        let batch = apply_value_map(&input.batch, &self.mappings)?;

        debug!(
            "ValueMap completed table={:?} output_rows={}",
            input.table_name,
            batch.num_rows()
        );

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "value_map" }
}

fn apply_value_map(batch: &RecordBatch, mappings: &[ValueMapping]) -> Result<RecordBatch> {
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    let mut arrays: Vec<Arc<dyn Array>> = batch.columns().to_vec();

    for mapping in mappings {
        debug!(
            "ValueMap mapping source={:?} output={:?} type={:?} map_size={}",
            mapping.source, mapping.output, mapping.output_type, mapping.map.len()
        );

        // ✅ O(1) column lookup - pre-resolve index ONCE per batch
        let idx = match batch.schema().index_of(&mapping.source) {
            Ok(i) => {
                trace!(
                    "ValueMap found source field={:?} at index={} total_fields={} schema={:?}",
                    mapping.source,
                    i,
                    batch.schema().fields().len(),
                    batch.schema().fields().iter().map(|f| (f.name(), f.data_type())).collect::<Vec<_>>()
                );
                i
            },
            Err(e) => {
                warn!(
                    "ValueMap source field not found field={:?} available={:?} error={:?}",
                    mapping.source,
                    batch.schema().fields().iter().map(|f| f.name()).collect::<Vec<_>>(),
                    e
                );
                continue;
            }
        };
        let source_col = batch.column(idx);

        // ✅ Pre-resolve downcast ONCE per batch
        let source_arr = match source_col.as_any().downcast_ref::<StringArray>() {
            Some(arr) => arr,
            None => {
                warn!(
                    "ValueMap source column is not String type field={:?} actual_type={:?}",
                    mapping.source,
                    source_col.data_type()
                );
                return Err(anyhow::anyhow!("Source column '{}' must be String", mapping.source));
            }
        };

        let num_rows = source_arr.len();
        debug!(
            "ValueMap processing field={:?} rows={} output_type={:?}",
            mapping.source, num_rows, mapping.output_type
        );

        // ✅ Build output array in BATCH mode (no per-row allocation)
        let output_arr: Arc<dyn Array> = match &mapping.output_type {
            DataType::Int64 => {
                let mut builder = Int64Builder::with_capacity(num_rows);
                let mut mapped_count = 0;
                let mut null_count = 0;
                let mut not_found_count = 0;
                let mut sample_key: Option<String> = None;
                let mut sample_value: Option<i64> = None;

                for i in 0..num_rows {
                    if source_arr.is_null(i) {
                        builder.append_null();
                        null_count += 1;
                    } else {
                        let key = source_arr.value(i);
                        if sample_key.is_none() {
                            sample_key = Some(key.to_string());
                        }
                        // ✅ O(1) HashMap lookup
                        if let Some(MapValue::Int64(val)) = mapping.map.get(key) {
                            builder.append_value(*val);
                            mapped_count += 1;
                            if sample_value.is_none() {
                                sample_value = Some(*val);
                            }
                        } else if let Some(MapValue::Int64(default)) = &mapping.default {
                            builder.append_value(*default);
                            mapped_count += 1;
                        } else {
                            builder.append_null();
                            not_found_count += 1;
                        }
                    }
                }

                debug!(
                    "ValueMap Int64 mapping complete field={:?} → output={:?} mapped={} null={} not_found={} sample_key={:?} sample_value={:?}",
                    mapping.source, mapping.output, mapped_count, null_count, not_found_count, sample_key, sample_value
                );

                Arc::new(builder.finish())
            }
            DataType::Float64 => {
                let mut builder = Float64Builder::with_capacity(num_rows);
                for i in 0..num_rows {
                    if source_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let key = source_arr.value(i);
                        if let Some(MapValue::Float64(val)) = mapping.map.get(key) {
                            builder.append_value(*val);
                        } else if let Some(MapValue::Float64(default)) = &mapping.default {
                            builder.append_value(*default);
                        } else {
                            builder.append_null();
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::Utf8 => {
                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
                for i in 0..num_rows {
                    if source_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let key = source_arr.value(i);
                        if let Some(MapValue::String(val)) = mapping.map.get(key) {
                            builder.append_value(val);
                        } else if let Some(MapValue::String(default)) = &mapping.default {
                            builder.append_value(default);
                        } else {
                            builder.append_null();
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            _ => return Err(anyhow::anyhow!("Unsupported output type: {:?}", mapping.output_type)),
        };

        // Replace existing column when the output name collides (matches derive's
        // behavior). Otherwise downstream `schema.index_of(name)` returns the
        // pre-existing (often null) column and the mapped values are silently
        // shadowed.
        let new_field = Arc::new(Field::new(&mapping.output, mapping.output_type.clone(), true));
        if let Ok(existing_idx) = batch.schema().index_of(&mapping.output) {
            fields[existing_idx] = new_field;
            arrays[existing_idx] = output_arr;
        } else if let Some(existing_idx) = fields.iter().position(|f| f.name() == mapping.output.as_str()) {
            fields[existing_idx] = new_field;
            arrays[existing_idx] = output_arr;
        } else {
            fields.push(new_field);
            arrays.push(output_arr);
        }
    }

    // ✅ Single RecordBatch construction
    let schema = arrow::datatypes::Schema::new(fields);
    Ok(RecordBatch::try_new(Arc::new(schema), arrays)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Schema;

    #[test]
    fn test_value_map_int64() {
        // Create test input batch
        let schema = Arc::new(Schema::new(vec![
            Field::new("chip_rate", DataType::Utf8, true),
        ]));
        let chip_rate = StringArray::from(vec![
            Some("rlc_5_mcps"),
            Some("rlc_10_mcps"),
            Some("unknown"),
            None,
        ]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(chip_rate)]).unwrap();

        // Create mapping
        let mut map = HashMap::new();
        map.insert("rlc_5_mcps".to_string(), MapValue::Int64(5000000));
        map.insert("rlc_10_mcps".to_string(), MapValue::Int64(10000000));

        let mapping = ValueMapping {
            source: "chip_rate".to_string(),
            output: "hcsr_sps".to_string(),
            output_type: DataType::Int64,
            default: Some(MapValue::Int64(0)),
            map,
        };

        // Apply mapping
        let result = apply_value_map(&batch, &[mapping]).unwrap();

        // Verify output
        assert_eq!(result.num_columns(), 2);
        let output = result.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(output.value(0), 5000000);
        assert_eq!(output.value(1), 10000000);
        assert_eq!(output.value(2), 0);  // default
        assert!(output.is_null(3));
    }

    #[test]
    fn test_value_map_replaces_existing_output_column() {
        // Regression: when the source batch already contains a column with the
        // same name as the mapping output, value_map must REPLACE it, not append
        // a duplicate (which would shadow the mapped values for downstream
        // `schema.index_of(name)` lookups).
        let schema = Arc::new(Schema::new(vec![
            Field::new("chip_rate", DataType::Utf8, true),
            // Pre-existing null column with the same name as the mapping output
            Field::new("hcsr_sps", DataType::Int64, true),
        ]));
        let chip_rate = StringArray::from(vec![Some("rlc_5_mcps"), Some("rlc_10_mcps")]);
        let preexisting = Int64Array::from(vec![None, None]); // all null
        let batch = RecordBatch::try_new(schema, vec![Arc::new(chip_rate), Arc::new(preexisting)]).unwrap();

        let mut map = HashMap::new();
        map.insert("rlc_5_mcps".to_string(), MapValue::Int64(5000000));
        map.insert("rlc_10_mcps".to_string(), MapValue::Int64(10000000));

        let mapping = ValueMapping {
            source: "chip_rate".to_string(),
            output: "hcsr_sps".to_string(),
            output_type: DataType::Int64,
            default: None,
            map,
        };

        let result = apply_value_map(&batch, &[mapping]).unwrap();

        // Column count unchanged (replaced, not appended)
        assert_eq!(result.num_columns(), 2);
        // Only one column named "hcsr_sps"
        let result_schema = result.schema();
        let hcsr_cols: Vec<_> = result_schema.fields().iter().filter(|f| f.name() == "hcsr_sps").collect();
        assert_eq!(hcsr_cols.len(), 1, "expected exactly one hcsr_sps column, got {}", hcsr_cols.len());
        // Values are the mapped ones, not the pre-existing nulls
        let idx = result.schema().index_of("hcsr_sps").unwrap();
        let output = result.column(idx).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(output.value(0), 5000000);
        assert_eq!(output.value(1), 10000000);
    }

    #[test]
    fn test_value_map_float64() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Utf8, true),
        ]));
        let category = StringArray::from(vec![Some("a"), Some("b")]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(category)]).unwrap();

        let mut map = HashMap::new();
        map.insert("a".to_string(), MapValue::Float64(1.5));
        map.insert("b".to_string(), MapValue::Float64(2.5));

        let mapping = ValueMapping {
            source: "category".to_string(),
            output: "value".to_string(),
            output_type: DataType::Float64,
            default: None,
            map,
        };

        let result = apply_value_map(&batch, &[mapping]).unwrap();
        let output = result.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(output.value(0), 1.5);
        assert_eq!(output.value(1), 2.5);
    }
}
