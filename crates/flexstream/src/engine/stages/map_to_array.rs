//! Map to Array stage — extracts values from a JSON object (Avro MAP) into a List array.
//!
//! When avro_decode extracts an Avro MAP field, it produces a StringArray where each
//! cell is a JSON object string like: {"key1": "value1", "key2": "value2"}
//!
//! This stage converts those JSON objects into Arrow List<Utf8> arrays, extracting
//! either just the values, or both keys and values.

use anyhow::{Context, Result};
use arrow::array::{Array, ListArray, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use simd_json::prelude::*;
use std::sync::Arc;
use tracing::{error, info, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Map to Array extraction stage.
///
/// Parses JSON object strings and extracts values (or key-value pairs) into List arrays.
pub struct MapToArrayStage {
    /// Column name holding the JSON object string (from avro_decode MAP extraction).
    pub source_field: String,
    /// Output column name for the List<Utf8> array.
    pub output_field: String,
    /// If true, extract only values. If false, extract "key:value" pairs.
    pub value_only: bool,
    /// If true, drop the source_field column from output.
    pub drop_source: bool,
}

#[async_trait]
impl Stage for MapToArrayStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        // Find the source column
        let src_idx = match schema.index_of(&self.source_field) {
            Ok(idx) => idx,
            Err(_) => {
                warn!(
                    source_field = %self.source_field,
                    "map_to_array: source field not found, passing through"
                );
                return Ok(vec![input]);
            }
        };

        let src_col = batch.column(src_idx);
        let src_arr = match src_col.as_any().downcast_ref::<StringArray>() {
            Some(arr) => arr,
            None => {
                warn!(
                    source_field = %self.source_field,
                    "map_to_array: source field is not StringArray, passing through"
                );
                return Ok(vec![input]);
            }
        };

        // Build List<Utf8> array
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let json_str = src_arr.value(i);

            // Parse JSON object
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());

            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    warn!(
                        error = %e,
                        row = i,
                        json = json_str,
                        "map_to_array: failed to parse JSON, appending null"
                    );
                    list_builder.append_null();
                    continue;
                }
            };

            // Extract values from the JSON object
            if let simd_json::BorrowedValue::Object(obj) = parsed {
                let values_builder = list_builder.values();
                let mut extracted_count = 0;

                if self.value_only {
                    // Extract just the values
                    for (_key, value) in obj.iter() {
                        match value {
                            simd_json::BorrowedValue::String(s) => {
                                values_builder.append_value(s.as_ref());
                                extracted_count += 1;
                            }
                            _ => {
                                // Coerce non-string values to string using encode()
                                let encoded = value.encode();
                                values_builder.append_value(&encoded);
                                extracted_count += 1;
                            }
                        }
                    }
                } else {
                    // Extract "key:value" pairs
                    for (key, value) in obj.iter() {
                        let val_str = match value {
                            simd_json::BorrowedValue::String(s) => s.to_string(),
                            _ => value.encode(),
                        };
                        let pair = format!("{}:{}", key, val_str);
                        values_builder.append_value(&pair);
                        extracted_count += 1;
                    }
                }

                if extracted_count == 0 {
                    warn!(
                        row = i,
                        json = json_str,
                        "map_to_array: JSON object is empty, creating empty list"
                    );
                }

                list_builder.append(true);
            } else {
                // Not an object, append null
                warn!(
                    row = i,
                    "map_to_array: JSON value is not an object, appending null"
                );
                list_builder.append_null();
            }
        }

        let list_array = Arc::new(list_builder.finish());

        // Build output schema and batch
        let mut fields: Vec<Field> = Vec::new();
        let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

        // Copy existing columns (optionally dropping source)
        for (idx, field) in schema.fields().iter().enumerate() {
            if self.drop_source && idx == src_idx {
                continue;
            }
            fields.push(field.as_ref().clone());
            arrays.push(batch.column(idx).clone());
        }

        // Append the new list array
        fields.push(Field::new(
            &self.output_field,
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ));
        arrays.push(list_array);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .context("Failed to create output batch in map_to_array")?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "map_to_array"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ListArray, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    #[tokio::test]
    async fn test_value_only_extraction() {
        let stage = MapToArrayStage {
            source_field: "map_field".into(),
            output_field: "values".into(),
            value_only: true,
            drop_source: false,
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "map_field",
            DataType::Utf8,
            true,
        )]));

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                r#"{"slot1": "mod1", "slot2": "mod2", "slot3": "mod3"}"#,
            ]))],
        )
        .unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);

        let out = &outputs[0].batch;
        let list_col = out
            .column_by_name("values")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        assert_eq!(list_col.len(), 1);
        assert!(!list_col.is_null(0));

        let values = list_col.value(0);
        let str_values = values.as_any().downcast_ref::<StringArray>().unwrap();

        // Should have 3 values
        assert_eq!(str_values.len(), 3);

        // Values should be mod1, mod2, mod3 (order may vary due to JSON object iteration)
        let extracted: Vec<&str> = (0..str_values.len())
            .map(|i| str_values.value(i))
            .collect();
        assert!(extracted.contains(&"mod1"));
        assert!(extracted.contains(&"mod2"));
        assert!(extracted.contains(&"mod3"));
    }

    #[tokio::test]
    async fn test_null_handling() {
        let stage = MapToArrayStage {
            source_field: "map_field".into(),
            output_field: "values".into(),
            value_only: true,
            drop_source: false,
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "map_field",
            DataType::Utf8,
            true,
        )]));

        let mut builder = StringBuilder::new();
        builder.append_null(); // NULL value
        let src = Arc::new(builder.finish());

        let batch = RecordBatch::try_new(schema, vec![src]).unwrap();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let list_col = out
            .column_by_name("values")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        assert!(list_col.is_null(0));
    }
}
