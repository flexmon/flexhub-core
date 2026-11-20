//! Array Extract Field stage — extracts a specific field from List<Struct> into List<primitive>.
//!
//! When avro_decode extracts an Avro ARRAY<RECORD>, it produces a StringArray where each
//! cell is a JSON array of objects: "[{\"cid\": 1, \"modcode\": \"val\"}, ...]"
//!
//! This stage parses those JSON arrays and extracts a single field from each object,
//! producing an Arrow List<Utf8> (or List<Int64>, etc.) array.

use anyhow::{Context, Result};
use arrow::array::{
    Array, Float64Builder, Int32Builder, Int64Builder, ListArray, StringBuilder, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use simd_json::prelude::*;
use std::sync::Arc;
use tracing::warn;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Array Extract Field stage configuration.
pub struct ArrayExtractFieldStage {
    /// Column name holding the JSON array string (from avro_decode ARRAY<RECORD> extraction).
    pub source_field: String,
    /// Name of the field to extract from each record.
    pub extract_field: String,
    /// Output column name for the List array.
    pub output_field: String,
    /// Target data type for the extracted field.
    pub target_type: DataType,
    /// If true, drop the source_field column from output.
    pub drop_source: bool,
}

#[async_trait]
impl Stage for ArrayExtractFieldStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();
        let epoch = input.epoch;
        let table_name = input.table_name.clone();

        // Find the source column
        let src_idx = match schema.index_of(&self.source_field) {
            Ok(idx) => idx,
            Err(_) => {
                warn!(
                    source_field = %self.source_field,
                    "array_extract_field: source field not found, passing through"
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
                    "array_extract_field: source field is not StringArray, passing through"
                );
                return Ok(vec![input]);
            }
        };

        // Build List array based on target type
        match &self.target_type {
            DataType::Utf8 => {
                self.extract_to_string_list(src_arr, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            DataType::Int64 => {
                self.extract_to_i64_list(src_arr, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            DataType::Int32 => {
                self.extract_to_i32_list(src_arr, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            DataType::Float64 => {
                self.extract_to_f64_list(src_arr, num_rows, src_idx, batch, &schema, epoch, table_name)
            }
            _ => Err(anyhow::anyhow!(
                "array_extract_field: unsupported target type {:?}",
                self.target_type
            )),
        }
    }

    fn name(&self) -> &str {
        "array_extract_field"
    }
}

impl ArrayExtractFieldStage {
    /// Extract to List<Utf8>
    fn extract_to_string_list(
        &self,
        src_arr: &StringArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let json_str = src_arr.value(i);

            // Parse JSON array
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());

            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    warn!(
                        error = %e,
                        row = i,
                        json = json_str,
                        "array_extract_field: failed to parse JSON, appending null"
                    );
                    list_builder.append_null();
                    continue;
                }
            };

            // Extract field from each object in the array
            if let simd_json::BorrowedValue::Array(array) = parsed {
                let values_builder = list_builder.values();

                for obj in array.iter() {
                    if let simd_json::BorrowedValue::Object(obj_map) = obj {
                        if let Some(field_value) = obj_map.get(self.extract_field.as_str()) {
                            match field_value {
                                simd_json::BorrowedValue::String(s) => {
                                    values_builder.append_value(s.as_ref());
                                }
                                _ => {
                                    // Coerce non-string to string
                                    let encoded = field_value.encode();
                                    values_builder.append_value(&encoded);
                                }
                            }
                        } else {
                            values_builder.append_null();
                        }
                    } else {
                        values_builder.append_null();
                    }
                }

                list_builder.append(true);
            } else {
                // Not an array, append null
                warn!(
                    row = i,
                    "array_extract_field: JSON value is not an array, appending null"
                );
                list_builder.append_null();
            }
        }

        let list_array = Arc::new(list_builder.finish());
        self.build_output_batch(list_array, src_idx, batch, schema, DataType::Utf8, epoch, table_name)
    }

    /// Extract to List<Int64>
    fn extract_to_i64_list(
        &self,
        src_arr: &StringArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(Int64Builder::new());
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let json_str = src_arr.value(i);
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());

            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %e, row = i, "array_extract_field: JSON parse failed");
                    list_builder.append_null();
                    continue;
                }
            };

            if let simd_json::BorrowedValue::Array(array) = parsed {
                let values_builder = list_builder.values();

                for obj in array.iter() {
                    if let simd_json::BorrowedValue::Object(obj_map) = obj {
                        if let Some(field_value) = obj_map.get(self.extract_field.as_str()) {
                            // Try to extract as i64 directly from JSON number or parse from string
                            let int_val = match field_value {
                                simd_json::BorrowedValue::String(s) => {
                                    s.as_ref().parse::<i64>().ok()
                                }
                                _ => {
                                    // Encode as string and parse for numeric types
                                    let encoded = field_value.encode();
                                    encoded.parse::<i64>().ok()
                                }
                            };

                            if let Some(val) = int_val {
                                values_builder.append_value(val);
                            } else {
                                values_builder.append_null();
                            }
                        } else {
                            values_builder.append_null();
                        }
                    } else {
                        values_builder.append_null();
                    }
                }

                list_builder.append(true);
            } else {
                list_builder.append_null();
            }
        }

        let list_array = Arc::new(list_builder.finish());
        self.build_output_batch(list_array, src_idx, batch, schema, DataType::Int64, epoch, table_name)
    }

    /// Extract to List<Int32>
    fn extract_to_i32_list(
        &self,
        src_arr: &StringArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(Int32Builder::new());
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let json_str = src_arr.value(i);
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());

            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %e, row = i, "array_extract_field: JSON parse failed");
                    list_builder.append_null();
                    continue;
                }
            };

            if let simd_json::BorrowedValue::Array(array) = parsed {
                let values_builder = list_builder.values();

                for obj in array.iter() {
                    if let simd_json::BorrowedValue::Object(obj_map) = obj {
                        if let Some(field_value) = obj_map.get(self.extract_field.as_str()) {
                            // Try to extract as i32 directly from JSON number or parse from string
                            let int_val = match field_value {
                                simd_json::BorrowedValue::String(s) => {
                                    s.as_ref().parse::<i32>().ok()
                                }
                                _ => {
                                    // Encode as string and parse for numeric types
                                    let encoded = field_value.encode();
                                    encoded.parse::<i32>().ok()
                                }
                            };

                            if let Some(val) = int_val {
                                values_builder.append_value(val);
                            } else {
                                values_builder.append_null();
                            }
                        } else {
                            values_builder.append_null();
                        }
                    } else {
                        values_builder.append_null();
                    }
                }

                list_builder.append(true);
            } else {
                list_builder.append_null();
            }
        }

        let list_array = Arc::new(list_builder.finish());
        self.build_output_batch(list_array, src_idx, batch, schema, DataType::Int32, epoch, table_name)
    }

    /// Extract to List<Float64>
    fn extract_to_f64_list(
        &self,
        src_arr: &StringArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let json_str = src_arr.value(i);
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());

            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    warn!(error = %e, row = i, "array_extract_field: JSON parse failed");
                    list_builder.append_null();
                    continue;
                }
            };

            if let simd_json::BorrowedValue::Array(array) = parsed {
                let values_builder = list_builder.values();

                for obj in array.iter() {
                    if let simd_json::BorrowedValue::Object(obj_map) = obj {
                        if let Some(field_value) = obj_map.get(self.extract_field.as_str()) {
                            // Try to extract as f64 directly from JSON number or parse from string
                            let float_val = match field_value {
                                simd_json::BorrowedValue::String(s) => {
                                    s.as_ref().parse::<f64>().ok()
                                }
                                _ => {
                                    // Encode as string and parse for numeric types
                                    let encoded = field_value.encode();
                                    encoded.parse::<f64>().ok()
                                }
                            };

                            if let Some(val) = float_val {
                                values_builder.append_value(val);
                            } else {
                                values_builder.append_null();
                            }
                        } else {
                            values_builder.append_null();
                        }
                    } else {
                        values_builder.append_null();
                    }
                }

                list_builder.append(true);
            } else {
                list_builder.append_null();
            }
        }

        let list_array = Arc::new(list_builder.finish());
        self.build_output_batch(list_array, src_idx, batch, schema, DataType::Float64, epoch, table_name)
    }

    /// Build the output batch with extracted list column.
    fn build_output_batch(
        &self,
        list_array: Arc<dyn Array>,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        element_type: DataType,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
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

        // Append the extracted list array
        fields.push(Field::new(
            &self.output_field,
            DataType::List(Arc::new(Field::new("item", element_type, true))),
            true,
        ));
        arrays.push(list_array);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .context("Failed to create output batch in array_extract_field")?;

        Ok(vec![StageBatch {
            table_name,
            batch: output,
            epoch,
        }])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, ListArray, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    #[tokio::test]
    async fn test_extract_string_field() {
        let stage = ArrayExtractFieldStage {
            source_field: "records".into(),
            extract_field: "modcode".into(),
            output_field: "modcodes".into(),
            target_type: DataType::Utf8,
            drop_source: false,
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "records",
            DataType::Utf8,
            true,
        )]));

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                r#"[{"cid": 1, "slot_id": 10, "modcode": "fl_qpsk_1_2"}, {"cid": 2, "slot_id": 20, "modcode": "fl_16_apsk_3_4"}]"#,
            ]))],
        )
        .unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let list_col = out
            .column_by_name("modcodes")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let list_values = list_col.value(0);
        let strings = list_values.as_any().downcast_ref::<StringArray>().unwrap();

        assert_eq!(strings.len(), 2);
        assert_eq!(strings.value(0), "fl_qpsk_1_2");
        assert_eq!(strings.value(1), "fl_16_apsk_3_4");
    }

    #[tokio::test]
    async fn test_extract_int_field() {
        let stage = ArrayExtractFieldStage {
            source_field: "records".into(),
            extract_field: "cid".into(),
            output_field: "cids".into(),
            target_type: DataType::Int32,
            drop_source: false,
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "records",
            DataType::Utf8,
            true,
        )]));

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                r#"[{"cid": 123, "slot_id": 10}, {"cid": 456, "slot_id": 20}]"#,
            ]))],
        )
        .unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let list_col = out
            .column_by_name("cids")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let list_values = list_col.value(0);
        let ints = list_values.as_any().downcast_ref::<Int32Array>().unwrap();

        assert_eq!(ints.len(), 2);
        assert_eq!(ints.value(0), 123);
        assert_eq!(ints.value(1), 456);
    }

    #[tokio::test]
    async fn test_missing_field() {
        let stage = ArrayExtractFieldStage {
            source_field: "records".into(),
            extract_field: "missing".into(),
            output_field: "values".into(),
            target_type: DataType::Utf8,
            drop_source: false,
        };

        let schema = Arc::new(Schema::new(vec![Field::new(
            "records",
            DataType::Utf8,
            true,
        )]));

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                r#"[{"cid": 1}, {"cid": 2}]"#,
            ]))],
        )
        .unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let list_col = out
            .column_by_name("values")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let list_values = list_col.value(0);
        let strings = list_values.as_any().downcast_ref::<StringArray>().unwrap();

        // Both elements should be null (field not found)
        assert_eq!(strings.len(), 2);
        assert!(strings.is_null(0));
        assert!(strings.is_null(1));
    }
}
