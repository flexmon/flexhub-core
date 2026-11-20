//! Array Transform stage — applies mathematical expression to each array element.
//!
//! Takes a List array (e.g., List<Float64>, List<Int64>) and applies an expression
//! to each element, producing a new List<Float64> array.
//!
//! Use case: Convert SINR values from dB to linear scale using pow(10, value/10.0).

use anyhow::{Context, Result};
use arrow::array::{Array, Float64Array, Float64Builder, Int32Array, Int64Array, ListArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::warn;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Array Transform stage configuration.
pub struct ArrayTransformStage {
    /// Column name holding the List array to transform.
    pub source_field: String,
    /// Output column name for the transformed array.
    pub output_field: String,
    /// Expression to apply to each element.
    /// Currently supported: "pow(10, value/10.0)" for dB to linear conversion.
    pub expr: String,
    /// If true, drop the source_field column from output.
    pub drop_source: bool,
}

impl ArrayTransformStage {
    /// Parse and apply the transformation expression to a single value.
    fn apply_expr(&self, value: f64) -> f64 {
        // Currently supports: pow(10, value/10.0) for dB to linear
        // Can be extended with more expressions as needed
        if self.expr.contains("pow(10") && self.expr.contains("value/10.0") {
            // dB to linear: 10^(dB/10)
            10_f64.powf(value / 10.0)
        } else if self.expr.contains("pow(10") && self.expr.contains("value/20.0") {
            // dB to linear (voltage): 10^(dB/20)
            10_f64.powf(value / 20.0)
        } else {
            // Fallback: identity transform
            warn!(expr = %self.expr, "Unsupported array_transform expression, using identity");
            value
        }
    }
}

#[async_trait]
impl Stage for ArrayTransformStage {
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
                    "array_transform: source field not found, passing through"
                );
                return Ok(vec![input]);
            }
        };

        let src_col = batch.column(src_idx);
        let src_list = match src_col.as_any().downcast_ref::<ListArray>() {
            Some(arr) => arr,
            None => {
                warn!(
                    source_field = %self.source_field,
                    "array_transform: source field is not ListArray, passing through"
                );
                return Ok(vec![input]);
            }
        };

        // Determine element type
        let list_field = match src_list.data_type() {
            DataType::List(field) => field,
            _ => {
                return Err(anyhow::anyhow!(
                    "array_transform: expected List data type, found {:?}",
                    src_list.data_type()
                ));
            }
        };

        let element_type = list_field.data_type();

        // Transform based on element type
        let transformed_array = match element_type {
            DataType::Float64 => self.transform_f64(src_list, num_rows)?,
            DataType::Int64 => self.transform_i64(src_list, num_rows)?,
            DataType::Int32 => self.transform_i32(src_list, num_rows)?,
            _ => {
                return Err(anyhow::anyhow!(
                    "array_transform: unsupported element type {:?}",
                    element_type
                ));
            }
        };

        self.build_output_batch(transformed_array, src_idx, batch, &schema, input.epoch, input.table_name.clone())
    }

    fn name(&self) -> &str {
        "array_transform"
    }
}

impl ArrayTransformStage {
    /// Transform List<Float64>
    fn transform_f64(&self, src_list: &ListArray, num_rows: usize) -> Result<Arc<dyn Array>> {
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::with_capacity(num_rows * 4));

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let list_values = src_list.value(i);
            let f64_array = list_values
                .as_any()
                .downcast_ref::<Float64Array>()
                .with_context(|| {
                    format!(
                        "array_transform: expected Float64Array at row {}, found {:?}",
                        i,
                        list_values.data_type()
                    )
                })?;

            let values_builder = list_builder.values();
            for j in 0..f64_array.len() {
                if f64_array.is_null(j) {
                    values_builder.append_null();
                } else {
                    let original_value = f64_array.value(j);
                    let transformed = self.apply_expr(original_value);
                    values_builder.append_value(transformed);
                }
            }
            list_builder.append(true);
        }

        Ok(Arc::new(list_builder.finish()))
    }

    /// Transform List<Int64>
    fn transform_i64(&self, src_list: &ListArray, num_rows: usize) -> Result<Arc<dyn Array>> {
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::with_capacity(num_rows * 4));

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let list_values = src_list.value(i);
            let i64_array = list_values
                .as_any()
                .downcast_ref::<Int64Array>()
                .with_context(|| {
                    format!(
                        "array_transform: expected Int64Array at row {}, found {:?}",
                        i,
                        list_values.data_type()
                    )
                })?;

            let values_builder = list_builder.values();
            for j in 0..i64_array.len() {
                if i64_array.is_null(j) {
                    values_builder.append_null();
                } else {
                    let original_value = i64_array.value(j) as f64;
                    let transformed = self.apply_expr(original_value);
                    values_builder.append_value(transformed);
                }
            }
            list_builder.append(true);
        }

        Ok(Arc::new(list_builder.finish()))
    }

    /// Transform List<Int32>
    fn transform_i32(&self, src_list: &ListArray, num_rows: usize) -> Result<Arc<dyn Array>> {
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::with_capacity(num_rows * 4));

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let list_values = src_list.value(i);
            let i32_array = list_values
                .as_any()
                .downcast_ref::<Int32Array>()
                .with_context(|| {
                    format!(
                        "array_transform: expected Int32Array at row {}, found {:?}",
                        i,
                        list_values.data_type()
                    )
                })?;

            let values_builder = list_builder.values();
            for j in 0..i32_array.len() {
                if i32_array.is_null(j) {
                    values_builder.append_null();
                } else {
                    let original_value = i32_array.value(j) as f64;
                    let transformed = self.apply_expr(original_value);
                    values_builder.append_value(transformed);
                }
            }
            list_builder.append(true);
        }

        Ok(Arc::new(list_builder.finish()))
    }

    /// Build the output batch with transformed array column.
    fn build_output_batch(
        &self,
        transformed_array: Arc<dyn Array>,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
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

        // Append the transformed array column
        fields.push(Field::new(
            &self.output_field,
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            true,
        ));
        arrays.push(transformed_array);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .context("Failed to create output batch in array_transform")?;

        Ok(vec![StageBatch { table_name, batch: output, epoch }])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Float64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    #[tokio::test]
    async fn test_db_to_linear() {
        let stage = ArrayTransformStage {
            source_field: "sinr_db".into(),
            output_field: "sinr_linear".into(),
            expr: "pow(10, value/10.0)".into(),
            drop_source: false,
        };

        // Create a list array with SINR dB values: [0.0, 10.0, 20.0]
        // Expected linear: [1.0, 10.0, 100.0]
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(0.0);
        values_builder.append_value(10.0);
        values_builder.append_value(20.0);
        list_builder.append(true);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "sinr_db",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            true,
        )]));

        let batch = RecordBatch::try_new(schema, vec![Arc::new(list_builder.finish())]).unwrap();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let transformed_col = out.column_by_name("sinr_linear").unwrap();
        let transformed_list = transformed_col
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let values = transformed_list.value(0);
        let f64_values = values.as_any().downcast_ref::<Float64Array>().unwrap();

        // Check values: 10^(0/10) = 1, 10^(10/10) = 10, 10^(20/10) = 100
        assert!((f64_values.value(0) - 1.0).abs() < 1e-9);
        assert!((f64_values.value(1) - 10.0).abs() < 1e-9);
        assert!((f64_values.value(2) - 100.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_negative_db() {
        let stage = ArrayTransformStage {
            source_field: "values".into(),
            output_field: "linear".into(),
            expr: "pow(10, value/10.0)".into(),
            drop_source: false,
        };

        // Negative dB: -10.0 → 0.1, -20.0 → 0.01
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(-10.0);
        values_builder.append_value(-20.0);
        list_builder.append(true);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "values",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            true,
        )]));

        let batch = RecordBatch::try_new(schema, vec![Arc::new(list_builder.finish())]).unwrap();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let transformed_col = out.column_by_name("linear").unwrap();
        let transformed_list = transformed_col
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let values = transformed_list.value(0);
        let f64_values = values.as_any().downcast_ref::<Float64Array>().unwrap();

        assert!((f64_values.value(0) - 0.1).abs() < 1e-9);
        assert!((f64_values.value(1) - 0.01).abs() < 1e-9);
    }
}
