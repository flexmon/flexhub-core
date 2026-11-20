//! Array Aggregate stage — calculates aggregate on List array values.
//!
//! Takes a List array (e.g., List<Float64>, List<Int64>) and outputs a scalar column
//! with the aggregated value per row.
//!
//! Supported operations: avg, sum, min, max, count, count_non_null

use anyhow::{Context, Result};
use arrow::array::{
    Array, Float64Array, Float64Builder, Int32Array, Int64Array, ListArray, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::{error, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Aggregate operation to perform on array elements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateOp {
    /// Average of non-null values
    Avg,
    /// Sum of non-null values
    Sum,
    /// Minimum of non-null values
    Min,
    /// Maximum of non-null values
    Max,
    /// Total count of elements (including nulls)
    Count,
    /// Count of non-null elements
    CountNonNull,
}

impl AggregateOp {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "avg" | "average" | "mean" => Some(AggregateOp::Avg),
            "sum" => Some(AggregateOp::Sum),
            "min" | "minimum" => Some(AggregateOp::Min),
            "max" | "maximum" => Some(AggregateOp::Max),
            "count" => Some(AggregateOp::Count),
            "count_non_null" | "count_nonnull" => Some(AggregateOp::CountNonNull),
            _ => None,
        }
    }
}

/// Array Aggregate stage configuration.
pub struct ArrayAggregateStage {
    /// Column name holding the List array to aggregate.
    pub source_field: String,
    /// Output column name for the aggregated scalar value.
    pub output_field: String,
    /// Aggregate operation to perform.
    pub operation: AggregateOp,
    /// If true, drop the source_field column from output.
    pub drop_source: bool,
}

#[async_trait]
impl Stage for ArrayAggregateStage {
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
                    "array_aggregate: source field not found, passing through"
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
                    "array_aggregate: source field is not ListArray, passing through"
                );
                return Ok(vec![input]);
            }
        };

        // Determine element type
        let list_field = match src_list.data_type() {
            DataType::List(field) => field,
            _ => {
                return Err(anyhow::anyhow!(
                    "array_aggregate: expected List data type, found {:?}",
                    src_list.data_type()
                ));
            }
        };

        let element_type = list_field.data_type();

        // Aggregate based on element type
        match element_type {
            DataType::Float64 => self.aggregate_f64(src_list, num_rows, src_idx, batch, &schema, epoch, table_name),
            DataType::Int64 => self.aggregate_i64(src_list, num_rows, src_idx, batch, &schema, epoch, table_name),
            DataType::Int32 => self.aggregate_i32(src_list, num_rows, src_idx, batch, &schema, epoch, table_name),
            _ => Err(anyhow::anyhow!(
                "array_aggregate: unsupported element type {:?}",
                element_type
            )),
        }
    }

    fn name(&self) -> &str {
        "array_aggregate"
    }
}

impl ArrayAggregateStage {
    /// Aggregate List<Float64>
    fn aggregate_f64(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut builder = Float64Builder::with_capacity(num_rows);

        for i in 0..num_rows {
            if src_list.is_null(i) {
                builder.append_null();
                continue;
            }

            let list_values = src_list.value(i);
            let f64_array = list_values
                .as_any()
                .downcast_ref::<Float64Array>()
                .with_context(|| {
                    format!(
                        "array_aggregate: expected Float64Array at row {}, found {:?}",
                        i,
                        list_values.data_type()
                    )
                })?;

            let result = match self.operation {
                AggregateOp::Avg => {
                    let (sum, count) = f64_array
                        .iter()
                        .flatten()
                        .fold((0.0, 0), |(s, c), v| (s + v, c + 1));
                    if count > 0 {
                        Some(sum / count as f64)
                    } else {
                        None
                    }
                }
                AggregateOp::Sum => {
                    let sum = f64_array.iter().flatten().sum::<f64>();
                    Some(sum)
                }
                AggregateOp::Min => f64_array.iter().flatten().min_by(|a, b| {
                    a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)
                }),
                AggregateOp::Max => f64_array.iter().flatten().max_by(|a, b| {
                    a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)
                }),
                AggregateOp::Count => Some(f64_array.len() as f64),
                AggregateOp::CountNonNull => {
                    Some(f64_array.iter().flatten().count() as f64)
                }
            };

            match result {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }

        let agg_array = Arc::new(builder.finish());
        self.build_output_batch(agg_array, src_idx, batch, schema, epoch, table_name)
    }

    /// Aggregate List<Int64>
    fn aggregate_i64(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut builder = Float64Builder::with_capacity(num_rows);

        for i in 0..num_rows {
            if src_list.is_null(i) {
                builder.append_null();
                continue;
            }

            let list_values = src_list.value(i);
            let i64_array = list_values
                .as_any()
                .downcast_ref::<Int64Array>()
                .with_context(|| {
                    format!(
                        "array_aggregate: expected Int64Array at row {}, found {:?}",
                        i,
                        list_values.data_type()
                    )
                })?;

            let result = match self.operation {
                AggregateOp::Avg => {
                    let (sum, count) = i64_array
                        .iter()
                        .flatten()
                        .fold((0i64, 0usize), |(s, c), v| (s + v, c + 1));
                    if count > 0 {
                        Some(sum as f64 / count as f64)
                    } else {
                        None
                    }
                }
                AggregateOp::Sum => {
                    let sum = i64_array.iter().flatten().sum::<i64>();
                    Some(sum as f64)
                }
                AggregateOp::Min => i64_array.iter().flatten().min().map(|v| v as f64),
                AggregateOp::Max => i64_array.iter().flatten().max().map(|v| v as f64),
                AggregateOp::Count => Some(i64_array.len() as f64),
                AggregateOp::CountNonNull => {
                    Some(i64_array.iter().flatten().count() as f64)
                }
            };

            match result {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }

        let agg_array = Arc::new(builder.finish());
        self.build_output_batch(agg_array, src_idx, batch, schema, epoch, table_name)
    }

    /// Aggregate List<Int32>
    fn aggregate_i32(
        &self,
        src_list: &ListArray,
        num_rows: usize,
        src_idx: usize,
        batch: &RecordBatch,
        schema: &Arc<Schema>,
        epoch: i64,
        table_name: Option<String>,
    ) -> Result<Vec<StageBatch>> {
        let mut builder = Float64Builder::with_capacity(num_rows);

        for i in 0..num_rows {
            if src_list.is_null(i) {
                builder.append_null();
                continue;
            }

            let list_values = src_list.value(i);
            let i32_array = list_values
                .as_any()
                .downcast_ref::<Int32Array>()
                .with_context(|| {
                    format!(
                        "array_aggregate: expected Int32Array at row {}, found {:?}",
                        i,
                        list_values.data_type()
                    )
                })?;

            let result = match self.operation {
                AggregateOp::Avg => {
                    let (sum, count) = i32_array
                        .iter()
                        .flatten()
                        .fold((0i32, 0usize), |(s, c), v| (s + v, c + 1));
                    if count > 0 {
                        Some(sum as f64 / count as f64)
                    } else {
                        None
                    }
                }
                AggregateOp::Sum => {
                    let sum = i32_array.iter().flatten().sum::<i32>();
                    Some(sum as f64)
                }
                AggregateOp::Min => i32_array.iter().flatten().min().map(|v| v as f64),
                AggregateOp::Max => i32_array.iter().flatten().max().map(|v| v as f64),
                AggregateOp::Count => Some(i32_array.len() as f64),
                AggregateOp::CountNonNull => {
                    Some(i32_array.iter().flatten().count() as f64)
                }
            };

            match result {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
        }

        let agg_array = Arc::new(builder.finish());
        self.build_output_batch(agg_array, src_idx, batch, schema, epoch, table_name)
    }

    /// Build the output batch with aggregated scalar column.
    fn build_output_batch(
        &self,
        agg_array: Arc<dyn Array>,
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

        // Append the aggregated scalar column
        fields.push(Field::new(&self.output_field, DataType::Float64, true));
        arrays.push(agg_array);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .context("Failed to create output batch in array_aggregate")?;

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
    use arrow::array::{Float64Array, ListArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    #[tokio::test]
    async fn test_average() {
        let stage = ArrayAggregateStage {
            source_field: "values".into(),
            output_field: "avg_value".into(),
            operation: AggregateOp::Avg,
            drop_source: false,
        };

        // Create a list array with [1.0, 2.0, 3.0]
        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(1.0);
        values_builder.append_value(2.0);
        values_builder.append_value(3.0);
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
        let avg = out
            .column_by_name("avg_value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        // Average of [1, 2, 3] = 2.0
        assert!((avg.value(0) - 2.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_sum() {
        let stage = ArrayAggregateStage {
            source_field: "values".into(),
            output_field: "sum_value".into(),
            operation: AggregateOp::Sum,
            drop_source: false,
        };

        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(10.0);
        values_builder.append_value(20.0);
        values_builder.append_value(30.0);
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
        let sum = out
            .column_by_name("sum_value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        assert!((sum.value(0) - 60.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_min_max() {
        let stage_min = ArrayAggregateStage {
            source_field: "values".into(),
            output_field: "min_value".into(),
            operation: AggregateOp::Min,
            drop_source: false,
        };

        let stage_max = ArrayAggregateStage {
            source_field: "values".into(),
            output_field: "max_value".into(),
            operation: AggregateOp::Max,
            drop_source: false,
        };

        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(5.0);
        values_builder.append_value(15.0);
        values_builder.append_value(10.0);
        list_builder.append(true);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "values",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            true,
        )]));

        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(list_builder.finish())])
            .unwrap();

        // Test min
        let input_min = StageBatch::new(batch.clone(), 1000);
        let outputs_min = stage_min.process(input_min, &test_ctx()).await.unwrap();
        let min = outputs_min[0]
            .batch
            .column_by_name("min_value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((min.value(0) - 5.0).abs() < 1e-9);

        // Test max
        let input_max = StageBatch::new(batch, 1000);
        let outputs_max = stage_max.process(input_max, &test_ctx()).await.unwrap();
        let max = outputs_max[0]
            .batch
            .column_by_name("max_value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((max.value(0) - 15.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_count() {
        let stage = ArrayAggregateStage {
            source_field: "values".into(),
            output_field: "count_value".into(),
            operation: AggregateOp::Count,
            drop_source: false,
        };

        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(1.0);
        values_builder.append_null();
        values_builder.append_value(3.0);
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
        let count = out
            .column_by_name("count_value")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        // Total count including null = 3
        assert!((count.value(0) - 3.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn test_count_non_null() {
        let stage = ArrayAggregateStage {
            source_field: "values".into(),
            output_field: "count_non_null".into(),
            operation: AggregateOp::CountNonNull,
            drop_source: false,
        };

        let mut list_builder = arrow::array::ListBuilder::new(Float64Builder::new());
        let values_builder = list_builder.values();
        values_builder.append_value(1.0);
        values_builder.append_null();
        values_builder.append_value(3.0);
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
        let count = out
            .column_by_name("count_non_null")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        // Non-null count = 2
        assert!((count.value(0) - 2.0).abs() < 1e-9);
    }
}
