//! Type cast stage — convert column types (e.g., Utf8 → Int32/Int64).
//!
//! Used to convert aggregated group_by columns from String back to their
//! original integer types after window aggregation.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Configuration for a single column cast.
#[derive(Debug, Clone)]
pub struct ColumnCast {
    pub column: String,
    pub target_type: DataType,
}

/// Type cast stage.
///
/// Converts columns from one Arrow type to another.
/// Primary use case: converting String group_by columns back to Int32/Int64
/// after aggregation (since the aggregator materializes all group_by keys as strings).
pub struct TypeCastStage {
    pub target_table: Option<String>,
    pub casts: Vec<ColumnCast>,
}

#[async_trait]
impl Stage for TypeCastStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Target table filter
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target) {
                return Ok(vec![input]);
            }
        }

        if self.casts.is_empty() {
            return Ok(vec![input]);
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let mut new_fields: Vec<Field> = Vec::with_capacity(schema.fields().len());
        let mut new_columns: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len());

        // Diagnostic: dump the FULL schema for any aggregated batch (table_name == None)
        // so we can see what the aggregator actually produced. Fires on every aggregated
        // batch, so it is debug-only and skips building the vectors when debug is off.
        if input.table_name.is_none() && schema.fields().len() < 50 && tracing::enabled!(tracing::Level::DEBUG) {
            let all_fields: Vec<String> = schema.fields().iter().map(|f| format!("{}:{:?}", f.name(), f.data_type())).collect();
            let configured_casts: Vec<String> = self.casts.iter().map(|c| format!("{}→{:?}", c.column, c.target_type)).collect();
            tracing::debug!(rows = batch.num_rows(), configured_casts = ?configured_casts, all_fields = ?all_fields, "type_cast: full input schema for table=None batch");
        }

        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);

            // Check if this column needs casting
            if let Some(cast_spec) = self.casts.iter().find(|c| c.column.as_str() == field.name()) {
                let src_type = field.data_type().clone();
                let (new_field, new_col) = cast_column(field, col, &cast_spec.target_type)?;
                tracing::debug!(
                    column = %field.name(),
                    src = ?src_type,
                    dst = ?new_field.data_type(),
                    table = ?input.table_name,
                    col_idx,
                    "type_cast: cast applied"
                );
                new_fields.push(new_field);
                new_columns.push(new_col);
            } else {
                // Pass through unchanged
                new_fields.push((**field).clone());
                new_columns.push(col.clone());
            }
        }

        let new_schema = Schema::new(new_fields);
        let new_batch = RecordBatch::try_new(Arc::new(new_schema), new_columns)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: new_batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "type_cast"
    }
}

fn cast_column(
    field: &Field,
    col: &Arc<dyn Array>,
    target_type: &DataType,
) -> Result<(Field, Arc<dyn Array>)> {
    let source_type = field.data_type();

    // If already the target type, return as-is
    if source_type == target_type {
        return Ok((field.clone(), col.clone()));
    }

    let new_field = Field::new(field.name(), target_type.clone(), field.is_nullable());

    // Handle Utf8 → Int32
    if matches!(source_type, DataType::Utf8) && matches!(target_type, DataType::Int32) {
        let str_arr = col.as_any().downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("Expected StringArray for Utf8→Int32 cast on '{}'", field.name()))?;

        let mut builder = Int32Builder::with_capacity(str_arr.len());
        for i in 0..str_arr.len() {
            if str_arr.is_null(i) {
                builder.append_null();
            } else {
                let parsed = str_arr.value(i).parse::<i32>().unwrap_or(0);
                builder.append_value(parsed);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Utf8 → Int64
    if matches!(source_type, DataType::Utf8) && matches!(target_type, DataType::Int64) {
        let str_arr = col.as_any().downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("Expected StringArray for Utf8→Int64 cast on '{}'", field.name()))?;

        let mut builder = Int64Builder::with_capacity(str_arr.len());
        for i in 0..str_arr.len() {
            if str_arr.is_null(i) {
                builder.append_null();
            } else {
                let parsed = str_arr.value(i).parse::<i64>().unwrap_or(0);
                builder.append_value(parsed);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Utf8 → Float64
    if matches!(source_type, DataType::Utf8) && matches!(target_type, DataType::Float64) {
        let str_arr = col.as_any().downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("Expected StringArray for Utf8→Float64 cast on '{}'", field.name()))?;

        let mut builder = Float64Builder::with_capacity(str_arr.len());
        for i in 0..str_arr.len() {
            if str_arr.is_null(i) {
                builder.append_null();
            } else {
                let parsed = str_arr.value(i).parse::<f64>().unwrap_or(0.0);
                builder.append_value(parsed);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Int32 → Boolean (0 = false, non-zero = true)
    if matches!(source_type, DataType::Int32) && matches!(target_type, DataType::Boolean) {
        let i32_arr = col.as_any().downcast_ref::<Int32Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Int32Array for Int32→Boolean cast on '{}'", field.name()))?;

        let mut builder = BooleanBuilder::with_capacity(i32_arr.len());
        for i in 0..i32_arr.len() {
            if i32_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(i32_arr.value(i) != 0);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Int64 → Boolean (0 = false, non-zero = true)
    if matches!(source_type, DataType::Int64) && matches!(target_type, DataType::Boolean) {
        let i64_arr = col.as_any().downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Int64Array for Int64→Boolean cast on '{}'", field.name()))?;

        let mut builder = BooleanBuilder::with_capacity(i64_arr.len());
        for i in 0..i64_arr.len() {
            if i64_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(i64_arr.value(i) != 0);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Boolean → Int32 (true → 1, false → 0)
    if matches!(source_type, DataType::Boolean) && matches!(target_type, DataType::Int32) {
        let bool_arr = col.as_any().downcast_ref::<BooleanArray>()
            .ok_or_else(|| anyhow::anyhow!("Expected BooleanArray for Boolean→Int32 cast on '{}'", field.name()))?;

        let mut builder = Int32Builder::with_capacity(bool_arr.len());
        for i in 0..bool_arr.len() {
            if bool_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(if bool_arr.value(i) { 1 } else { 0 });
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Boolean → Int64 (true → 1, false → 0)
    if matches!(source_type, DataType::Boolean) && matches!(target_type, DataType::Int64) {
        let bool_arr = col.as_any().downcast_ref::<BooleanArray>()
            .ok_or_else(|| anyhow::anyhow!("Expected BooleanArray for Boolean→Int64 cast on '{}'", field.name()))?;

        let mut builder = Int64Builder::with_capacity(bool_arr.len());
        for i in 0..bool_arr.len() {
            if bool_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(if bool_arr.value(i) { 1 } else { 0 });
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Int64 → Int32 (downcast)
    if matches!(source_type, DataType::Int64) && matches!(target_type, DataType::Int32) {
        let i64_arr = col.as_any().downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Int64Array for Int64→Int32 cast on '{}'", field.name()))?;

        let mut builder = Int32Builder::with_capacity(i64_arr.len());
        for i in 0..i64_arr.len() {
            if i64_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(i64_arr.value(i) as i32);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle UInt64 → Int64: the same 64 bits, for sinks with no unsigned 64-bit
    // type (Avro `long`). Identifiers such as H3 cell indexes keep their bit
    // pattern; a value above i64::MAX comes out negative rather than failing.
    if matches!(source_type, DataType::UInt64) && matches!(target_type, DataType::Int64) {
        let u64_arr = col.as_any().downcast_ref::<UInt64Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected UInt64Array for UInt64→Int64 cast on '{}'", field.name()))?;
        let out: Int64Array = u64_arr.iter().map(|v| v.map(|v| v as i64)).collect();
        return Ok((new_field, Arc::new(out)));
    }

    // Handle Int32 → Int64 (upcast)
    if matches!(source_type, DataType::Int32) && matches!(target_type, DataType::Int64) {
        let i32_arr = col.as_any().downcast_ref::<Int32Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Int32Array for Int32→Int64 cast on '{}'", field.name()))?;

        let mut builder = Int64Builder::with_capacity(i32_arr.len());
        for i in 0..i32_arr.len() {
            if i32_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(i32_arr.value(i) as i64);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Float64 → Int32 (truncating downcast — for IF-expression outputs
    // that are always Float64 but logically represent an integer category).
    if matches!(source_type, DataType::Float64) && matches!(target_type, DataType::Int32) {
        let f64_arr = col.as_any().downcast_ref::<Float64Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Float64Array for Float64→Int32 cast on '{}'", field.name()))?;

        let mut builder = Int32Builder::with_capacity(f64_arr.len());
        for i in 0..f64_arr.len() {
            if f64_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(f64_arr.value(i) as i32);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Float64 → Int64 (truncating downcast — same motivation as Float64→Int32).
    if matches!(source_type, DataType::Float64) && matches!(target_type, DataType::Int64) {
        let f64_arr = col.as_any().downcast_ref::<Float64Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Float64Array for Float64→Int64 cast on '{}'", field.name()))?;

        let mut builder = Int64Builder::with_capacity(f64_arr.len());
        for i in 0..f64_arr.len() {
            if f64_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(f64_arr.value(i) as i64);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Float32 → Float64 (upcast)
    if matches!(source_type, DataType::Float32) && matches!(target_type, DataType::Float64) {
        let f32_arr = col.as_any().downcast_ref::<Float32Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Float32Array for Float32→Float64 cast on '{}'", field.name()))?;

        let mut builder = Float64Builder::with_capacity(f32_arr.len());
        for i in 0..f32_arr.len() {
            if f32_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(f32_arr.value(i) as f64);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Int64 → Float64
    if matches!(source_type, DataType::Int64) && matches!(target_type, DataType::Float64) {
        let i64_arr = col.as_any().downcast_ref::<Int64Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Int64Array for Int64→Float64 cast on '{}'", field.name()))?;

        let mut builder = Float64Builder::with_capacity(i64_arr.len());
        for i in 0..i64_arr.len() {
            if i64_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(i64_arr.value(i) as f64);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    // Handle Int32 → Float64
    if matches!(source_type, DataType::Int32) && matches!(target_type, DataType::Float64) {
        let i32_arr = col.as_any().downcast_ref::<Int32Array>()
            .ok_or_else(|| anyhow::anyhow!("Expected Int32Array for Int32→Float64 cast on '{}'", field.name()))?;

        let mut builder = Float64Builder::with_capacity(i32_arr.len());
        for i in 0..i32_arr.len() {
            if i32_arr.is_null(i) {
                builder.append_null();
            } else {
                builder.append_value(i32_arr.value(i) as f64);
            }
        }
        return Ok((new_field, Arc::new(builder.finish())));
    }

    Err(anyhow::anyhow!(
        "Unsupported type cast for column '{}': {:?} → {:?}",
        field.name(),
        source_type,
        target_type
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int32Array, Int64Array, StringArray, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    #[tokio::test]
    async fn test_string_to_int32() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["123", "456", "789"])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();

        let stage = TypeCastStage {
            target_table: None,
            casts: vec![ColumnCast {
                column: "id".to_string(),
                target_type: DataType::Int32,
            }],
        };

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);

        let out = &outputs[0].batch;
        assert_eq!(out.num_columns(), 2);
        assert_eq!(*out.schema().field(0).data_type(), DataType::Int32);

        let id_col = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(id_col.value(0), 123);
        assert_eq!(id_col.value(1), 456);
        assert_eq!(id_col.value(2), 789);
    }

    #[test]
    fn test_uint64_to_int64_keeps_the_bits() {
        let field = Field::new("h3_cell_id", DataType::UInt64, false);
        let cell = 0x8c29_a1d6_2a19_bffu64;
        let arr: Arc<dyn Array> = Arc::new(UInt64Array::from(vec![Some(cell), None, Some(u64::MAX)]));
        let (new_field, new_col) = cast_column(&field, &arr, &DataType::Int64).unwrap();
        assert_eq!(*new_field.data_type(), DataType::Int64);
        let out = new_col.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.value(0), cell as i64);
        assert!(out.is_null(1));
        assert_eq!(out.value(2) as u64, u64::MAX);
    }

    #[test]
    fn test_float64_to_int32_truncating() {
        // Regression: the post-aggregate expression engine always emits Float64
        // for numeric IF expressions. When an expression overwrites an Int32
        // column (e.g. terminal_type), the next stage needs to downcast Float64
        // back to Int32 before the aggregator's group_by, which doesn't handle
        // Float64 keys.
        let field = Field::new("terminal_type", DataType::Float64, true);
        let arr: Arc<dyn Array> = Arc::new(Float64Array::from(vec![
            Some(20.0),    // integer-valued — exact cast
            Some(0.0),     // zero — keep
            None,          // null — propagate
            Some(99.7),    // truncates to 99 (matches `as i32` semantics)
        ]));

        let (new_field, new_col) = cast_column(&field, &arr, &DataType::Int32).unwrap();

        assert_eq!(*new_field.data_type(), DataType::Int32);
        let out = new_col.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(out.value(0), 20);
        assert_eq!(out.value(1), 0);
        assert!(out.is_null(2));
        assert_eq!(out.value(3), 99);
    }

    #[tokio::test]
    async fn test_string_to_int64() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![Some("1000000"), None, Some("2000000")]))],
        )
        .unwrap();

        let stage = TypeCastStage {
            target_table: None,
            casts: vec![ColumnCast {
                column: "amount".to_string(),
                target_type: DataType::Int64,
            }],
        };

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let amount_col = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(amount_col.value(0), 1000000);
        assert!(amount_col.is_null(1));
        assert_eq!(amount_col.value(2), 2000000);
    }
}
