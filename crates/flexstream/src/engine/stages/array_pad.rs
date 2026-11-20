//! Array Pad stage — extends arrays to minimum length by appending a default value.
//!
//! Reads a List<Utf8> array and pads it to a target length if it's shorter.
//! Target length can be a literal integer or reference another column.

use anyhow::{Context, Result};
use arrow::array::{Array, Int32Array, Int64Array, ListArray, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::warn;

use crate::config::pipeline::ArrayPadTarget;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Array Pad stage configuration.
pub struct ArrayPadStage {
    /// Column name holding the List<Utf8> array to pad.
    pub source_field: String,
    /// Output column name for the padded array.
    pub output_field: String,
    /// Target length specification: either a literal integer or a column name.
    pub target_length: ArrayPadTarget,
    /// Value to use for padding (string).
    pub pad_value: String,
    /// If true, drop the source_field column from output.
    pub drop_source: bool,
}

#[async_trait]
impl Stage for ArrayPadStage {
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
                    "array_pad: source field not found, passing through"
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
                    "array_pad: source field is not ListArray, passing through"
                );
                return Ok(vec![input]);
            }
        };

        // Resolve target lengths for each row
        let target_lengths: Vec<usize> = match &self.target_length {
            ArrayPadTarget::Literal(len) => vec![*len; num_rows],
            ArrayPadTarget::Column { column: col_name } => {
                let target_col = batch
                    .column_by_name(col_name)
                    .with_context(|| format!("array_pad: target_length column '{}' not found", col_name))?;

                // Try Int32 then Int64
                if let Some(arr) = target_col.as_any().downcast_ref::<Int32Array>() {
                    (0..num_rows)
                        .map(|i| {
                            if arr.is_null(i) {
                                0
                            } else {
                                arr.value(i).max(0) as usize
                            }
                        })
                        .collect()
                } else if let Some(arr) = target_col.as_any().downcast_ref::<Int64Array>() {
                    (0..num_rows)
                        .map(|i| {
                            if arr.is_null(i) {
                                0
                            } else {
                                arr.value(i).max(0) as usize
                            }
                        })
                        .collect()
                } else {
                    return Err(anyhow::anyhow!(
                        "array_pad: target_length column '{}' must be Int32 or Int64",
                        col_name
                    ));
                }
            }
        };

        // Build padded List<Utf8> array
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());

        for i in 0..num_rows {
            if src_list.is_null(i) {
                list_builder.append_null();
                continue;
            }

            let original_list = src_list.value(i);
            let original_strings = original_list.as_any().downcast_ref::<StringArray>()
                .with_context(|| format!("array_pad: expected StringArray in list at row {}", i))?;

            let original_len = original_strings.len();
            let target_len = target_lengths[i];

            let values_builder = list_builder.values();

            // Copy original values
            for j in 0..original_len {
                if original_strings.is_null(j) {
                    values_builder.append_null();
                } else {
                    values_builder.append_value(original_strings.value(j));
                }
            }

            // Pad if needed
            if original_len < target_len {
                for _ in original_len..target_len {
                    values_builder.append_value(&self.pad_value);
                }
            }

            list_builder.append(true);
        }

        let padded_array = Arc::new(list_builder.finish());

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

        // Append the padded array
        fields.push(Field::new(
            &self.output_field,
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ));
        arrays.push(padded_array);

        let output = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .context("Failed to create output batch in array_pad")?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "array_pad"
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
    async fn test_literal_padding() {
        let stage = ArrayPadStage {
            source_field: "values".into(),
            output_field: "padded".into(),
            target_length: ArrayPadTarget::Literal(5),
            pad_value: "default".into(),
            drop_source: false,
        };

        // Create a list array with 3 elements
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());
        let values_builder = list_builder.values();
        values_builder.append_value("a");
        values_builder.append_value("b");
        values_builder.append_value("c");
        list_builder.append(true);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "values",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        )]));

        let batch = RecordBatch::try_new(schema, vec![Arc::new(list_builder.finish())]).unwrap();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let padded = out
            .column_by_name("padded")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let list_values = padded.value(0);
        let strings = list_values.as_any().downcast_ref::<StringArray>().unwrap();

        // Should have 5 elements (3 original + 2 padding)
        assert_eq!(strings.len(), 5);
        assert_eq!(strings.value(0), "a");
        assert_eq!(strings.value(1), "b");
        assert_eq!(strings.value(2), "c");
        assert_eq!(strings.value(3), "default");
        assert_eq!(strings.value(4), "default");
    }

    #[tokio::test]
    async fn test_column_target_length() {
        let stage = ArrayPadStage {
            source_field: "values".into(),
            output_field: "padded".into(),
            target_length: ArrayPadTarget::Column { column: "target_len".into() },
            pad_value: "pad".into(),
            drop_source: false,
        };

        // Create a list array with 2 elements
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());
        let values_builder = list_builder.values();
        values_builder.append_value("x");
        values_builder.append_value("y");
        list_builder.append(true);

        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "values",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
            Field::new("target_len", DataType::Int32, true),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(list_builder.finish()),
                Arc::new(Int32Array::from(vec![4])), // Target length = 4
            ],
        )
        .unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let padded = out
            .column_by_name("padded")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let list_values = padded.value(0);
        let strings = list_values.as_any().downcast_ref::<StringArray>().unwrap();

        // Should have 4 elements (2 original + 2 padding)
        assert_eq!(strings.len(), 4);
        assert_eq!(strings.value(0), "x");
        assert_eq!(strings.value(1), "y");
        assert_eq!(strings.value(2), "pad");
        assert_eq!(strings.value(3), "pad");
    }

    #[tokio::test]
    async fn test_no_padding_when_already_long_enough() {
        let stage = ArrayPadStage {
            source_field: "values".into(),
            output_field: "padded".into(),
            target_length: ArrayPadTarget::Literal(2),
            pad_value: "default".into(),
            drop_source: false,
        };

        // Create a list array with 3 elements (already longer than target)
        let mut list_builder = arrow::array::ListBuilder::new(StringBuilder::new());
        let values_builder = list_builder.values();
        values_builder.append_value("a");
        values_builder.append_value("b");
        values_builder.append_value("c");
        list_builder.append(true);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "values",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        )]));

        let batch = RecordBatch::try_new(schema, vec![Arc::new(list_builder.finish())]).unwrap();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        let out = &outputs[0].batch;
        let padded = out
            .column_by_name("padded")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();

        let list_values = padded.value(0);
        let strings = list_values.as_any().downcast_ref::<StringArray>().unwrap();

        // Should still have 3 elements (no padding needed)
        assert_eq!(strings.len(), 3);
        assert_eq!(strings.value(0), "a");
        assert_eq!(strings.value(1), "b");
        assert_eq!(strings.value(2), "c");
    }
}
