//! Array unnest with row multiplication and parent column broadcast.
//!
//! When a Kafka record contains an array of N elements, unnesting
//! produces N output rows. Parent-level fields (msid, tags, metadata)
//! are broadcast (repeated) to each output row.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

/// Unnest an array column from a RecordBatch, producing a new RecordBatch
/// with one row per array element. Non-array columns are broadcast.
///
/// This handles the Avro pattern where a record contains an array
/// of nested records that should be flattened into rows.
pub fn unnest_array_column(
    batch: &RecordBatch,
    array_column_name: &str,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let array_col_idx = schema
        .index_of(array_column_name)
        .map_err(|_| anyhow::anyhow!("Column '{}' not found", array_column_name))?;

    let list_array = batch
        .column(array_col_idx)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| anyhow::anyhow!("Column '{}' is not a ListArray", array_column_name))?;

    // Calculate total output rows
    let total_rows: usize = (0..list_array.len())
        .map(|i| {
            if list_array.is_null(i) {
                0
            } else {
                list_array.value_length(i) as usize
            }
        })
        .sum();

    // Build broadcast indices: which input row does each output row come from?
    let mut broadcast_indices = Vec::with_capacity(total_rows);
    for i in 0..list_array.len() {
        if !list_array.is_null(i) {
            let len = list_array.value_length(i) as usize;
            for _ in 0..len {
                broadcast_indices.push(i as u32);
            }
        }
    }

    let indices = UInt32Array::from(broadcast_indices);

    // Build output columns
    let mut output_fields: Vec<Arc<Field>> = Vec::new();
    let mut output_arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::new();

    for (col_idx, field) in schema.fields().iter().enumerate() {
        if col_idx == array_col_idx {
            // Flatten the list array — take all values
            let values = list_array.values();
            output_fields.push(Arc::new(Field::new(
                field.name(),
                values.data_type().clone(),
                true,
            )));
            output_arrays.push(values.clone());
        } else {
            // Broadcast: use take() with the broadcast indices
            let broadcasted = arrow::compute::take(batch.column(col_idx), &indices, None)?;
            output_fields.push(field.clone()); // Arc<Field> refcount
            output_arrays.push(broadcasted);
        }
    }

    let output_schema = Schema::new(output_fields);
    Ok(RecordBatch::try_new(Arc::new(output_schema), output_arrays)?)
}

/// Repeat each row of a RecordBatch by a given count per row.
///
/// Used when unnesting happens outside the Arrow type system
/// (e.g., from JSON parsing where the array isn't an Arrow ListArray).
pub fn broadcast_batch(
    batch: &RecordBatch,
    repeat_counts: &[usize],
) -> Result<RecordBatch> {
    assert_eq!(batch.num_rows(), repeat_counts.len());

    let total_rows: usize = repeat_counts.iter().sum();
    let mut broadcast_indices = Vec::with_capacity(total_rows);

    for (row_idx, &count) in repeat_counts.iter().enumerate() {
        for _ in 0..count {
            broadcast_indices.push(row_idx as u32);
        }
    }

    let indices = UInt32Array::from(broadcast_indices);

    let output_arrays: Vec<Arc<dyn arrow::array::Array>> = batch
        .columns()
        .iter()
        .map(|col| arrow::compute::take(col.as_ref(), &indices, None).unwrap())
        .collect();

    Ok(RecordBatch::try_new(batch.schema(), output_arrays)?)
}
