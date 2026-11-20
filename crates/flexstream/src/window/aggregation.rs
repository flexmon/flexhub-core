//! Arrow-native window aggregation functions.
//!
//! Operates directly on Arrow RecordBatches using the arrow::compute kernels
//! for SUM, AVG, MIN, MAX, COUNT.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::debug;

use crate::config::pipeline::AggregationSpec;
use crate::window::tumbling::ClosedWindow;

/// Aggregate a closed window's batches by group_by keys.
///
/// This is the core Level 2 operation: GROUP BY + SUM/AVG/COUNT over
/// Arrow RecordBatches from a tumbling window.
pub fn aggregate_window(
    window: &ClosedWindow,
    group_by: &[String],
    aggregations: &[AggregationSpec],
) -> Result<RecordBatch> {
    // Concatenate all batches in the window
    if window.batches.is_empty() {
        anyhow::bail!("Empty window, no batches to aggregate");
    }

    let schema = window.batches[0].schema();

    // Concat all batches into one
    let merged = arrow::compute::concat_batches(&schema, &window.batches)?;

    debug!(
        rows = merged.num_rows(),
        window_start = window.window_start,
        window_end = window.window_end,
        "Aggregating window"
    );

    // Build group keys → row indices
    let groups = build_groups(&merged, group_by)?;

    // For each group, compute aggregations
    let num_groups = groups.len();

    // Output builders for group-by columns
    let mut group_builders: Vec<Box<dyn ArrayBuilder>> = group_by
        .iter()
        .map(|name| {
            let col_idx = schema.index_of(name).unwrap();
            make_builder_for_type(merged.column(col_idx).data_type(), num_groups)
        })
        .collect();

    // Output builders for aggregation columns
    let mut agg_builders: Vec<Float64Builder> = aggregations
        .iter()
        .map(|_| Float64Builder::with_capacity(num_groups))
        .collect();

    // Window time columns
    let mut win_start_builder = Int64Builder::with_capacity(num_groups);
    let mut win_end_builder = Int64Builder::with_capacity(num_groups);

    for (_group_key, row_indices) in &groups {
        // Append group-by values (take from first row in group)
        let first_row = row_indices[0];
        for (gi, name) in group_by.iter().enumerate() {
            let col_idx = schema.index_of(name).unwrap();
            copy_value_to_builder(
                merged.column(col_idx).as_ref(),
                first_row,
                group_builders[gi].as_mut(),
            );
        }

        // Compute each aggregation over the group's rows
        for (ai, agg) in aggregations.iter().enumerate() {
            let value = compute_aggregation(&merged, &agg.column, &agg.function, row_indices)?;
            agg_builders[ai].append_value(value);
        }

        // Window timestamps
        win_start_builder.append_value(window.window_start);
        win_end_builder.append_value(window.window_end);
    }

    // Build output schema and arrays
    let mut fields: Vec<Field> = Vec::new();
    let mut arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::new();

    // Group-by columns
    for (gi, name) in group_by.iter().enumerate() {
        let col_idx = schema.index_of(name).unwrap();
        fields.push(Field::new(name, merged.column(col_idx).data_type().clone(), true));
        arrays.push(group_builders[gi].finish());
    }

    // Aggregation columns
    for (ai, agg) in aggregations.iter().enumerate() {
        let output_name = agg.output.as_deref().unwrap_or(&agg.column);
        fields.push(Field::new(output_name, DataType::Float64, true));
        arrays.push(Arc::new(agg_builders[ai].finish()));
    }

    // Window columns
    fields.push(Field::new("win_start", DataType::Int64, true));
    arrays.push(Arc::new(win_start_builder.finish()));
    fields.push(Field::new("win_end", DataType::Int64, true));
    arrays.push(Arc::new(win_end_builder.finish()));

    let output_schema = Schema::new(fields);
    Ok(RecordBatch::try_new(Arc::new(output_schema), arrays)?)
}

/// Build a map of group key → row indices.
fn build_groups(
    batch: &RecordBatch,
    group_by: &[String],
) -> Result<Vec<(String, Vec<usize>)>> {
    let schema = batch.schema();
    let group_col_indices: Vec<usize> = group_by
        .iter()
        .map(|name| schema.index_of(name).unwrap())
        .collect();

    let mut groups: HashMap<String, Vec<usize>> = HashMap::new();

    for row_idx in 0..batch.num_rows() {
        let key = group_col_indices
            .iter()
            .map(|&col_idx| value_to_string(batch.column(col_idx).as_ref(), row_idx))
            .collect::<Vec<_>>()
            .join("\x00");

        groups.entry(key).or_default().push(row_idx);
    }

    // Stable ordering
    let mut result: Vec<(String, Vec<usize>)> = groups.into_iter().collect();
    result.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(result)
}

/// Compute a single aggregation over a set of row indices.
fn compute_aggregation(
    batch: &RecordBatch,
    column: &str,
    function: &str,
    row_indices: &[usize],
) -> Result<f64> {
    let schema = batch.schema();
    let col_idx = schema.index_of(column)
        .map_err(|_| anyhow::anyhow!("Aggregation column '{}' not found", column))?;
    let col = batch.column(col_idx);

    match function {
        "sum" => {
            let mut sum: f64 = 0.0;
            for &idx in row_indices {
                sum += get_f64(col.as_ref(), idx);
            }
            Ok(sum)
        }
        "avg" => {
            let mut sum: f64 = 0.0;
            let mut count = 0;
            for &idx in row_indices {
                if !col.is_null(idx) {
                    sum += get_f64(col.as_ref(), idx);
                    count += 1;
                }
            }
            Ok(if count > 0 { sum / count as f64 } else { 0.0 })
        }
        "count" => Ok(row_indices.len() as f64),
        "min" => {
            let mut min = f64::MAX;
            for &idx in row_indices {
                let v = get_f64(col.as_ref(), idx);
                if v < min {
                    min = v;
                }
            }
            Ok(min)
        }
        "max" => {
            let mut max = f64::MIN;
            for &idx in row_indices {
                let v = get_f64(col.as_ref(), idx);
                if v > max {
                    max = v;
                }
            }
            Ok(max)
        }
        "expr" => {
            // Custom expression — just compute SUM for now
            let mut sum: f64 = 0.0;
            for &idx in row_indices {
                sum += get_f64(col.as_ref(), idx);
            }
            Ok(sum)
        }
        _ => Ok(0.0),
    }
}

fn get_f64(col: &dyn arrow::array::Array, idx: usize) -> f64 {
    if col.is_null(idx) {
        return 0.0;
    }
    if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        arr.value(idx) as f64
    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        arr.value(idx) as f64
    } else if let Some(arr) = col.as_any().downcast_ref::<Float32Array>() {
        arr.value(idx) as f64
    } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        arr.value(idx)
    } else {
        0.0
    }
}

fn value_to_string(col: &dyn arrow::array::Array, idx: usize) -> String {
    if col.is_null(idx) {
        return String::new();
    }
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        arr.value(idx).to_string()
    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        arr.value(idx).to_string()
    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        arr.value(idx).to_string()
    } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        arr.value(idx).to_string()
    } else {
        String::new()
    }
}

fn copy_value_to_builder(col: &dyn arrow::array::Array, idx: usize, builder: &mut dyn ArrayBuilder) {
    if col.is_null(idx) {
        if let Some(b) = builder.as_any_mut().downcast_mut::<StringBuilder>() {
            b.append_null();
        } else if let Some(b) = builder.as_any_mut().downcast_mut::<Int32Builder>() {
            b.append_null();
        } else if let Some(b) = builder.as_any_mut().downcast_mut::<Int64Builder>() {
            b.append_null();
        } else if let Some(b) = builder.as_any_mut().downcast_mut::<Float64Builder>() {
            b.append_null();
        }
        return;
    }
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_value(arr.value(idx));
    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        builder.as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(arr.value(idx));
    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        builder.as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(arr.value(idx));
    } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        builder.as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_value(arr.value(idx));
    }
}

fn make_builder_for_type(dt: &DataType, capacity: usize) -> Box<dyn ArrayBuilder> {
    match dt {
        DataType::Utf8 => Box::new(StringBuilder::with_capacity(capacity, capacity * 32)),
        DataType::Int32 => Box::new(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => Box::new(Int64Builder::with_capacity(capacity)),
        DataType::Float64 => Box::new(Float64Builder::with_capacity(capacity)),
        _ => Box::new(StringBuilder::with_capacity(capacity, capacity * 32)),
    }
}
