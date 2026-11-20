//! `array_project` stage — projects fields from an Arrow `List<Utf8>` column
//! (where each element is a JSON-encoded record) into parallel `List<scalar>` columns.
//!
//! The FlexStream Avro decoder serializes Avro `Array<Record>` as `List<Utf8>` where
//! each element is a JSON object string. This stage extracts named fields from those
//! JSON objects into typed parallel arrays.
//!
//! Example (SRM FL LREBMetricsList):
//!   Input:  `lreb_metrics: List<Utf8>` — each element: `{"RebId":5022,"SINR":-3.2,...}`
//!   Output: `reb_ids: List<Int32>`, `reb_sinrs: List<Float64>`, ...
//!
//! `reb_ids[row][i]` corresponds to `reb_sinrs[row][i]` — same offsets.

use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{
    Array, ArrayRef, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    ListArray, ListBuilder, StringArray, StringBuilder,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// One field to extract from each JSON element of the source List<Utf8> column.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArrayProjectField {
    /// JSON key name inside each record (e.g. "RebId", "SINR").
    pub field: String,
    /// Output column name in the batch (e.g. "reb_ids", "reb_sinrs").
    pub output: String,
    /// Arrow scalar element type: "i32", "i64", "f32", "f64", "string", "bool".
    #[serde(rename = "type")]
    pub field_type: String,
}

pub struct ArrayProjectStage {
    pub source: String,
    pub fields: Vec<ArrayProjectField>,
}

#[async_trait]
impl Stage for ArrayProjectStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let output = project(&input, &self.source, &self.fields)?;
        Ok(vec![output])
    }

    fn name(&self) -> &str { "array_project" }
}

fn project(
    input: &StageBatch,
    source: &str,
    fields: &[ArrayProjectField],
) -> Result<StageBatch> {
    let rb = &input.batch;

    let src_idx = rb.schema().index_of(source)
        .with_context(|| format!(
            "array_project: source column '{}' not found (columns: {:?})",
            source,
            rb.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
        ))?;

    let list_arr = rb.column(src_idx).as_any().downcast_ref::<ListArray>()
        .with_context(|| format!(
            "array_project: source '{}' has type {:?}, expected List<Utf8>",
            source, rb.column(src_idx).data_type()
        ))?;

    let str_values = list_arr.values().as_any().downcast_ref::<StringArray>()
        .with_context(|| format!(
            "array_project: List values for '{}' are type {:?}, expected Utf8",
            source, list_arr.values().data_type()
        ))?;

    let num_rows = rb.num_rows();

    // Build one projected List<scalar> column per field.
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(fields.len());

    for proj in fields {
        let col = build_projected_list(list_arr, str_values, num_rows, proj)?;

        debug!(
            source = %source,
            field = %proj.field,
            output = %proj.output,
            element_type = %proj.field_type,
            "array_project: projected field"
        );

        new_fields.push(Arc::new(Field::new(&proj.output, col.data_type().clone(), true)));
        new_cols.push(col);
    }

    // Append projected columns to the existing batch.
    let mut all_fields: Vec<Arc<Field>> = rb.schema().fields().iter().cloned().collect();
    let mut all_cols: Vec<ArrayRef> = rb.columns().to_vec();
    all_fields.extend(new_fields);
    all_cols.extend(new_cols);

    let new_schema = Arc::new(Schema::new(all_fields));
    let new_rb = RecordBatch::try_new(new_schema, all_cols)
        .context("array_project: failed to construct output RecordBatch")?;

    Ok(StageBatch::new(new_rb, input.epoch))
}

/// Build a single `List<scalar>` column by extracting `proj.field` from each JSON element.
fn build_projected_list(
    list_arr: &ListArray,
    str_values: &StringArray,
    num_rows: usize,
    proj: &ArrayProjectField,
) -> Result<ArrayRef> {
    match proj.field_type.as_str() {
        "i32" => {
            let mut builder = ListBuilder::new(Int32Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) {
                    builder.append_null();
                    continue;
                }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let values = builder.values();
                for i in start..end {
                    let v = if str_values.is_null(i) { None } else { extract_i32(str_values.value(i), &proj.field) };
                    values.append_value(v.unwrap_or(0));
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "i64" => {
            let mut builder = ListBuilder::new(Int64Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) {
                    builder.append_null();
                    continue;
                }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let values = builder.values();
                for i in start..end {
                    let v = if str_values.is_null(i) { None } else { extract_i64(str_values.value(i), &proj.field) };
                    values.append_value(v.unwrap_or(0));
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "f32" => {
            let mut builder = ListBuilder::new(Float32Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) {
                    builder.append_null();
                    continue;
                }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let values = builder.values();
                for i in start..end {
                    let v = if str_values.is_null(i) { None } else { extract_f64(str_values.value(i), &proj.field).map(|x| x as f32) };
                    values.append_value(v.unwrap_or(0.0));
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "f64" => {
            let mut builder = ListBuilder::new(Float64Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) {
                    builder.append_null();
                    continue;
                }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let values = builder.values();
                for i in start..end {
                    let v = if str_values.is_null(i) { None } else { extract_f64(str_values.value(i), &proj.field) };
                    values.append_value(v.unwrap_or(0.0));
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "bool" => {
            let mut builder = ListBuilder::new(BooleanBuilder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) {
                    builder.append_null();
                    continue;
                }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let values = builder.values();
                for i in start..end {
                    let v = if str_values.is_null(i) { None } else { extract_bool(str_values.value(i), &proj.field) };
                    values.append_value(v.unwrap_or(false));
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "string" | _ => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) {
                    builder.append_null();
                    continue;
                }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let values = builder.values();
                for i in start..end {
                    if str_values.is_null(i) {
                        values.append_null();
                    } else {
                        let v = extract_str(str_values.value(i), &proj.field);
                        match v {
                            Some(s) => values.append_value(s),
                            None => values.append_null(),
                        }
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}

// ── JSON field extractors ──────────────────────────────────────────────────
// Use serde_json::from_str to parse and index into the JSON object.
// These are called per-element (one JSON string per REB entry), so they must be fast.
// REB lists are short (1-3 elements) so allocation per element is acceptable.

fn parse_json(s: &str) -> Option<serde_json::Value> {
    serde_json::from_str(s).ok()
}

fn extract_i32(s: &str, field: &str) -> Option<i32> {
    parse_json(s)?.get(field)?.as_i64().map(|v| v as i32)
}

fn extract_i64(s: &str, field: &str) -> Option<i64> {
    parse_json(s)?.get(field)?.as_i64()
}

fn extract_f64(s: &str, field: &str) -> Option<f64> {
    parse_json(s)?.get(field)?.as_f64()
}

fn extract_bool(s: &str, field: &str) -> Option<bool> {
    parse_json(s)?.get(field)?.as_bool()
}

fn extract_str(s: &str, field: &str) -> Option<String> {
    parse_json(s)?.get(field)?.as_str().map(|v| v.to_string())
}
