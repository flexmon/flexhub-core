//! JSON blob flattener using simd-json.
//!
//! Handles the statpush_mmlb pattern: a JSON string field containing
//! nested arrays (rlQs[], flQs[]) that need to be extracted into
//! typed Arrow columns.

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use simd_json::prelude::*;
use std::sync::Arc;
use tracing::debug;
use serde_json;

use crate::config::pipeline::JsonColumnSpec;

/// Compiled JSON extraction specification for a single unnest table.
#[derive(Debug, Clone)]
pub struct JsonExtractPlan {
    pub name: String,
    pub source_field: String,
    pub array_path: Vec<String>, // e.g., ["stats", "rlQs"] from "$.stats.rlQs"
    pub columns: Vec<CompiledJsonColumn>,
}

#[derive(Debug, Clone)]
pub struct CompiledJsonColumn {
    pub json_keys: Vec<String>, // path segments, e.g., ["latencyStats", "totalLatencyMs"]
    pub output_name: String,
    pub target_type: DataType,
}

impl JsonExtractPlan {
    /// Compile from YAML config.
    pub fn compile(
        name: &str,
        source_field: &str,
        array_path: &str,
        columns: &[JsonColumnSpec],
    ) -> Self {
        let path_segments = parse_json_path(array_path);
        let compiled_columns = columns
            .iter()
            .map(|c| CompiledJsonColumn {
                json_keys: tokenize_column_path(&c.path),
                output_name: c.output.clone(),
                target_type: type_str_to_arrow(&c.field_type),
            })
            .collect();

        Self {
            name: name.to_string(),
            source_field: source_field.to_string(),
            array_path: path_segments,
            columns: compiled_columns,
        }
    }

    /// Build the Arrow schema for this unnest table's output.
    pub fn output_schema(&self) -> Schema {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| Field::new(&c.output_name, c.target_type.clone(), true))
            .collect();
        Schema::new(fields)
    }

    /// Extract JSON arrays from a batch of JSON strings, producing Arrow RecordBatches.
    ///
    /// For each input row, navigates to the array path and extracts all elements,
    /// producing N output rows per input row (array unnest / row multiplication).
    ///
    /// Performance: broadcast column types are pre-resolved ONCE outside the row
    /// loop — no `as_any().downcast_ref()` per-cell in the hot path.
    pub fn extract_batch(
        &self,
        json_strings: &[&str],
        broadcast_arrays: &[Arc<dyn arrow::array::Array>],
        broadcast_schema: &[Arc<Field>],
    ) -> Result<RecordBatch> {
        let schema = self.output_schema();
        let _num_cols = self.columns.len();

        // Pre-allocate builders
        let mut builders: Vec<TypedBuilder> = self
            .columns
            .iter()
            .map(|c| make_typed_builder(&c.target_type, 1024))
            .collect();

        // Pre-resolve broadcast column types ONCE (eliminates per-cell downcast)
        let broadcast_resolved: Vec<BroadcastColumn> = broadcast_arrays.iter().enumerate()
            .map(|(i, arr)| {
                let dt = broadcast_schema[i].data_type();
                match dt {
                    DataType::Utf8 => {
                        if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                            BroadcastColumn::Str(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Dictionary(_, _) => {
                        if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt16Type>>() {
                            BroadcastColumn::Dict16(a)
                        } else if let Some(a) = arr.as_any().downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>() {
                            BroadcastColumn::Dict32(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Int32 => {
                        if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
                            BroadcastColumn::I32(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Int64 => {
                        if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
                            BroadcastColumn::I64(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Float64 => {
                        if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
                            BroadcastColumn::F64(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => {
                        if let Some(a) = arr.as_any().downcast_ref::<TimestampSecondArray>() {
                            BroadcastColumn::TsSec(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => {
                        if let Some(a) = arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
                            BroadcastColumn::TsMs(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    _ => {
                        if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
                            BroadcastColumn::Str(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                }
            })
            .collect();

        // Broadcast column builders (for fields from the parent record)
        let mut broadcast_builders: Vec<TypedBuilder> = broadcast_schema
            .iter()
            .map(|f| make_typed_builder(f.data_type(), 1024))
            .collect();

        let mut total_rows = 0;
        // Reusable buffer for simd_json in-place parsing (avoids per-row allocation)
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for (row_idx, json_str) in json_strings.iter().enumerate() {
            // Reuse buffer: resize and copy instead of new allocation per row
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());
            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    debug!(error = %e, row = row_idx, src = &json_str[..json_str.len().min(80)], "Failed to parse JSON, skipping row");
                    continue;
                }
            };

            // Navigate to the array path
            let mut current = &parsed;
            for key in &self.array_path {
                match current.get(key.as_str()) {
                    Some(v) => current = v,
                    None => {
                        debug!(path = ?self.array_path, row = row_idx, "JSON path not found");
                        break;
                    }
                }
            }

            // Extract array elements
            if let Some(array) = current.as_array() {
                for element in array {
                    // Extract each configured column from the element.
                    // "$"-prefixed paths navigate from the current array element.
                    // Unprefixed paths navigate from the document root (parsed JSON),
                    // useful for top-level scalar fields like "version" or "data.videoStreaming.version".
                    for (col_idx, col_spec) in self.columns.iter().enumerate() {
                        let value = if col_spec.json_keys.first().map(|s| s.as_str()) == Some("$") {
                            navigate_json(element, &col_spec.json_keys[1..])
                        } else {
                            navigate_json(&parsed, &col_spec.json_keys)
                        };
                        append_json_value_to_builder(
                            value,
                            &col_spec.target_type,
                            &mut builders[col_idx],
                        );
                    }

                    // Broadcast parent columns using pre-resolved types (no per-cell downcast)
                    for (bc_idx, resolved) in broadcast_resolved.iter().enumerate() {
                        if row_idx < broadcast_arrays[bc_idx].len() {
                            copy_resolved_value(
                                resolved,
                                row_idx,
                                &mut broadcast_builders[bc_idx],
                            );
                        }
                    }

                    total_rows += 1;
                }
            }
        }

        debug!(
            name = %self.name,
            input_rows = json_strings.len(),
            output_rows = total_rows,
            "JSON unnest complete"
        );

        // Build the output: broadcast columns + extracted columns
        let mut all_fields: Vec<Arc<Field>> = broadcast_schema.iter().map(|f| {
            if matches!(f.data_type(), DataType::Dictionary(_, _)) {
                Arc::new(Field::new(f.name(), DataType::Utf8, f.is_nullable()))
            } else {
                f.clone() // Arc<Field> refcount
            }
        }).collect();
        all_fields.extend(schema.fields().iter().map(|f| f.clone())); // Arc<Field> refcounts

        let mut all_arrays: Vec<Arc<dyn arrow::array::Array>> = broadcast_builders
            .iter_mut()
            .map(|b| b.finish())
            .collect();
        all_arrays.extend(builders.iter_mut().map(|b| b.finish()));

        let combined_schema = Schema::new(all_fields);
        RecordBatch::try_new(Arc::new(combined_schema), all_arrays)
            .context("Failed to create RecordBatch from JSON extract")
    }
}

/// Navigate a JSON value by a sequence of path tokens.
///
/// Tokens are produced by `tokenize_column_path` and may be:
/// - `"fieldName"` — object key lookup
/// - `"[n]"` — array index lookup (e.g. `"[0]"`, `"[1]"`)
fn navigate_json<'a>(
    value: &'a simd_json::BorrowedValue<'a>,
    keys: &[String],
) -> Option<&'a simd_json::BorrowedValue<'a>> {
    let mut current = value;
    for key in keys {
        if let Some(idx_str) = key.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            let idx: usize = idx_str.parse().ok()?;
            current = current.as_array().and_then(|a| a.get(idx))?;
        } else {
            current = current.get(key.as_str())?;
        }
    }
    Some(current)
}

/// Append a JSON value to a typed Arrow builder.
fn append_json_value_to_builder(
    value: Option<&simd_json::BorrowedValue>,
    dt: &DataType,
    builder: &mut TypedBuilder,
) {
    match (value, dt) {
        (Some(v), DataType::Int32) => {
            let val = v.as_i64().unwrap_or(0) as i32;
            if let TypedBuilder::Int32(b) = builder { b.append_value(val); }
        }
        (Some(v), DataType::Int64) => {
            let val = v.as_i64().unwrap_or(0);
            if let TypedBuilder::Int64(b) = builder { b.append_value(val); }
        }
        (Some(v), DataType::Float64) => {
            let val = v.as_f64().unwrap_or(0.0);
            if let TypedBuilder::Float64(b) = builder { b.append_value(val); }
        }
        (Some(v), DataType::Boolean) => {
            let val = v.as_bool().unwrap_or_else(|| v.as_i64().map(|n| n != 0).unwrap_or(false));
            if let TypedBuilder::Boolean(b) = builder { b.append_value(val); }
        }
        (Some(v), DataType::Utf8) => {
            // Use as_str() for JSON strings; fall back to serde_json serialization for arrays/objects
            // so that paths like "$.results[0].DSCP" capture [[0,351]] as "[[0,351]]".
            // NOTE: simd_json's Display impl produces Rust enum Debug format, not JSON — must use serde_json.
            let owned;
            let val = if let Some(s) = v.as_str() {
                s
            } else {
                owned = serde_json::to_string(v).unwrap_or_default();
                owned.as_str()
            };
            if let TypedBuilder::Utf8(b) = builder { b.append_value(val); }
        }
        (Some(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _)) => {
            let val = v.as_i64().unwrap_or(0);
            if let TypedBuilder::TimestampSecond(b) = builder { b.append_value(val); }
        }
        (Some(v), DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _)) => {
            let val = v.as_i64().unwrap_or(0);
            if let TypedBuilder::TimestampMillisecond(b) = builder { b.append_value(val); }
        }
        (None, DataType::Int32) => {
            if let TypedBuilder::Int32(b) = builder { b.append_null(); }
        }
        (None, DataType::Int64) => {
            if let TypedBuilder::Int64(b) = builder { b.append_null(); }
        }
        (None, DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _)) => {
            if let TypedBuilder::TimestampSecond(b) = builder { b.append_null(); }
        }
        (None, DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _)) => {
            if let TypedBuilder::TimestampMillisecond(b) = builder { b.append_null(); }
        }
        (None, DataType::Float64) => {
            if let TypedBuilder::Float64(b) = builder { b.append_null(); }
        }
        (None, DataType::Boolean) => {
            if let TypedBuilder::Boolean(b) = builder { b.append_null(); }
        }
        (None, DataType::Utf8) => {
            if let TypedBuilder::Utf8(b) = builder { b.append_null(); }
        }
        _ => {}
    }
}

/// Pre-resolved broadcast column type — eliminates per-cell `as_any().downcast_ref()`.
enum BroadcastColumn<'a> {
    Str(&'a StringArray),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    F64(&'a Float64Array),
    TsSec(&'a TimestampSecondArray),
    TsMs(&'a TimestampMillisecondArray),
    Dict16(&'a DictionaryArray<arrow::datatypes::UInt16Type>),
    Dict32(&'a DictionaryArray<arrow::datatypes::UInt32Type>),
    Unknown,
}

/// Copy a single value from a pre-resolved broadcast column to a builder.
#[inline(always)]
fn copy_resolved_value(
    resolved: &BroadcastColumn,
    idx: usize,
    builder: &mut TypedBuilder,
) {
    match resolved {
        BroadcastColumn::Str(arr) => {
            if let TypedBuilder::Utf8(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::Dict16(arr) => {
            if let TypedBuilder::Utf8(b) = builder {
                if arr.is_null(idx) || arr.keys().is_null(idx) {
                    b.append_null();
                } else {
                    let key = arr.keys().value(idx) as usize;
                    let val = arr.values().as_any().downcast_ref::<StringArray>().unwrap().value(key);
                    b.append_value(val);
                }
            }
        }
        BroadcastColumn::Dict32(arr) => {
            if let TypedBuilder::Utf8(b) = builder {
                if arr.is_null(idx) || arr.keys().is_null(idx) {
                    b.append_null();
                } else {
                    let key = arr.keys().value(idx) as usize;
                    let val = arr.values().as_any().downcast_ref::<StringArray>().unwrap().value(key);
                    b.append_value(val);
                }
            }
        }
        BroadcastColumn::I64(arr) => {
            if let TypedBuilder::Int64(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::I32(arr) => {
            if let TypedBuilder::Int32(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::F64(arr) => {
            if let TypedBuilder::Float64(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::TsSec(arr) => {
            if let TypedBuilder::TimestampSecond(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::TsMs(arr) => {
            if let TypedBuilder::TimestampMillisecond(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::Unknown => {}
    }
}

/// Parse a JSONPath-like expression into path segments for array_path navigation.
/// "$.stats.rlQs" → ["stats", "rlQs"]
fn parse_json_path(path: &str) -> Vec<String> {
    path.trim_start_matches("$.")
        .split('.')
        .map(|s| s.to_string())
        .collect()
}

/// Tokenize a column path into navigate_json-compatible tokens.
///
/// Splits on `.` and `[n]` brackets so that array indices become separate `"[n]"` tokens:
///   "$.mac"                  → ["$", "mac"]
///   "$.results[0].ts[0]"    → ["$", "results", "[0]", "ts", "[0]"]
///   "$[0]"                  → ["$", "[0]"]
fn tokenize_column_path(path: &str) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    let mut current = String::new();
    for ch in path.chars() {
        match ch {
            '.' => {
                if !current.is_empty() {
                    tokens.push(current.clone());
                    current.clear();
                }
            }
            '[' => {
                if !current.is_empty() {
                    tokens.push(current.clone());
                    current.clear();
                }
                current.push('[');
            }
            _ => current.push(ch),
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

/// Convert type string from YAML to Arrow DataType.
fn type_str_to_arrow(t: &str) -> DataType {
    match t {
        "i32" | "int" => DataType::Int32,
        "i64" | "long" | "bigint" => DataType::Int64,
        "f32" | "float" => DataType::Float32,
        "f64" | "double" => DataType::Float64,
        "bool" | "boolean" => DataType::Boolean,
        "string" | "str" => DataType::Utf8,
        "timestamp_s" => DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None),
        "timestamp_ms" => DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
        _ => DataType::Utf8,
    }
}

/// Pre-resolved builder variants bridging virtual dispatches for Arrow arrays
pub enum TypedBuilder {
    Boolean(BooleanBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Utf8(StringBuilder),
    TimestampSecond(TimestampSecondBuilder),
    TimestampMillisecond(TimestampMillisecondBuilder),
}

impl TypedBuilder {
    pub fn finish(&mut self) -> Arc<dyn arrow::array::Array> {
        match self {
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::TimestampSecond(b) => Arc::new(b.finish()),
            Self::TimestampMillisecond(b) => Arc::new(b.finish()),
        }
    }
}

/// Create a typed ArrayBuilder.
fn make_typed_builder(dt: &DataType, capacity: usize) -> TypedBuilder {
    match dt {
        DataType::Boolean => TypedBuilder::Boolean(BooleanBuilder::with_capacity(capacity)),
        DataType::Int32 => TypedBuilder::Int32(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => TypedBuilder::Int64(Int64Builder::with_capacity(capacity)),
        DataType::Float32 => TypedBuilder::Float32(Float32Builder::with_capacity(capacity)),
        DataType::Float64 => TypedBuilder::Float64(Float64Builder::with_capacity(capacity)),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => TypedBuilder::TimestampSecond(TimestampSecondBuilder::with_capacity(capacity)),
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => TypedBuilder::TimestampMillisecond(TimestampMillisecondBuilder::with_capacity(capacity)),
        DataType::Utf8 => TypedBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
        _ => TypedBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
    }
}