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
use tracing::{debug, warn};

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
        self.extract_batch_with_stats(json_strings, broadcast_arrays, broadcast_schema)
            .map(|(batch, _)| batch)
    }

    /// Like [`extract_batch`](Self::extract_batch), but also returns how many
    /// input rows were skipped because their JSON failed to parse, so callers
    /// can surface the drops as a metric instead of losing them silently.
    pub fn extract_batch_with_stats(
        &self,
        json_strings: &[&str],
        broadcast_arrays: &[Arc<dyn arrow::array::Array>],
        broadcast_schema: &[Arc<Field>],
    ) -> Result<(RecordBatch, u64)> {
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
                    DataType::Boolean => {
                        if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
                            BroadcastColumn::Bool(a)
                        } else {
                            BroadcastColumn::Unknown
                        }
                    }
                    DataType::Float32 => {
                        if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
                            BroadcastColumn::F32(a)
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
        let mut parse_errors: u64 = 0;
        // Reusable buffer for simd_json in-place parsing (avoids per-row allocation)
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for (row_idx, json_str) in json_strings.iter().enumerate() {
            // Reuse buffer: resize and copy instead of new allocation per row
            json_buf.clear();
            json_buf.extend_from_slice(json_str.as_bytes());
            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(e) => {
                    parse_errors += 1;
                    // Warn once per batch; the caller counts every drop.
                    if parse_errors == 1 {
                        warn!(error = %e, row = row_idx, name = %self.name, "Failed to parse JSON, skipping row");
                    }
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

            // Extract array elements, or treat a single object as a one-element list
            let elements: &[simd_json::BorrowedValue] = if let Some(array) = current.as_array() {
                array.as_slice()
            } else if current.is_object() {
                std::slice::from_ref(current)
            } else {
                &[]
            };

            for element in elements {
                    // Extract each configured column from the element
                    for (col_idx, col_spec) in self.columns.iter().enumerate() {
                        let value = if col_spec.json_keys.first().map(|s| s.as_str()) == Some("$") {
                            navigate_json(&parsed, &col_spec.json_keys[1..])
                        } else {
                            navigate_json(element, &col_spec.json_keys)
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
            .map(|batch| (batch, parse_errors))
    }
}

/// Navigate a JSON value by a sequence of path tokens.
///
/// Tokens are produced by `tokenize_column_path` and may be:
/// - `"fieldName"` — object key lookup
/// - `"[n]"` — array index lookup (e.g. `"[0]"`)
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

/// Tokenize a column path into `navigate_json`-compatible tokens.
///
/// Splits on `.` and `[n]` brackets so array indices become separate `"[n]"` tokens:
///   "$.mac"                          → ["$", "mac"]
///   "$.stats.items[0].value"         → ["$", "stats", "items", "[0]", "value"]
///   "$[0]"                           → ["$", "[0]"]
/// A bracket-quoted segment, `["..."]` or `['...']`, is ONE key taken verbatim, so a key
/// that itself contains dots (or other path characters) can be addressed:
///   "$[\"access_network.name\"]"      → ["$", "access_network.name"]
///   "$.a['b.c'].d"                   → ["$", "a", "b.c", "d"]
/// A quote not closed by `]` is not a quoted segment and falls back to the plain rule.
/// Paths without brackets tokenize exactly like `split('.')`.
fn tokenize_column_path(path: &str) -> Vec<String> {
    let chars: Vec<char> = path.chars().collect();
    let mut tokens: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '.' => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                i += 1;
            }
            '[' => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
                if let Some(&quote) = chars.get(i + 1).filter(|c| **c == '"' || **c == '\'') {
                    let close = (i + 2..chars.len())
                        .find(|&j| chars[j] == quote && chars.get(j + 1) == Some(&']'));
                    if let Some(end) = close {
                        tokens.push(chars[i + 2..end].iter().collect());
                        i = end + 2;
                        continue;
                    }
                }
                current.push('[');
                i += 1;
            }
            c => {
                current.push(c);
                i += 1;
            }
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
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
            // Scalar strings pass through borrowed; complex values (arrays, objects)
            // are re-serialized so downstream stages (e.g. a second json_unnest) can
            // walk them. Mirrors avro_decoder::avro_value_to_json for nested records.
            if let Some(s) = v.as_str() {
                if let TypedBuilder::Utf8(b) = builder { b.append_value(s); }
            } else if v.is_null() {
                if let TypedBuilder::Utf8(b) = builder { b.append_null(); }
            } else {
                // simd_json 0.14's Display impl for Array/Object is `{:?}` (Debug),
                // not JSON. `encode()` (Writable trait, via simd_json::prelude) is
                // the JSON serializer.
                let json = v.encode();
                if let TypedBuilder::Utf8(b) = builder { b.append_value(&json); }
            }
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
    Bool(&'a BooleanArray),
    F32(&'a Float32Array),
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
        BroadcastColumn::Bool(arr) => {
            if let TypedBuilder::Boolean(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::F32(arr) => {
            if let TypedBuilder::Float32(b) = builder {
                if arr.is_null(idx) { b.append_null(); }
                else { b.append_value(arr.value(idx)); }
            }
        }
        BroadcastColumn::Unknown => {
            // Unrecognized type: append a null so all builders advance in
            // lockstep. Without this, broadcast_builders fall behind the
            // extracted-column builders and RecordBatch::try_new fails with
            // "all columns in a record batch must have the same length".
            match builder {
                TypedBuilder::Boolean(b) => b.append_null(),
                TypedBuilder::Int32(b) => b.append_null(),
                TypedBuilder::Int64(b) => b.append_null(),
                TypedBuilder::Float32(b) => b.append_null(),
                TypedBuilder::Float64(b) => b.append_null(),
                TypedBuilder::Utf8(b) => b.append_null(),
                TypedBuilder::TimestampSecond(b) => b.append_null(),
                TypedBuilder::TimestampMillisecond(b) => b.append_null(),
            }
        }
    }
}

/// Parse a JSONPath-like expression into path segments.
/// "$.stats.rlQs" → ["stats", "rlQs"]
/// "$" or ""    → []  (navigate to the root — used when the source column
///                     already holds the array directly, e.g. after a
///                     first-level unnest extracted a nested array column.)
fn parse_json_path(path: &str) -> Vec<String> {
    let trimmed = path.trim_start_matches("$.").trim_start_matches('$');
    if trimmed.is_empty() {
        return Vec::new();
    }
    trimmed.split('.').map(|s| s.to_string()).collect()
}

/// Convert type string from YAML to Arrow DataType.
fn type_str_to_arrow(t: &str) -> DataType {
    match t {
        "i32" | "int" | "int32" => DataType::Int32,
        "i64" | "long" | "bigint" | "int64" => DataType::Int64,
        "f32" | "float" | "float32" => DataType::Float32,
        "f64" | "double" | "float64" => DataType::Float64,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(path: &str) -> Vec<String> {
        tokenize_column_path(path)
    }

    #[test]
    fn tokenize_plain_dotted_paths_match_split_on_dot() {
        for path in ["$.a.b.c", "a.b", "a", "$", "latencyStats.totalLatencyMs"] {
            let expected: Vec<String> = path.split('.').map(|s| s.to_string()).collect();
            assert_eq!(tokens(path), expected, "path {path}");
        }
    }

    #[test]
    fn tokenize_array_indices_become_separate_tokens() {
        assert_eq!(tokens("$.stats.items[0].value"), ["$", "stats", "items", "[0]", "value"]);
        assert_eq!(tokens("$[0]"), ["$", "[0]"]);
        assert_eq!(tokens("$.a[1][2]"), ["$", "a", "[1]", "[2]"]);
    }

    #[test]
    fn tokenize_bracket_quoted_keys_are_single_tokens() {
        assert_eq!(tokens(r#"$["access_network.name"]"#), ["$", "access_network.name"]);
        assert_eq!(tokens("$['node_cfg.ip.mgt.address']"), ["$", "node_cfg.ip.mgt.address"]);
        assert_eq!(tokens(r#"$.a["b.c"].d"#), ["$", "a", "b.c", "d"]);
        assert_eq!(tokens(r#"$["fl-downlink-polarization"]"#), ["$", "fl-downlink-polarization"]);
        // a quoted key followed by an index
        assert_eq!(tokens(r#"$["x.y"][0]"#), ["$", "x.y", "[0]"]);
        // unclosed quote is not a quoted segment: plain rule applies
        assert_eq!(tokens(r#"$["a.b"#), ["$", r#"["a"#, r#"b"#]);
    }

    #[test]
    fn extract_resolves_dotted_object_keys() {
        let json = r#"{"access_network.name":"Net_A","pipe_info.fl_pipe_id":"50568",
                       "beam_cfg.dl-polarization":"RHCP","nested":{"k.d":"v"}}"#;
        let plan = JsonExtractPlan::compile(
            "t",
            "res",
            "$",
            &[
                spec(r#"$["access_network.name"]"#, "an", "string"),
                spec(r#"$["pipe_info.fl_pipe_id"]"#, "fl", "string"),
                spec(r#"$["beam_cfg.dl-polarization"]"#, "pol", "string"),
                spec(r#"$.nested["k.d"]"#, "nested", "string"),
                spec(r#"$["missing.key"]"#, "missing", "string"),
            ],
        );
        let batch = plan.extract_batch(&[json], &[], &[]).unwrap();
        let col = |n: &str| batch.column_by_name(n).unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(col("an").value(0), "Net_A");
        assert_eq!(col("fl").value(0), "50568");
        assert_eq!(col("pol").value(0), "RHCP");
        assert_eq!(col("nested").value(0), "v");
        assert!(col("missing").is_null(0));
    }

    fn spec(path: &str, output: &str, ty: &str) -> JsonColumnSpec {
        JsonColumnSpec { path: path.into(), output: output.into(), field_type: ty.into() }
    }

    #[test]
    fn extract_resolves_array_index_in_column_path() {
        let json = r#"{"data":{"stats":{
            "macStats":{"txPower":-239},
            "devParams":{"stats":[{"rfPower":313},{"other":1}]}
        }}}"#;
        let plan = JsonExtractPlan::compile(
            "t",
            "data",
            "$",
            &[
                spec("$.data.stats.macStats.txPower", "tx", "i32"),
                spec("$.data.stats.devParams.stats[0].rfPower", "rf", "i32"),
                // element exists but lacks the key
                spec("$.data.stats.devParams.stats[1].rfPower", "rf_missing_key", "i32"),
                // index out of range
                spec("$.data.stats.devParams.stats[5].rfPower", "rf_out_of_range", "i32"),
            ],
        );
        let batch = plan.extract_batch(&[json], &[], &[]).unwrap();
        assert_eq!(batch.num_rows(), 1);
        let col = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
        };
        assert_eq!(col("tx").value(0), -239);
        assert_eq!(col("rf").value(0), 313);
        assert!(col("rf_missing_key").is_null(0));
        assert!(col("rf_out_of_range").is_null(0));
    }

    #[test]
    fn integers_wider_than_u64_do_not_drop_the_row() {
        // 2^64 (one past u64::MAX): what some producers emit for a u64
        // "all bits set" sentinel after round-tripping it through a double.
        // The wide value sits in a field we do not extract; the row must survive.
        let json = r#"{"a":18446744073709552000,"b":{"keep":42}}"#;
        let plan = JsonExtractPlan::compile("t", "data", "$", &[spec("$.b.keep", "keep", "i32")]);
        let (batch, parse_errors) = plan.extract_batch_with_stats(&[json, "not json"], &[], &[]).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(parse_errors, 1);
        let keep = batch.column_by_name("keep").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(keep.value(0), 42);
    }

    #[test]
    fn index_on_non_array_yields_null() {
        let json = r#"{"data":{"stats":{"devParams":{"stats":{"rfPower":7}}}}}"#;
        let plan = JsonExtractPlan::compile(
            "t",
            "data",
            "$",
            &[spec("$.data.stats.devParams.stats[0].rfPower", "rf", "i32")],
        );
        let batch = plan.extract_batch(&[json], &[], &[]).unwrap();
        let rf = batch.column_by_name("rf").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
        assert!(rf.is_null(0));
    }
}
