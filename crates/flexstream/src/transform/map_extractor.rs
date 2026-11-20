//! MAP<STRING, STRING> → typed Arrow column extraction.
//!
//! Handles MAP<STRING,STRING> fields (e.g., `tags`), extracting
//! specific keys into typed Arrow columns (e.g., beam_id → Int32).
//! Supports `null_sentinel`: values matching the sentinel (e.g., "none")
//! are treated as NULL, mirroring Flink CASE WHEN behavior.
//! Supports `format` operations per column (e.g., lowercase, strip_colons)
//! applied before type coercion.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field};

use std::collections::HashMap;
use std::sync::Arc;

use crate::config::pipeline::MapColumnSpec;

/// Compiled MAP extraction plan.
#[derive(Debug, Clone)]
pub struct MapExtractPlan {
    pub source_field: String,
    pub null_sentinel: Option<String>,
    pub columns: Vec<CompiledMapColumn>,
}

#[derive(Debug, Clone)]
pub struct CompiledMapColumn {
    pub key: String,
    pub output_name: String,
    pub target_type: DataType,
    pub format_ops: Vec<String>,
}

impl MapExtractPlan {
    /// Compile from YAML config.
    pub fn compile(source: &str, columns: &[MapColumnSpec], null_sentinel: Option<&str>) -> Self {
        Self {
            source_field: source.to_string(),
            null_sentinel: null_sentinel.map(|s| s.to_string()),
            columns: columns
                .iter()
                .map(|c| CompiledMapColumn {
                    key: c.key.clone(),
                    output_name: c.output.clone(),
                    target_type: type_str_to_arrow(&c.field_type),
                    format_ops: c.format.clone(),
                })
                .collect(),
        }
    }

    /// Output schema for the extracted MAP columns.
    pub fn output_schema(&self) -> Vec<Field> {
        self.columns
            .iter()
            .map(|c| Field::new(&c.output_name, c.target_type.clone(), true))
            .collect()
    }

    /// Extract MAP values from a batch of Avro MAP or JSON MAP values.
    ///
    /// `map_values` is a Vec of (key → value) HashMaps, one per input row.
    /// Uses a reusable format buffer to avoid per-value String allocations.
    pub fn extract_batch(
        &self,
        map_values: &[HashMap<String, String>],
    ) -> Result<Vec<Arc<dyn arrow::array::Array>>> {
        let num_rows = map_values.len();

        let mut builders: Vec<TypedBuilder> = self
            .columns
            .iter()
            .map(|c| TypedBuilder::new(&c.target_type, num_rows))
            .collect();

        // Reusable buffer for format_ops — avoids per-value String allocation
        let mut format_buf = String::with_capacity(128);

        for row_map in map_values {
            for (col_idx, col) in self.columns.iter().enumerate() {
                let value = row_map.get(&col.key);
                // Apply null sentinel: if value matches sentinel, treat as NULL
                let effective = match (&value, &self.null_sentinel) {
                    (Some(v), Some(sentinel)) if v.as_str() == sentinel.as_str() => None,
                    _ => value.map(|s| s.as_str()),
                };
                // Apply format operations before type coercion (zero-alloc via reusable buf)
                let formatted_ref = effective.map(|v| apply_format_ops(v, &col.format_ops, &mut format_buf));
                builders[col_idx].append(formatted_ref);
            }
        }

        Ok(builders.iter_mut().map(|b| b.finish()).collect())
    }
}

/// Apply formatting operations to a string value in-place using a reusable buffer.
/// Zero allocations for ASCII-safe operations (lowercase, strip_colons, etc.).
fn apply_format_ops<'a>(value: &'a str, ops: &[String], buf: &'a mut String) -> &'a str {
    if ops.is_empty() {
        return value;
    }
    buf.clear();
    buf.push_str(value);
    for op in ops {
        match op.as_str() {
            "lowercase" | "lower" => buf.make_ascii_lowercase(),
            "uppercase" | "upper" => buf.make_ascii_uppercase(),
            "strip_colons" => buf.retain(|c| c != ':'),
            "strip_dashes" => buf.retain(|c| c != '-'),
            "strip_spaces" => buf.retain(|c| c != ' '),
            "trim" => {
                let trimmed_start = buf.len() - buf.trim_start().len();
                let trimmed_end = buf.len() - buf.trim_end().len();
                buf.drain(buf.len() - trimmed_end..);
                buf.drain(..trimmed_start);
            }
            _ => {}
        }
    }
    buf.as_str()
}

enum TypedBuilder {
    Bool(BooleanBuilder),
    I32(Int32Builder),
    I64(Int64Builder),
    F64(Float64Builder),
    Utf8(StringBuilder),
    TimestampSecond(TimestampSecondBuilder),
    TimestampMillisecond(TimestampMillisecondBuilder),
}

impl TypedBuilder {
    fn new(dt: &DataType, capacity: usize) -> Self {
        match dt {
            DataType::Boolean => TypedBuilder::Bool(BooleanBuilder::with_capacity(capacity)),
            DataType::Int32 => TypedBuilder::I32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => TypedBuilder::I64(Int64Builder::with_capacity(capacity)),
            DataType::Float64 => TypedBuilder::F64(Float64Builder::with_capacity(capacity)),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => TypedBuilder::TimestampSecond(TimestampSecondBuilder::with_capacity(capacity)),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => TypedBuilder::TimestampMillisecond(TimestampMillisecondBuilder::with_capacity(capacity)),
            DataType::Utf8 => TypedBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
            _ => TypedBuilder::Utf8(StringBuilder::with_capacity(capacity, capacity * 32)),
        }
    }

    fn append(&mut self, value: Option<&str>) {
        match self {
            TypedBuilder::Bool(b) => {
                if let Some(v) = value {
                    b.append_value(v == "true" || v == "1");
                } else {
                    b.append_null();
                }
            }
            TypedBuilder::I32(b) => {
                if let Some(v) = value {
                    b.append_value(v.parse::<i32>().unwrap_or(0));
                } else {
                    b.append_null();
                }
            }
            TypedBuilder::I64(b) => {
                if let Some(v) = value {
                    b.append_value(v.parse::<i64>().unwrap_or(0));
                } else {
                    b.append_null();
                }
            }
            TypedBuilder::F64(b) => {
                if let Some(v) = value {
                    b.append_value(v.parse::<f64>().unwrap_or(0.0));
                } else {
                    b.append_null();
                }
            }
            TypedBuilder::Utf8(b) => {
                if let Some(v) = value {
                    b.append_value(v);
                } else {
                    b.append_null();
                }
            }
            TypedBuilder::TimestampSecond(b) => {
                if let Some(v) = value {
                    b.append_value(v.parse::<i64>().unwrap_or(0));
                } else {
                    b.append_null();
                }
            }
            TypedBuilder::TimestampMillisecond(b) => {
                if let Some(v) = value {
                    b.append_value(v.parse::<i64>().unwrap_or(0));
                } else {
                    b.append_null();
                }
            }
        }
    }

    fn finish(&mut self) -> Arc<dyn arrow::array::Array> {
        match self {
            TypedBuilder::Bool(b) => Arc::new(b.finish()),
            TypedBuilder::I32(b) => Arc::new(b.finish()),
            TypedBuilder::I64(b) => Arc::new(b.finish()),
            TypedBuilder::F64(b) => Arc::new(b.finish()),
            TypedBuilder::Utf8(b) => Arc::new(b.finish()),
            TypedBuilder::TimestampSecond(b) => Arc::new(b.finish()),
            TypedBuilder::TimestampMillisecond(b) => Arc::new(b.finish()),
        }
    }
}

fn type_str_to_arrow(t: &str) -> DataType {
    match t {
        "i32" | "int" => DataType::Int32,
        "i64" | "long" => DataType::Int64,
        "f64" | "double" => DataType::Float64,
        "bool" | "boolean" => DataType::Boolean,
        "string" | "str" => DataType::Utf8,
        "timestamp_s" => DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None),
        "timestamp_ms" => DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
        _ => DataType::Utf8,
    }
}
