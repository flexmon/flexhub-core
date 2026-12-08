//! `json_to_struct` stage — single-pass zero-copy JSON extraction into scalar,
//! nested `StructArray` (`STRUCT`), and `ListArray<StructArray>` (`ARRAY<STRUCT>`)
//! Arrow columns without row multiplication (1 input row → 1 output row).
//!
//! Designed for pipelines that materialize hierarchical JSON payloads into
//! BigQuery `STRUCT` and `REPEATED RECORD` columns (for example, a family of
//! SLA reporting tables with nested per-interval records).
//!
//! ### Performance (FlexStream Rule 3)
//! - All JSON paths (`$.a.b.c`) and Arrow `DataType` / `Field` trees are pre-compiled
//!   once when the stage is constructed (`CompiledFieldPlan`).
//! - A single `Vec<u8>` buffer is reused across all rows in the batch for in-place
//!   `simd_json::to_borrowed_value` parsing.
//! - Recursive typed builders (`JsonTreeBuilder`) are pre-allocated with batch
//!   capacity outside the row loop and finished in one shot after the loop.

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use simd_json::prelude::*;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

// ─── Declarative Configuration ───

/// Specification for a single output column or nested struct field extracted from JSON.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct JsonFieldSpec {
    /// Output column name (or struct member name).
    pub output: String,
    /// JSONPath relative to the current context (e.g. `"$.report_header.Start_Time"`,
    /// `"$.rtt_min"`, or `"$"`). Defaults to `"$"`.
    #[serde(default)]
    pub path: String,
    /// Target type:
    /// - Scalars: `"string"` (`"utf8"`), `"json_string"`, `"int64"` (`"i64"`),
    ///   `"int32"` (`"i32"`), `"float64"` (`"f64"`), `"bool"` (`"boolean"`),
    ///   `"timestamp_s"`, `"timestamp_ms"`
    /// - Composites: `"struct"`, `"list_struct"` (`"array_struct"`)
    #[serde(rename = "type")]
    pub field_type: String,
    /// Child fields when `type` is `"struct"` or `"list_struct"`.
    #[serde(default)]
    pub fields: Vec<JsonFieldSpec>,
    /// For `"struct"`: when `true`, if the JSON value at `path` is missing or `null`,
    /// the entire struct row is marked NULL (`is_null(row) == true`).
    /// Matches BigQuery `IF(JSON_QUERY(payload, '$.sub') IS NOT NULL, STRUCT(...), NULL)`.
    /// When `false` (default), a non-null struct with NULL member fields is emitted,
    /// matching BigQuery `STRUCT(JSON_VALUE(...) AS a, ...)`.
    #[serde(default)]
    pub nullable_if_missing: bool,
    /// Optional array aggregation over a JSON array (`"min"`, `"max"`, `"avg"`,
    /// `"stddev_samp"`, `"sum"`, `"count"`). When set, `array_path` specifies the
    /// path to the JSON array (relative to the current context) and `path` specifies
    /// the path inside each array element.
    #[serde(default)]
    pub agg: Option<String>,
    /// JSON path to the array for `agg` calculations (e.g. `"$.report_results"`).
    #[serde(default)]
    pub array_path: Option<String>,
}

// ─── Pre-compiled Extraction Plan ───

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarKind {
    Utf8,
    JsonString,
    Int32,
    Int64,
    Float64,
    Boolean,
    TimestampSecond,
    TimestampMillisecond,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AggKind {
    Min,
    Max,
    Avg,
    StddevSamp,
    Sum,
    Count,
}

impl AggKind {
    fn from_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "min" => Some(Self::Min),
            "max" => Some(Self::Max),
            "avg" | "mean" => Some(Self::Avg),
            "stddev_samp" | "stddev" | "std_dev" => Some(Self::StddevSamp),
            "sum" => Some(Self::Sum),
            "count" => Some(Self::Count),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
enum CompiledNodeKind {
    Scalar {
        scalar_kind: ScalarKind,
        agg: Option<(AggKind, Vec<String>)>,
    },
    Struct {
        fields: Fields,
        children: Vec<CompiledFieldPlan>,
        nullable_if_missing: bool,
    },
    ListStruct {
        item_field: Arc<Field>,
        struct_fields: Fields,
        children: Vec<CompiledFieldPlan>,
    },
}

/// Pre-compiled extraction plan for one field or struct member.
#[derive(Debug, Clone)]
pub struct CompiledFieldPlan {
    pub field: Arc<Field>,
    pub path_segments: Vec<String>,
    kind: CompiledNodeKind,
}

impl CompiledFieldPlan {
    pub fn compile(spec: &JsonFieldSpec) -> Self {
        let path_segments = parse_json_path(&spec.path);
        match spec.field_type.to_ascii_lowercase().as_str() {
            "struct" | "record" => {
                let children: Vec<CompiledFieldPlan> =
                    spec.fields.iter().map(Self::compile).collect();
                let child_fields: Vec<Arc<Field>> =
                    children.iter().map(|c| Arc::clone(&c.field)).collect();
                let fields = Fields::from(child_fields);
                let dt = DataType::Struct(fields.clone());
                Self {
                    field: Arc::new(Field::new(&spec.output, dt, true)),
                    path_segments,
                    kind: CompiledNodeKind::Struct {
                        fields,
                        children,
                        nullable_if_missing: spec.nullable_if_missing,
                    },
                }
            }
            "list_struct" | "array_struct" | "repeated_struct" => {
                let children: Vec<CompiledFieldPlan> =
                    spec.fields.iter().map(Self::compile).collect();
                let child_fields: Vec<Arc<Field>> =
                    children.iter().map(|c| Arc::clone(&c.field)).collect();
                let struct_fields = Fields::from(child_fields);
                let struct_dt = DataType::Struct(struct_fields.clone());
                let item_field = Arc::new(Field::new("item", struct_dt, true));
                let list_dt = DataType::List(Arc::clone(&item_field));
                Self {
                    field: Arc::new(Field::new(&spec.output, list_dt, true)),
                    path_segments,
                    kind: CompiledNodeKind::ListStruct {
                        item_field,
                        struct_fields,
                        children,
                    },
                }
            }
            other => {
                let (scalar_kind, dt) = match other {
                    "json_string" | "json" => (ScalarKind::JsonString, DataType::Utf8),
                    "i32" | "int" | "int32" => (ScalarKind::Int32, DataType::Int32),
                    "i64" | "long" | "bigint" | "int64" => (ScalarKind::Int64, DataType::Int64),
                    "f64" | "double" | "float64" | "float" | "f32" => {
                        (ScalarKind::Float64, DataType::Float64)
                    }
                    "bool" | "boolean" => (ScalarKind::Boolean, DataType::Boolean),
                    "timestamp_s" => (
                        ScalarKind::TimestampSecond,
                        DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
                    ),
                    "timestamp_ms" => (
                        ScalarKind::TimestampMillisecond,
                        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                    ),
                    _ => (ScalarKind::Utf8, DataType::Utf8),
                };
                let agg = spec.agg.as_deref().and_then(AggKind::from_str).map(|k| {
                    let arr_segments = spec
                        .array_path
                        .as_deref()
                        .map(parse_json_path)
                        .unwrap_or_default();
                    (k, arr_segments)
                });
                Self {
                    field: Arc::new(Field::new(&spec.output, dt, true)),
                    path_segments,
                    kind: CompiledNodeKind::Scalar { scalar_kind, agg },
                }
            }
        }
    }
}

// ─── Recursive Arrow Tree Builders ───

enum JsonTreeBuilder {
    Utf8(StringBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Boolean(BooleanBuilder),
    TimestampSecond(TimestampSecondBuilder),
    TimestampMillisecond(TimestampMillisecondBuilder),
    Struct {
        fields: Fields,
        children: Vec<JsonTreeBuilder>,
        validity: BooleanBufferBuilder,
    },
    ListStruct {
        item_field: Arc<Field>,
        struct_fields: Fields,
        children: Vec<JsonTreeBuilder>,
        offsets: Vec<i32>,
        validity: BooleanBufferBuilder,
    },
}

impl JsonTreeBuilder {
    fn with_capacity(plan: &CompiledFieldPlan, capacity: usize) -> Self {
        match &plan.kind {
            CompiledNodeKind::Scalar { scalar_kind, .. } => match scalar_kind {
                ScalarKind::Utf8 | ScalarKind::JsonString => {
                    Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 32))
                }
                ScalarKind::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
                ScalarKind::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
                ScalarKind::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
                ScalarKind::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
                ScalarKind::TimestampSecond => {
                    Self::TimestampSecond(TimestampSecondBuilder::with_capacity(capacity))
                }
                ScalarKind::TimestampMillisecond => {
                    Self::TimestampMillisecond(TimestampMillisecondBuilder::with_capacity(capacity))
                }
            },
            CompiledNodeKind::Struct {
                fields, children, ..
            } => {
                let child_builders = children
                    .iter()
                    .map(|c| Self::with_capacity(c, capacity))
                    .collect();
                Self::Struct {
                    fields: fields.clone(),
                    children: child_builders,
                    validity: BooleanBufferBuilder::new(capacity),
                }
            }
            CompiledNodeKind::ListStruct {
                item_field,
                struct_fields,
                children,
            } => {
                let child_builders = children
                    .iter()
                    .map(|c| Self::with_capacity(c, capacity * 2))
                    .collect();
                let mut offsets = Vec::with_capacity(capacity + 1);
                offsets.push(0);
                Self::ListStruct {
                    item_field: Arc::clone(item_field),
                    struct_fields: struct_fields.clone(),
                    children: child_builders,
                    offsets,
                    validity: BooleanBufferBuilder::new(capacity),
                }
            }
        }
    }

    fn append_value(
        &mut self,
        plan: &CompiledFieldPlan,
        context_val: Option<&simd_json::BorrowedValue<'_>>,
    ) {
        match (&plan.kind, self) {
            (
                CompiledNodeKind::Scalar { scalar_kind, agg },
                builder,
            ) => {
                if let Some((agg_kind, arr_segments)) = agg {
                    let arr_val = context_val.and_then(|v| navigate_json(v, arr_segments));
                    append_aggregated_scalar(
                        arr_val,
                        &plan.path_segments,
                        *agg_kind,
                        *scalar_kind,
                        builder,
                    );
                } else {
                    let target = context_val.and_then(|v| navigate_json(v, &plan.path_segments));
                    append_scalar_value(target, *scalar_kind, builder);
                }
            }
            (
                CompiledNodeKind::Struct {
                    children: child_plans,
                    nullable_if_missing,
                    ..
                },
                Self::Struct {
                    children: child_builders,
                    validity,
                    ..
                },
            ) => {
                let sub_val = context_val
                    .and_then(|v| navigate_json(v, &plan.path_segments))
                    .filter(|v| !v.is_null());

                if *nullable_if_missing && sub_val.is_none() {
                    validity.append(false);
                    for (cp, cb) in child_plans.iter().zip(child_builders.iter_mut()) {
                        cb.append_null(cp);
                    }
                } else {
                    validity.append(true);
                    for (cp, cb) in child_plans.iter().zip(child_builders.iter_mut()) {
                        cb.append_value(cp, sub_val);
                    }
                }
            }
            (
                CompiledNodeKind::ListStruct {
                    children: child_plans,
                    ..
                },
                Self::ListStruct {
                    children: child_builders,
                    offsets,
                    validity,
                    ..
                },
            ) => {
                let arr_val = context_val
                    .and_then(|v| navigate_json(v, &plan.path_segments))
                    .and_then(|v| v.as_array());

                let current_offset = *offsets.last().unwrap_or(&0);
                if let Some(items) = arr_val {
                    for item in items {
                        for (cp, cb) in child_plans.iter().zip(child_builders.iter_mut()) {
                            cb.append_value(cp, Some(item));
                        }
                    }
                    offsets.push(current_offset + items.len() as i32);
                } else {
                    // Missing/null array → empty list `[]` (matches BigQuery ARRAY(SELECT ... FROM UNNEST(...)))
                    offsets.push(current_offset);
                }
                validity.append(true);
            }
            _ => unreachable!("Plan and builder tree mismatch"),
        }
    }

    fn append_null(&mut self, plan: &CompiledFieldPlan) {
        match (&plan.kind, self) {
            (CompiledNodeKind::Scalar { .. }, Self::Utf8(b)) => b.append_null(),
            (CompiledNodeKind::Scalar { .. }, Self::Int32(b)) => b.append_null(),
            (CompiledNodeKind::Scalar { .. }, Self::Int64(b)) => b.append_null(),
            (CompiledNodeKind::Scalar { .. }, Self::Float64(b)) => b.append_null(),
            (CompiledNodeKind::Scalar { .. }, Self::Boolean(b)) => b.append_null(),
            (CompiledNodeKind::Scalar { .. }, Self::TimestampSecond(b)) => b.append_null(),
            (CompiledNodeKind::Scalar { .. }, Self::TimestampMillisecond(b)) => b.append_null(),
            (
                CompiledNodeKind::Struct {
                    children: child_plans,
                    nullable_if_missing,
                    ..
                },
                Self::Struct {
                    children: child_builders,
                    validity,
                    ..
                },
            ) => {
                // If parent or payload is null, respect nullable_if_missing
                validity.append(!*nullable_if_missing);
                for (cp, cb) in child_plans.iter().zip(child_builders.iter_mut()) {
                    cb.append_null(cp);
                }
            }
            (
                CompiledNodeKind::ListStruct { .. },
                Self::ListStruct {
                    offsets, validity, ..
                },
            ) => {
                let current_offset = *offsets.last().unwrap_or(&0);
                offsets.push(current_offset);
                validity.append(true);
            }
            _ => unreachable!("Plan and builder tree mismatch"),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::TimestampSecond(b) => Arc::new(b.finish().with_timezone("UTC")),
            Self::TimestampMillisecond(b) => Arc::new(b.finish().with_timezone("UTC")),
            Self::Struct {
                fields,
                children,
                validity,
            } => {
                let child_arrays: Vec<ArrayRef> =
                    children.iter_mut().map(|c| c.finish()).collect();
                let null_buf = NullBuffer::new(validity.finish());
                Arc::new(StructArray::new(
                    fields.clone(),
                    child_arrays,
                    Some(null_buf),
                ))
            }
            Self::ListStruct {
                item_field,
                struct_fields,
                children,
                offsets,
                validity,
            } => {
                let child_arrays: Vec<ArrayRef> =
                    children.iter_mut().map(|c| c.finish()).collect();
                let struct_len = *offsets.last().unwrap_or(&0) as usize;
                let struct_array = if struct_fields.is_empty() {
                    StructArray::new_empty_fields(struct_len, None)
                } else {
                    StructArray::new(struct_fields.clone(), child_arrays, None)
                };
                let offset_buf = OffsetBuffer::new(offsets.clone().into());
                let null_buf = NullBuffer::new(validity.finish());
                Arc::new(ListArray::new(
                    Arc::clone(item_field),
                    offset_buf,
                    Arc::new(struct_array),
                    Some(null_buf),
                ))
            }
        }
    }
}

// ─── JSON Navigation & Scalar Coercion Helpers ───

#[inline]
fn parse_json_path(path: &str) -> Vec<String> {
    let trimmed = path.trim_start_matches("$.").trim_start_matches('$');
    if trimmed.is_empty() {
        return Vec::new();
    }
    trimmed.split('.').map(|s| s.to_string()).collect()
}

#[inline]
fn navigate_json<'a>(
    value: &'a simd_json::BorrowedValue<'a>,
    keys: &[String],
) -> Option<&'a simd_json::BorrowedValue<'a>> {
    let mut current = value;
    for key in keys {
        current = current.get(key.as_str())?;
    }
    Some(current)
}

#[inline]
fn extract_f64(v: &simd_json::BorrowedValue<'_>) -> Option<f64> {
    if let Some(f) = v.as_f64() {
        Some(f)
    } else if let Some(i) = v.as_i64() {
        Some(i as f64)
    } else if let Some(u) = v.as_u64() {
        Some(u as f64)
    } else if let Some(s) = v.as_str() {
        s.trim().parse::<f64>().ok()
    } else {
        None
    }
}

#[inline]
fn extract_i64(v: &simd_json::BorrowedValue<'_>) -> Option<i64> {
    if let Some(i) = v.as_i64() {
        Some(i)
    } else if let Some(u) = v.as_u64() {
        i64::try_from(u).ok()
    } else if let Some(f) = v.as_f64() {
        Some(f as i64)
    } else if let Some(s) = v.as_str() {
        let trimmed = s.trim();
        trimmed
            .parse::<i64>()
            .ok()
            .or_else(|| trimmed.parse::<f64>().ok().map(|f| f as i64))
    } else {
        None
    }
}

#[inline]
fn extract_bool(v: &simd_json::BorrowedValue<'_>) -> Option<bool> {
    if let Some(b) = v.as_bool() {
        Some(b)
    } else if let Some(i) = v.as_i64() {
        Some(i != 0)
    } else if let Some(s) = v.as_str() {
        match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Some(true),
            "false" | "0" => Some(false),
            _ => None,
        }
    } else {
        None
    }
}

fn append_scalar_value(
    value: Option<&simd_json::BorrowedValue<'_>>,
    scalar_kind: ScalarKind,
    builder: &mut JsonTreeBuilder,
) {
    let Some(v) = value.filter(|v| !v.is_null()) else {
        match builder {
            JsonTreeBuilder::Utf8(b) => b.append_null(),
            JsonTreeBuilder::Int32(b) => b.append_null(),
            JsonTreeBuilder::Int64(b) => b.append_null(),
            JsonTreeBuilder::Float64(b) => b.append_null(),
            JsonTreeBuilder::Boolean(b) => b.append_null(),
            JsonTreeBuilder::TimestampSecond(b) => b.append_null(),
            JsonTreeBuilder::TimestampMillisecond(b) => b.append_null(),
            _ => {}
        }
        return;
    };

    match (scalar_kind, builder) {
        (ScalarKind::Utf8, JsonTreeBuilder::Utf8(b)) => {
            // Mirrors BigQuery JSON_VALUE(): extracts scalar strings/numbers/booleans as string;
            // returns NULL if the target is a JSON object or array.
            if let Some(s) = v.as_str() {
                b.append_value(s);
            } else if let Some(i) = v.as_i64() {
                b.append_value(i.to_string());
            } else if let Some(u) = v.as_u64() {
                b.append_value(u.to_string());
            } else if let Some(f) = v.as_f64() {
                b.append_value(f.to_string());
            } else if let Some(boolean) = v.as_bool() {
                b.append_value(if boolean { "true" } else { "false" });
            } else {
                b.append_null();
            }
        }
        (ScalarKind::JsonString, JsonTreeBuilder::Utf8(b)) => {
            // Mirrors BigQuery TO_JSON_STRING(JSON_QUERY(...)): serializes objects/arrays/scalars.
            if let Some(s) = v.as_str() {
                b.append_value(s);
            } else {
                let encoded = v.encode();
                b.append_value(&encoded);
            }
        }
        (ScalarKind::Int32, JsonTreeBuilder::Int32(b)) => {
            if let Some(i) = extract_i64(v) {
                b.append_value(i as i32);
            } else {
                b.append_null();
            }
        }
        (ScalarKind::Int64, JsonTreeBuilder::Int64(b)) => {
            if let Some(i) = extract_i64(v) {
                b.append_value(i);
            } else {
                b.append_null();
            }
        }
        (ScalarKind::Float64, JsonTreeBuilder::Float64(b)) => {
            if let Some(f) = extract_f64(v) {
                b.append_value(f);
            } else {
                b.append_null();
            }
        }
        (ScalarKind::Boolean, JsonTreeBuilder::Boolean(b)) => {
            if let Some(boolean) = extract_bool(v) {
                b.append_value(boolean);
            } else {
                b.append_null();
            }
        }
        (ScalarKind::TimestampSecond, JsonTreeBuilder::TimestampSecond(b)) => {
            if let Some(secs) = extract_i64(v) {
                b.append_value(secs);
            } else if let Some(s) = v.as_str() {
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s.trim()) {
                    b.append_value(dt.timestamp());
                } else {
                    b.append_null();
                }
            } else {
                b.append_null();
            }
        }
        (ScalarKind::TimestampMillisecond, JsonTreeBuilder::TimestampMillisecond(b)) => {
            if let Some(ms) = extract_i64(v) {
                b.append_value(ms);
            } else if let Some(s) = v.as_str() {
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s.trim()) {
                    b.append_value(dt.timestamp_millis());
                } else {
                    b.append_null();
                }
            } else {
                b.append_null();
            }
        }
        _ => {}
    }
}

fn append_aggregated_scalar(
    arr_val: Option<&simd_json::BorrowedValue<'_>>,
    elem_path: &[String],
    agg_kind: AggKind,
    scalar_kind: ScalarKind,
    builder: &mut JsonTreeBuilder,
) {
    let Some(items) = arr_val.and_then(|v| v.as_array()) else {
        append_scalar_value(None, scalar_kind, builder);
        return;
    };

    // Collect non-null numeric values from the array elements
    let mut count = 0usize;
    let mut sum = 0.0f64;
    let mut min_val = f64::INFINITY;
    let mut max_val = f64::NEG_INFINITY;
    // Welford's online algorithm for numerical stability in STDDEV_SAMP
    let mut mean = 0.0f64;
    let mut m2 = 0.0f64;

    for item in items {
        if let Some(val) = navigate_json(item, elem_path).and_then(extract_f64) {
            count += 1;
            sum += val;
            if val < min_val {
                min_val = val;
            }
            if val > max_val {
                max_val = val;
            }
            let delta = val - mean;
            mean += delta / (count as f64);
            let delta2 = val - mean;
            m2 += delta * delta2;
        }
    }

    let result_opt: Option<f64> = match agg_kind {
        AggKind::Count => Some(count as f64),
        AggKind::Min if count > 0 => Some(min_val),
        AggKind::Max if count > 0 => Some(max_val),
        AggKind::Sum if count > 0 => Some(sum),
        AggKind::Avg if count > 0 => Some(mean),
        AggKind::StddevSamp if count >= 2 => Some((m2 / ((count - 1) as f64)).sqrt()),
        _ => None,
    };

    match (result_opt, builder) {
        (Some(val), JsonTreeBuilder::Float64(b)) => b.append_value(val),
        (Some(val), JsonTreeBuilder::Int64(b)) => b.append_value(val as i64),
        (Some(val), JsonTreeBuilder::Int32(b)) => b.append_value(val as i32),
        (None, JsonTreeBuilder::Float64(b)) => b.append_null(),
        (None, JsonTreeBuilder::Int64(b)) => b.append_null(),
        (None, JsonTreeBuilder::Int32(b)) => b.append_null(),
        _ => {}
    }
}

// ─── Stage Implementation ───

/// Single-pass JSON-to-Struct extraction stage.
pub struct JsonToStructStage {
    pub target_table: Option<String>,
    pub rename_table: Option<String>,
    pub source_field: String,
    pub drop_source: bool,
    pub plans: Vec<CompiledFieldPlan>,
}

impl JsonToStructStage {
    pub fn new(
        target_table: Option<String>,
        rename_table: Option<String>,
        source_field: String,
        drop_source: bool,
        specs: &[JsonFieldSpec],
    ) -> Self {
        let plans = specs.iter().map(CompiledFieldPlan::compile).collect();
        Self {
            target_table,
            rename_table,
            source_field,
            drop_source,
            plans,
        }
    }

    pub fn execute(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let num_rows = batch.num_rows();
        let src_idx = batch
            .schema()
            .index_of(&self.source_field)
            .with_context(|| {
                format!(
                    "json_to_struct: source_field '{}' not found in batch schema",
                    self.source_field
                )
            })?;

        let src_col = batch.column(src_idx);
        let str_col = src_col.as_any().downcast_ref::<StringArray>();
        let dict16_col = src_col
            .as_any()
            .downcast_ref::<DictionaryArray<arrow::datatypes::UInt16Type>>();
        let dict16_vals = dict16_col
            .and_then(|d| d.values().as_any().downcast_ref::<StringArray>());

        if str_col.is_none() && dict16_vals.is_none() {
            anyhow::bail!(
                "json_to_struct: source_field '{}' must be Utf8 or Dictionary(UInt16, Utf8), found {:?}",
                self.source_field,
                src_col.data_type()
            );
        }

        // Pre-allocate recursive builders outside the row loop (Rule 3)
        let mut builders: Vec<JsonTreeBuilder> = self
            .plans
            .iter()
            .map(|p| JsonTreeBuilder::with_capacity(p, num_rows))
            .collect();

        // Reusable byte buffer for in-place simd_json parsing
        let mut json_buf: Vec<u8> = Vec::with_capacity(4096);

        for row in 0..num_rows {
            let raw_json_opt: Option<&str> = if let Some(s_arr) = str_col {
                if s_arr.is_null(row) {
                    None
                } else {
                    Some(s_arr.value(row))
                }
            } else if let (Some(d_arr), Some(vals)) = (dict16_col, dict16_vals) {
                if d_arr.is_null(row) || d_arr.keys().is_null(row) {
                    None
                } else {
                    let k = d_arr.keys().value(row) as usize;
                    Some(vals.value(k))
                }
            } else {
                None
            };

            let Some(raw_json) = raw_json_opt.filter(|s| !s.is_empty()) else {
                for (plan, builder) in self.plans.iter().zip(builders.iter_mut()) {
                    builder.append_null(plan);
                }
                continue;
            };

            json_buf.clear();
            json_buf.extend_from_slice(raw_json.as_bytes());

            match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(parsed) => {
                    for (plan, builder) in self.plans.iter().zip(builders.iter_mut()) {
                        builder.append_value(plan, Some(&parsed));
                    }
                }
                Err(_) => {
                    for (plan, builder) in self.plans.iter().zip(builders.iter_mut()) {
                        builder.append_null(plan);
                    }
                }
            }
        }

        // Assemble output columns: keep existing columns (except source_field if drop_source)
        // and append or replace extracted columns.
        let extracted_names: std::collections::HashSet<&str> =
            self.plans.iter().map(|p| p.field.name().as_str()).collect();

        let mut out_fields: Vec<Arc<Field>> =
            Vec::with_capacity(batch.num_columns() + self.plans.len());
        let mut out_cols: Vec<ArrayRef> =
            Vec::with_capacity(batch.num_columns() + self.plans.len());

        for (i, field) in batch.schema().fields().iter().enumerate() {
            if self.drop_source && i == src_idx {
                continue;
            }
            if extracted_names.contains(field.name().as_str()) {
                continue;
            }
            out_fields.push(Arc::clone(field));
            out_cols.push(Arc::clone(batch.column(i)));
        }

        for (plan, mut builder) in self.plans.iter().zip(builders.into_iter()) {
            out_fields.push(Arc::clone(&plan.field));
            out_cols.push(builder.finish());
        }

        RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_cols)
            .context("json_to_struct: failed to build output RecordBatch")
    }
}

#[async_trait]
impl Stage for JsonToStructStage {
    fn name(&self) -> &str {
        "json_to_struct"
    }

    async fn process(
        &self,
        batch: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        if let Some(ref target) = self.target_table {
            if batch.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![batch]);
            }
        }

        if batch.batch.num_rows() == 0 {
            let mut out = batch;
            if let Some(ref new_name) = self.rename_table {
                out.table_name = Some(new_name.clone());
            }
            return Ok(vec![out]);
        }

        let result = self.execute(&batch.batch)?;
        let out_table = self
            .rename_table
            .clone()
            .or_else(|| batch.table_name.clone());

        Ok(vec![StageBatch {
            batch: result,
            table_name: out_table,
            epoch: batch.epoch,
        }])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::bq_writer::{encode_batch_to_proto_rows_v2, schema_to_table_descriptor};

    fn parse_specs(yaml: &str) -> Vec<JsonFieldSpec> {
        serde_yaml::from_str(yaml).expect("valid JsonFieldSpec YAML")
    }

    #[test]
    fn test_scalar_and_timestamp_s_extraction() {
        let specs = parse_specs(
            r#"
- output: start_time
  path: $.report_header.Start_Time
  type: timestamp_s
- output: status_code
  path: $.report_results.status_code
  type: string
- output: total_time
  path: $.report_results.total_time
  type: float64
"#,
        );
        let stage = JsonToStructStage::new(None, None, "payload".into(), true, &specs);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["r1", "r2"])),
                Arc::new(StringArray::from(vec![
                    Some(
                        r#"{"report_header":{"Start_Time":1700000000},"report_results":{"status_code":200,"total_time":"0.425"}}"#,
                    ),
                    None,
                ])),
            ],
        )
        .unwrap();

        let out = stage.execute(&batch).unwrap();
        // `payload` was dropped (`drop_source: true`), leaving `id` + 3 extracted columns
        assert_eq!(out.num_columns(), 4);
        assert!(out.schema().column_with_name("payload").is_none());

        let start_ts = out
            .column_by_name("start_time")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap();
        assert_eq!(start_ts.value(0), 1700000000);
        assert!(start_ts.is_null(1));

        let status = out
            .column_by_name("status_code")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        // Numeric 200 coerced to string "200" (matching BigQuery JSON_VALUE)
        assert_eq!(status.value(0), "200");
        assert!(status.is_null(1));

        let total_time = out
            .column_by_name("total_time")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        // String "0.425" coerced to f64 0.425 (matching BigQuery CAST(JSON_VALUE AS FLOAT64))
        assert!((total_time.value(0) - 0.425).abs() < 1e-9);
        assert!(total_time.is_null(1));
    }

    #[test]
    fn test_single_struct_and_nullable_if_missing_live_tv() {
        // Mirrors sla_live_tv where viewing_attempt and heartbeat are mutually exclusive
        // nullable STRUCTs: IF(JSON_QUERY(payload, '$.viewing_attempt') IS NOT NULL, STRUCT(...), NULL)
        let specs = parse_specs(
            r#"
- output: viewing_attempt
  path: $.viewing_attempt
  type: struct
  nullable_if_missing: true
  fields:
    - output: channel_name
      path: $.channel_name
      type: string
    - output: status
      path: $.status
      type: int64
- output: heartbeat
  path: $.heartbeat
  type: struct
  nullable_if_missing: true
  fields:
    - output: buffer_health
      path: $.buffer_health
      type: float64
"#,
        );
        let stage = JsonToStructStage::new(None, None, "payload".into(), true, &specs);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![
                Some(r#"{"viewing_attempt":{"channel_name":"ESPN","status":1}}"#),
                Some(r#"{"heartbeat":{"buffer_health":98.5}}"#),
            ]))],
        )
        .unwrap();

        let out = stage.execute(&batch).unwrap();
        let va = out
            .column_by_name("viewing_attempt")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let hb = out
            .column_by_name("heartbeat")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();

        // Row 0 has viewing_attempt (valid) and no heartbeat (NULL struct)
        assert!(va.is_valid(0));
        assert!(hb.is_null(0));

        // Row 1 has no viewing_attempt (NULL struct) and has heartbeat (valid)
        assert!(va.is_null(1));
        assert!(hb.is_valid(1));

        let ch = va
            .column_by_name("channel_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ch.value(0), "ESPN");
        assert!(ch.is_null(1));
    }

    #[test]
    fn test_tcp_bit_rate_list_struct_and_stats_aggregation() {
        // Mirrors sla_tcp_bit_rate:
        // - report_results: ARRAY<STRUCT<interval STRING, bitrate FLOAT64, bytes_transferred INT64, retransmits INT64>>
        // - report_results_stats: STRUCT<min_bitrate FLOAT64, max_bitrate FLOAT64, avg_bitrate FLOAT64, std_dev_bitrate FLOAT64>
        let specs = parse_specs(
            r#"
- output: report_results
  path: $.report_results
  type: list_struct
  fields:
    - output: interval
      path: $.interval
      type: string
    - output: bitrate
      path: $.bitrate
      type: float64
    - output: bytes_transferred
      path: $.bytes_transferred
      type: int64
- output: report_results_stats
  path: $
  type: struct
  fields:
    - output: min_bitrate
      array_path: $.report_results
      path: $.bitrate
      type: float64
      agg: min
    - output: max_bitrate
      array_path: $.report_results
      path: $.bitrate
      type: float64
      agg: max
    - output: avg_bitrate
      array_path: $.report_results
      path: $.bitrate
      type: float64
      agg: avg
    - output: std_dev_bitrate
      array_path: $.report_results
      path: $.bitrate
      type: float64
      agg: stddev_samp
"#,
        );
        let stage = JsonToStructStage::new(None, None, "payload".into(), true, &specs);

        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            true,
        )]));
        // Bitrates: [10.0, 20.0, 30.0] -> min=10, max=30, avg=20, sample stddev = 10.0
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![Some(
                r#"{"report_results":[
                    {"interval":"0-1","bitrate":10.0,"bytes_transferred":1250},
                    {"interval":"1-2","bitrate":20.0,"bytes_transferred":2500},
                    {"interval":"2-3","bitrate":30.0,"bytes_transferred":3750}
                ]}"#,
            )]))],
        )
        .unwrap();

        let out = stage.execute(&batch).unwrap();

        let list_col = out
            .column_by_name("report_results")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(list_col.value_length(0), 3);

        let stats_col = out
            .column_by_name("report_results_stats")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let min_b = stats_col
            .column_by_name("min_bitrate")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let max_b = stats_col
            .column_by_name("max_bitrate")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let avg_b = stats_col
            .column_by_name("avg_bitrate")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let std_b = stats_col
            .column_by_name("std_dev_bitrate")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        assert!((min_b.value(0) - 10.0).abs() < 1e-9);
        assert!((max_b.value(0) - 30.0).abs() < 1e-9);
        assert!((avg_b.value(0) - 20.0).abs() < 1e-9);
        assert!((std_b.value(0) - 10.0).abs() < 1e-9);
    }

    #[test]
    fn test_3_level_nested_video_qoe_and_bq_proto_encoding() {
        // Mirrors sla_video_qoe (3-level nested STRUCT -> STRUCT -> ARRAY<STRUCT>)
        // and sla_web_page_qoe (json_string for url_details)
        let specs = parse_specs(
            r#"
- output: report_results
  path: $.report_results
  type: struct
  fields:
    - output: url
      path: $.url
      type: string
    - output: url_details
      path: $.url_details
      type: json_string
    - output: segments
      path: $.segments
      type: struct
      fields:
        - output: total_segments
          path: $.total_segments
          type: int64
        - output: abr_switches
          path: $.abr_switches
          type: list_struct
          fields:
            - output: timestamp
              path: $.timestamp
              type: string
            - output: itag
              path: $.itag
              type: int64
"#,
        );
        let stage = JsonToStructStage::new(None, None, "payload".into(), true, &specs);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["vid-1"])),
                Arc::new(StringArray::from(vec![Some(
                    r#"{
                        "report_results": {
                            "url": "https://video.example.com/watch",
                            "url_details": {"cdn": "fastly", "pop": "iad"},
                            "segments": {
                                "total_segments": 42,
                                "abr_switches": [
                                    {"timestamp": "1700000001", "itag": 137},
                                    {"timestamp": "1700000005", "itag": 248}
                                ]
                            }
                        }
                    }"#,
                )])),
            ],
        )
        .unwrap();

        let out = stage.execute(&batch).unwrap();

        // Verify url_details was serialized as a JSON string
        let rr = out
            .column_by_name("report_results")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let url_details = rr
            .column_by_name("url_details")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(url_details.value(0), r#"{"cdn":"fastly","pop":"iad"}"#);

        // End-to-end verification: encode the resulting RecordBatch into BigQuery Storage Write API Protobuf rows!
        let desc = schema_to_table_descriptor(&out.schema());
        assert_eq!(desc.nested_types.len(), 1);
        assert_eq!(desc.nested_types[0].nested_types.len(), 1);
        assert_eq!(desc.nested_types[0].nested_types[0].nested_types.len(), 1);

        let rows = encode_batch_to_proto_rows_v2(&out);
        assert_eq!(rows.len(), 1);
        assert!(!rows[0].is_empty());
    }
}
