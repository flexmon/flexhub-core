//! Melt (unpivot) stage — converts wide rows into narrow metric rows.
//!
//! For each input row, emits one output row per configured value column:
//!   { timestamp: i64, metric: String, value: i64, tags: String (JSON map) }
//!
//! The `tags` column is a JSON-encoded map string understood by the kafka_producer's
//! Avro coercion layer (String → AvroSchema::Map branch in coerce_avro_value).
//!
//! Both the original input batch (table_name preserved) and the new metrics
//! batch (table_name = output_table) are returned, so GCS and loopback
//! sinks can each consume the table they are configured for independently.

use anyhow::Result;
use arrow::array::{Array, ArrayRef, Int64Array, Int32Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::warn;

use crate::engine::stage::{Stage, StageBatch, StageContext};

pub struct MeltValueColumn {
    pub source: String,
    pub metric: String,
}

pub struct MeltStage {
    /// Only process batches whose table_name matches this (None = process all).
    pub input_table: Option<String>,
    /// Table name assigned to the output metrics batch.
    pub output_table: String,
    /// Arrow column name to use as the `timestamp` metric field.
    pub timestamp_column: String,
    /// Columns whose string values are serialised into the `tags` JSON map.
    pub tag_columns: Vec<String>,
    /// Columns to melt: each becomes one metric row per input row.
    pub value_columns: Vec<MeltValueColumn>,
}

#[async_trait]
impl Stage for MeltStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Table-name filter: only melt the configured sub-table.
        if let Some(ref target) = self.input_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        let batch = &input.batch;
        let n_rows = batch.num_rows();
        if n_rows == 0 {
            return Ok(vec![input]);
        }

        // ── Extract timestamp column ──
        let ts_col = batch.column_by_name(&self.timestamp_column);
        let ts_values: Vec<i64> = match ts_col {
            Some(col) => match col.data_type() {
                DataType::Int64 => col.as_any().downcast_ref::<Int64Array>()
                    .map(|a| (0..n_rows).map(|i| if a.is_null(i) { 0 } else { a.value(i) }).collect())
                    .unwrap_or_else(|| vec![0i64; n_rows]),
                DataType::Int32 => col.as_any().downcast_ref::<Int32Array>()
                    .map(|a| (0..n_rows).map(|i| if a.is_null(i) { 0 } else { a.value(i) as i64 }).collect())
                    .unwrap_or_else(|| vec![0i64; n_rows]),
                _ => vec![0i64; n_rows],
            },
            None => {
                warn!(column = %self.timestamp_column, "melt: timestamp column not found");
                vec![0i64; n_rows]
            }
        };

        // ── Pre-resolve tag columns (C-4 fix: borrow from Arrow, no .to_string()) ──
        let resolved_tags: Vec<(&str, ResolvedTagCol)> = self.tag_columns.iter()
            .filter_map(|col_name| {
                batch.column_by_name(col_name).map(|col| {
                    let resolved = resolve_tag_col(col);
                    (col_name.as_str(), resolved)
                })
            })
            .collect();

        // ── Extract value arrays ──
        let value_arrays: Vec<(&MeltValueColumn, Vec<Option<i64>>)> = self.value_columns.iter()
            .filter_map(|vc| {
                batch.column_by_name(&vc.source).map(|col| {
                    let vals = col_to_i64_nullable(col, n_rows);
                    (vc, vals)
                })
            })
            .collect();

        if value_arrays.is_empty() {
            warn!("melt: no value columns found in batch — returning input unchanged");
            return Ok(vec![input]);
        }

        // ── Build output arrays (C-3 fix: use builders, no String clones) ──
        // Capacity: n_rows × n_value_columns (upper bound, nulls are skipped)
        let capacity = n_rows * value_arrays.len();
        let mut ts_builder = arrow::array::Int64Builder::with_capacity(capacity);
        let mut metrics_builder = arrow::array::StringBuilder::with_capacity(capacity, capacity * 16);
        let mut val_builder = arrow::array::Int64Builder::with_capacity(capacity);
        let mut tags_builder = arrow::array::StringBuilder::with_capacity(capacity, capacity * 128);

        // Reusable tag JSON buffer — cleared and reused per row.
        let mut tags_buf = String::with_capacity(256);
        let mut output_count = 0usize;

        for row in 0..n_rows {
            // Build the tags JSON string once per row into reusable buffer.
            build_tags_json_into(&resolved_tags, row, &mut tags_buf);

            for (vc, vals) in &value_arrays {
                if let Some(v) = vals[row] {
                    ts_builder.append_value(ts_values[row]);
                    metrics_builder.append_value(&vc.metric);  // &str, no clone
                    val_builder.append_value(v);
                    tags_builder.append_value(&tags_buf);       // &str, no clone
                    output_count += 1;
                }
            }
        }

        if output_count == 0 {
            return Ok(vec![input]);
        }

        // ── Build output RecordBatch ──
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Int64, false),
            Field::new("metric",    DataType::Utf8,  false),
            Field::new("value",     DataType::Int64, false),
            Field::new("tags",      DataType::Utf8,  true),
        ]));

        let arrays: Vec<ArrayRef> = vec![
            Arc::new(ts_builder.finish()),
            Arc::new(metrics_builder.finish()),
            Arc::new(val_builder.finish()),
            Arc::new(tags_builder.finish()),
        ];

        let metrics_batch = RecordBatch::try_new(schema, arrays)?;
        let metrics_stage_batch = StageBatch::named(&self.output_table, metrics_batch, input.epoch);

        Ok(vec![input, metrics_stage_batch])
    }

    fn name(&self) -> &str {
        "melt"
    }
}

/// Pre-resolved tag column — borrows Arrow arrays, eliminates per-row .to_string() (C-4 fix).
/// Follows the `log_anomaly::ResolvedGroupCol` pattern.
enum ResolvedTagCol<'a> {
    Str(&'a StringArray),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    DictStr(&'a arrow::array::DictionaryArray<arrow::datatypes::Int32Type>, &'a StringArray),
    Empty,
}

impl<'a> ResolvedTagCol<'a> {
    /// Write the tag value for a given row directly into the buffer (zero allocation).
    #[inline]
    fn write_value(&self, row: usize, buf: &mut String) {
        use std::fmt::Write;
        match self {
            ResolvedTagCol::Str(arr) => {
                if !arr.is_null(row) { buf.push_str(arr.value(row)); }
            }
            ResolvedTagCol::I64(arr) => {
                if !arr.is_null(row) { let _ = write!(buf, "{}", arr.value(row)); }
            }
            ResolvedTagCol::I32(arr) => {
                if !arr.is_null(row) { let _ = write!(buf, "{}", arr.value(row)); }
            }
            ResolvedTagCol::DictStr(dict, vals) => {
                if !dict.is_null(row) {
                    let key = dict.key(row).unwrap_or(0) as usize;
                    buf.push_str(vals.value(key));
                }
            }
            ResolvedTagCol::Empty => {}
        }
    }
}

/// Resolve a tag column to a borrowed enum variant (one downcast per batch).
fn resolve_tag_col<'a>(col: &'a ArrayRef) -> ResolvedTagCol<'a> {
    match col.data_type() {
        DataType::Utf8 => {
            col.as_any().downcast_ref::<StringArray>()
                .map(ResolvedTagCol::Str)
                .unwrap_or(ResolvedTagCol::Empty)
        }
        DataType::Int64 => {
            col.as_any().downcast_ref::<Int64Array>()
                .map(ResolvedTagCol::I64)
                .unwrap_or(ResolvedTagCol::Empty)
        }
        DataType::Int32 => {
            col.as_any().downcast_ref::<Int32Array>()
                .map(ResolvedTagCol::I32)
                .unwrap_or(ResolvedTagCol::Empty)
        }
        DataType::Dictionary(_, _) => {
            use arrow::array::DictionaryArray;
            use arrow::datatypes::Int32Type;
            if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                if let Some(str_vals) = dict.values().as_any().downcast_ref::<StringArray>() {
                    return ResolvedTagCol::DictStr(dict, str_vals);
                }
            }
            ResolvedTagCol::Empty
        }
        _ => ResolvedTagCol::Empty,
    }
}

/// Extract nullable i64 values from any numeric Arrow column.
fn col_to_i64_nullable(col: &ArrayRef, n_rows: usize) -> Vec<Option<i64>> {
    match col.data_type() {
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
            (0..n_rows).map(|i| if arr.is_null(i) { None } else { Some(arr.value(i)) }).collect()
        }
        DataType::Int32 => {
            let arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
            (0..n_rows).map(|i| if arr.is_null(i) { None } else { Some(arr.value(i) as i64) }).collect()
        }
        _ => vec![None; n_rows],
    }
}

/// Build a JSON object string from pre-resolved tag columns at a given row index,
/// writing directly into a reusable buffer (C-3/C-4 fix: zero per-row allocation).
/// Output: `{"macaddr":"xxx","bsid":"yyy","cid_sdfid":"3252","cid_type":"0"}`
fn build_tags_json_into(tag_cols: &[(&str, ResolvedTagCol)], row: usize, buf: &mut String) {
    buf.clear();
    if tag_cols.is_empty() {
        buf.push_str("{}");
        return;
    }
    buf.push('{');
    for (i, (name, col)) in tag_cols.iter().enumerate() {
        if i > 0 {
            buf.push(',');
        }
        buf.push('"');
        buf.push_str(name);
        buf.push_str("\":\"");
        col.write_value(row, buf);
        buf.push('"');
    }
    buf.push('}');
}

