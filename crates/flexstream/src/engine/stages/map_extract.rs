//! MAP<STRING,STRING> extraction stage — simd_json borrow edition.
//!
//! Performance: uses simd_json borrowed values instead of serde_json HashMap,
//! eliminating ~20K String allocations per batch. Reusable parse buffer
//! avoids per-row allocation.

use anyhow::Result;
use arrow::array::{Array, ArrayBuilder, BooleanBuilder, Float64Builder,
    Int32Builder, Int64Builder, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::map_extractor::MapExtractPlan;

/// MAP extraction stage.
///
/// Holds a pre-compiled `MapExtractPlan` and extracts typed columns from a
/// JSON-encoded MAP<STRING,STRING> column in the input batch.
/// The extracted columns are APPENDED to the existing batch columns.
///
/// When `target_table` is set, the stage only processes batches whose
/// `table_name` matches — non-matching batches pass through unchanged.
/// This enables per-table schema extraction after a `route_by_field` fan-out.
pub struct MapExtractStage {
    pub plan: MapExtractPlan,
    /// Optional table name guard. `None` = apply to all batches.
    pub target_table: Option<String>,
}

#[async_trait]
impl Stage for MapExtractStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Only process batches matching the target table (if specified).
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        // Find the source MAP field
        let src_idx = match schema.index_of(&self.plan.source_field) {
            Ok(idx) => idx,
            Err(_) => return Ok(vec![input]), // no source field → pass-through
        };

        let src_col = batch.column(src_idx);
        let src_arr = match src_col.as_any().downcast_ref::<StringArray>() {
            Some(arr) => arr,
            None => return Ok(vec![input]), // not a string column → pass-through
        };

        // Parse MAP values using simd_json borrow — avoids HashMap per row.
        // Reusable buffer shared across all rows.
        let mut json_buf: Vec<u8> = Vec::with_capacity(1024);

        // Pre-allocate builders for extracted columns
        let mut builders: Vec<Box<dyn ArrayBuilder>> = self.plan.columns.iter()
            .map(|c| make_map_builder(&c.target_type, num_rows))
            .collect();

        // Reusable format buffer
        let mut format_buf = String::with_capacity(128);

        for i in 0..num_rows {
            if src_arr.is_null(i) {
                // Append NULL to all columns
                for (col_idx, col) in self.plan.columns.iter().enumerate() {
                    append_null_for_type(&col.target_type, builders[col_idx].as_mut());
                }
                continue;
            }

            // Parse with simd_json borrow (zero-alloc after initial buffer)
            json_buf.clear();
            json_buf.extend_from_slice(src_arr.value(i).as_bytes());
            let parsed = match simd_json::to_borrowed_value(&mut json_buf) {
                Ok(v) => v,
                Err(_) => {
                    for (col_idx, col) in self.plan.columns.iter().enumerate() {
                        append_null_for_type(&col.target_type, builders[col_idx].as_mut());
                    }
                    continue;
                }
            };

            // Look up each key via pointer — no HashMap allocation
            for (col_idx, col) in self.plan.columns.iter().enumerate() {
                use simd_json::prelude::*;
                // Use Cow<str> so non-string JSON values (integers, booleans) are
                // converted via serde_json rather than silently dropped by .as_str().
                let value_str_cow: Option<std::borrow::Cow<str>> = parsed.get(col.key.as_str())
                    .and_then(|v| {
                        if let Some(s) = v.as_str() {
                            Some(std::borrow::Cow::Borrowed(s))
                        } else {
                            serde_json::to_string(v).ok().map(std::borrow::Cow::Owned)
                        }
                    });
                let value_str = value_str_cow.as_deref();

                // Apply null sentinel
                let effective = match (&value_str, &self.plan.null_sentinel) {
                    (Some(v), Some(sentinel)) if *v == sentinel.as_str() => None,
                    _ => value_str,
                };

                // Apply format ops + type coercion
                let formatted = effective.map(|v| apply_format_ops_inline(v, &col.format_ops, &mut format_buf));
                append_value_for_type(formatted, &col.target_type, builders[col_idx].as_mut());
            }
        }

        // Build extracted arrow arrays
        let map_arrays: Vec<Arc<dyn Array>> = builders.iter_mut()
            .map(|b| b.finish())
            .collect();

        // Append map columns to the existing batch
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().map(|f| f.clone()).collect();
        let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(batch.num_columns() + map_arrays.len());
        arrays.extend(batch.columns().iter().cloned());

        fields.extend(self.plan.output_schema().into_iter().map(Arc::new));
        arrays.extend(map_arrays);

        let output = RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            arrays,
        )?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "map_extract" }
}

// ─── Helper functions ───

fn make_map_builder(dt: &DataType, capacity: usize) -> Box<dyn ArrayBuilder> {
    match dt {
        DataType::Boolean => Box::new(BooleanBuilder::with_capacity(capacity)),
        DataType::Int32 => Box::new(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => Box::new(Int64Builder::with_capacity(capacity)),
        DataType::Float64 => Box::new(Float64Builder::with_capacity(capacity)),
        DataType::Utf8 => Box::new(StringBuilder::with_capacity(capacity, capacity * 32)),
        _ => Box::new(StringBuilder::with_capacity(capacity, capacity * 32)),
    }
}

fn append_null_for_type(dt: &DataType, builder: &mut dyn ArrayBuilder) {
    match dt {
        DataType::Int32 => builder.as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_null(),
        DataType::Int64 => builder.as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_null(),
        DataType::Float64 => builder.as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_null(),
        DataType::Boolean => builder.as_any_mut().downcast_mut::<BooleanBuilder>().unwrap().append_null(),
        DataType::Utf8 => builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_null(),
        _ => {}
    }
}

fn append_value_for_type(value: Option<&str>, dt: &DataType, builder: &mut dyn ArrayBuilder) {
    match (value, dt) {
        (Some(v), DataType::Int32) => {
            let parsed = v.parse::<i32>().unwrap_or(0);
            builder.as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(parsed);
        }
        (Some(v), DataType::Int64) => {
            let parsed = v.parse::<i64>().unwrap_or(0);
            builder.as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(parsed);
        }
        (Some(v), DataType::Float64) => {
            let parsed = v.parse::<f64>().unwrap_or(0.0);
            builder.as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_value(parsed);
        }
        (Some(v), DataType::Boolean) => {
            let parsed = v == "true" || v == "1";
            builder.as_any_mut().downcast_mut::<BooleanBuilder>().unwrap().append_value(parsed);
        }
        (Some(v), DataType::Utf8) => {
            builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_value(v);
        }
        (None, _) => append_null_for_type(dt, builder),
        _ => {}
    }
}

/// Apply formatting operations using a reusable buffer — zero alloc for ASCII ops.
fn apply_format_ops_inline<'a>(value: &'a str, ops: &[String], buf: &'a mut String) -> &'a str {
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

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;
    use crate::config::pipeline::MapColumnSpec;
    use crate::engine::stage::{StageBatch, StageContext};
    use crate::transform::map_extractor::MapExtractPlan;

    fn test_ctx() -> StageContext {
        StageContext {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: std::collections::HashMap::new(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
        }
    }

    fn make_batch_with_map(table_name: Option<&str>, map_json: &str) -> StageBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("meta", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![map_json])),
        ])
        .unwrap();
        match table_name {
            Some(t) => StageBatch::named(t, batch, 1000),
            None => StageBatch::new(batch, 1000),
        }
    }

    fn make_stage(target_table: Option<&str>) -> MapExtractStage {
        let columns = vec![MapColumnSpec {
            key: "cpu".to_string(),
            output: "cpu_pct".to_string(),
            field_type: "float64".to_string(),
            format: vec![],
        }];
        MapExtractStage {
            plan: MapExtractPlan::compile("meta", &columns, None),
            target_table: target_table.map(|s| s.to_string()),
        }
    }

    #[tokio::test]
    async fn test_no_table_guard_applies_to_all() {
        let stage = make_stage(None);
        let input = make_batch_with_map(Some("cpu_usage"), r#"{"cpu": "42.5"}"#);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        // Extracted column should be present
        assert!(outputs[0].batch.schema().field_with_name("cpu_pct").is_ok());
    }

    #[tokio::test]
    async fn test_matching_table_applies_extraction() {
        let stage = make_stage(Some("cpu_usage"));
        let input = make_batch_with_map(Some("cpu_usage"), r#"{"cpu": "55.0"}"#);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("cpu_usage"));
        assert!(outputs[0].batch.schema().field_with_name("cpu_pct").is_ok());
    }

    #[tokio::test]
    async fn test_non_matching_table_passes_through() {
        let stage = make_stage(Some("cpu_usage"));
        // Batch has table_name="disk_full" — should pass through without extraction
        let input = make_batch_with_map(Some("disk_full"), r#"{"cpu": "55.0"}"#);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("disk_full"));
        // cpu_pct should NOT be present — batch passed through unchanged
        assert!(outputs[0].batch.schema().field_with_name("cpu_pct").is_err());
    }

    #[tokio::test]
    async fn test_map_extract_int_value() {
        let columns = vec![MapColumnSpec {
            key: "parent_id".to_string(),
            output: "parent".to_string(),
            field_type: "string".to_string(),
            format: vec![],
        }];
        let stage = MapExtractStage {
            plan: MapExtractPlan::compile("meta", &columns, None),
            target_table: None,
        };

        // MAP value is an integer, not a string
        let input = make_batch_with_map(None, r#"{"parent_id": 12345}"#);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        let batch = &outputs[0].batch;

        // Should have extracted the int value as "12345" string
        let parent_col = batch.column_by_name("parent").unwrap();
        let parent_arr = parent_col.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(parent_arr.value(0), "12345");
    }

    #[tokio::test]
    async fn test_map_extract_bool_value() {
        let columns = vec![MapColumnSpec {
            key: "is_active".to_string(),
            output: "active".to_string(),
            field_type: "string".to_string(),
            format: vec![],
        }];
        let stage = MapExtractStage {
            plan: MapExtractPlan::compile("meta", &columns, None),
            target_table: None,
        };

        // MAP value is a boolean, not a string
        let input = make_batch_with_map(None, r#"{"is_active": true}"#);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        let batch = &outputs[0].batch;

        // Should have extracted the bool value as "true" string
        let active_col = batch.column_by_name("active").unwrap();
        let active_arr = active_col.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(active_arr.value(0), "true");
    }

    #[tokio::test]
    async fn test_map_extract_nested_object_as_json() {
        let columns = vec![MapColumnSpec {
            key: "metadata".to_string(),
            output: "meta_json".to_string(),
            field_type: "string".to_string(),
            format: vec![],
        }];
        let stage = MapExtractStage {
            plan: MapExtractPlan::compile("meta", &columns, None),
            target_table: None,
        };

        // MAP value is a nested object
        let input = make_batch_with_map(None, r#"{"metadata": {"foo": "bar", "count": 42}}"#);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        let batch = &outputs[0].batch;

        // Should have extracted the object as JSON string
        let meta_col = batch.column_by_name("meta_json").unwrap();
        let meta_arr = meta_col.as_any().downcast_ref::<StringArray>().unwrap();
        let json_str = meta_arr.value(0);

        // Verify it's valid JSON that round-trips
        let parsed: serde_json::Value = serde_json::from_str(json_str).unwrap();
        assert_eq!(parsed["foo"], "bar");
        assert_eq!(parsed["count"], 42);
    }
}
