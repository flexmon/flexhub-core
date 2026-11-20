//! Column selection stage — prune a `StageBatch` to a configured subset of columns.
//!
//! Zero-copy fast path when all requested columns exist: uses `RecordBatch::project`.
//! Slow path fills missing columns with all-NULL Utf8 arrays when `error_on_missing`
//! is false (the default).
//!
//! Optionally guarded by `target_table` — non-matching batches pass through unchanged.

use anyhow::Result;
use arrow::array::{Array, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::HashSet;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Column selection / projection stage.
///
/// Prunes a `StageBatch` to the configured subset of columns in the specified order.
/// Generic — any pipeline can use it to project per-sub-table schemas after
/// `route_by_field` fan-out.
pub struct ColumnSelectStage {
    /// Optional table guard; `None` = apply to all batches.
    pub target_table: Option<String>,
    /// Ordered list of column names to keep.
    pub columns: Vec<String>,
    /// If `true`, return an error when a requested column is missing from the input.
    /// If `false` (default), fill missing columns with all-NULL Utf8.
    pub error_on_missing: bool,
}

#[async_trait]
impl Stage for ColumnSelectStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Table guard: pass through non-matching batches unchanged.
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        let batch = &input.batch;
        let schema = batch.schema();
        let num_rows = batch.num_rows();

        let mut indices: Vec<usize> = Vec::with_capacity(self.columns.len());
        let mut missing: Vec<usize> = Vec::new(); // positions in self.columns that need null fill

        for (i, name) in self.columns.iter().enumerate() {
            match schema.index_of(name) {
                Ok(idx) => indices.push(idx),
                Err(_) if !self.error_on_missing => missing.push(i),
                Err(e) => {
                    return Err(anyhow::anyhow!(
                        "column_select: missing column '{}': {}",
                        name,
                        e
                    ))
                }
            }
        }

        if !missing.is_empty() {
            let missing_names: Vec<&str> = missing.iter().map(|&i| self.columns[i].as_str()).collect();
            let input_cols: Vec<String> = schema.fields().iter()
                .map(|f| format!("{}:{:?}", f.name(), f.data_type()))
                .collect();
            tracing::warn!(
                table = ?input.table_name,
                missing_columns = ?missing_names,
                input_schema = ?input_cols,
                "column_select: null-filling missing columns as Utf8"
            );
        }

        // Fast path: no missing columns → single zero-copy RecordBatch::project
        if missing.is_empty() {
            let projected = batch.project(&indices)?;
            return Ok(vec![StageBatch {
                table_name: input.table_name,
                batch: projected,
                epoch: input.epoch,
            }]);
        }

        // Slow path: assemble columns in the requested order, inserting NULL Utf8 for missing
        let mut fields: Vec<Arc<Field>> = Vec::with_capacity(self.columns.len());
        let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(self.columns.len());
        let mut idx_iter = indices.into_iter();
        let missing_set: HashSet<usize> = missing.into_iter().collect();

        for (i, name) in self.columns.iter().enumerate() {
            if missing_set.contains(&i) {
                let mut b = StringBuilder::with_capacity(num_rows, 0);
                for _ in 0..num_rows {
                    b.append_null();
                }
                fields.push(Arc::new(Field::new(name, DataType::Utf8, true)));
                arrays.push(Arc::new(b.finish()));
            } else {
                let src_idx = idx_iter
                    .next()
                    .expect("indices/missing accounting mismatch");
                let src_field = &schema.fields()[src_idx];
                // Reuse the Arc<Field> when column name matches (no rename) — O(1).
                // Create a new field only when the output name differs.
                if name == src_field.name() {
                    fields.push(src_field.clone());
                } else {
                    fields.push(Arc::new(Field::new(name, src_field.data_type().clone(), src_field.is_nullable())));
                }
                arrays.push(batch.column(src_idx).clone());
            }
        }

        let projected = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: projected,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str {
        "column_select"
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    fn make_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("c", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["x", "y", "z"])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_fast_path_projection() {
        let stage = ColumnSelectStage {
            target_table: None,
            columns: vec!["c".into(), "a".into()],
            error_on_missing: false,
        };
        let input = StageBatch::new(make_batch(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        let out = &outputs[0].batch;
        // Schema should be [c, a] in that order
        assert_eq!(out.schema().field(0).name(), "c");
        assert_eq!(out.schema().field(1).name(), "a");
        assert_eq!(out.num_columns(), 2);
        // Values should be correct
        let c = out.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(c.values(), &[10, 20, 30]);
        let a = out.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(a.values(), &[1, 2, 3]);
    }

    #[tokio::test]
    async fn test_column_ordering() {
        let stage = ColumnSelectStage {
            target_table: None,
            columns: vec!["b".into(), "c".into(), "a".into()],
            error_on_missing: false,
        };
        let input = StageBatch::new(make_batch(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        assert_eq!(out.schema().field(0).name(), "b");
        assert_eq!(out.schema().field(1).name(), "c");
        assert_eq!(out.schema().field(2).name(), "a");
    }

    #[tokio::test]
    async fn test_missing_column_null_fill() {
        let stage = ColumnSelectStage {
            target_table: None,
            columns: vec!["a".into(), "nonexistent".into()],
            error_on_missing: false,
        };
        let input = StageBatch::new(make_batch(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        let out = &outputs[0].batch;
        assert_eq!(out.num_columns(), 2);
        assert_eq!(out.schema().field(1).name(), "nonexistent");
        assert_eq!(*out.schema().field(1).data_type(), DataType::Utf8);
        // All values should be null
        let col = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..col.len() {
            assert!(col.is_null(i));
        }
    }

    #[tokio::test]
    async fn test_missing_column_error() {
        let stage = ColumnSelectStage {
            target_table: None,
            columns: vec!["a".into(), "nonexistent".into()],
            error_on_missing: true,
        };
        let input = StageBatch::new(make_batch(), 1000);
        let result = stage.process(input, &test_ctx()).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("nonexistent"));
    }

    #[tokio::test]
    async fn test_target_table_guard_match() {
        let stage = ColumnSelectStage {
            target_table: Some("my_table".into()),
            columns: vec!["a".into()],
            error_on_missing: false,
        };
        let input = StageBatch::named("my_table", make_batch(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].batch.num_columns(), 1);
        assert_eq!(outputs[0].batch.schema().field(0).name(), "a");
    }

    #[tokio::test]
    async fn test_target_table_guard_no_match() {
        let stage = ColumnSelectStage {
            target_table: Some("my_table".into()),
            columns: vec!["a".into()],
            error_on_missing: false,
        };
        let input = StageBatch::named("other_table", make_batch(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        // Should pass through unchanged — all 3 columns present
        assert_eq!(outputs[0].batch.num_columns(), 3);
    }

    #[tokio::test]
    async fn test_empty_columns_list() {
        let stage = ColumnSelectStage {
            target_table: None,
            columns: vec![],
            error_on_missing: false,
        };
        let input = StageBatch::new(make_batch(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].batch.num_columns(), 0);
        assert_eq!(outputs[0].batch.num_rows(), 3);
    }
}
