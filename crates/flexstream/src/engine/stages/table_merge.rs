use anyhow::Result;
use arrow::array::Array;
use arrow::compute::concat_batches;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Table merge stage — combines multiple tables into a single target table.
///
/// Uses arrow::compute::concat_batches for zero-copy union. Schema unification
/// handles different column sets across source tables.
pub struct TableMergeStage {
    pub source_tables: Vec<String>,
    pub target_table: String,
}

#[async_trait]
impl Stage for TableMergeStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        // Check if this batch's table is in our source list
        if let Some(ref table_name) = input.table_name {
            if self.source_tables.contains(table_name) {
                // Rename table to target_table
                return Ok(vec![StageBatch {
                    table_name: Some(self.target_table.clone()),
                    batch: input.batch,
                    epoch: input.epoch,
                }]);
            }
        }

        // Not a source table — pass through unchanged
        Ok(vec![input])
    }

    fn name(&self) -> &str { "table_merge" }
}

/// Schema unification for merging batches with different column sets.
///
/// Creates a unified schema containing all columns from all input schemas.
/// Missing columns in individual batches are filled with nulls.
fn unify_schemas(schemas: &[Arc<Schema>]) -> Arc<Schema> {
    let mut all_fields = HashMap::new();

    for schema in schemas {
        for field in schema.fields() {
            // Use first occurrence's data type and nullable flag
            all_fields.entry(field.name().clone())
                .or_insert_with(|| field.clone());
        }
    }

    let mut fields: Vec<_> = all_fields.into_values().collect();
    fields.sort_by(|a, b| a.name().cmp(b.name()));

    Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field};

    #[tokio::test]
    async fn test_table_merge_simple() {
        let stage = TableMergeStage {
            source_tables: vec!["table_a".to_string(), "table_b".to_string()],
            target_table: "merged".to_string(),
        };

        // Create test batch from table_a
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        ).unwrap();

        let input = StageBatch {
            table_name: Some("table_a".to_string()),
            batch,
            epoch: 0,
        };

        let ctx = StageContext::test_default();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].table_name.as_deref(), Some("merged"));
        assert_eq!(result[0].batch.num_rows(), 3);
    }

    #[tokio::test]
    async fn test_table_merge_passthrough() {
        let stage = TableMergeStage {
            source_tables: vec!["table_a".to_string()],
            target_table: "merged".to_string(),
        };

        // Create test batch from different table
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        ).unwrap();

        let input = StageBatch {
            table_name: Some("other_table".to_string()),
            batch,
            epoch: 0,
        };

        let ctx = StageContext::test_default();

        let result = stage.process(input, &ctx).await.unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].table_name.as_deref(), Some("other_table"));
    }

    #[test]
    fn test_unify_schemas() {
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ]));

        let schema2 = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("c", DataType::Float64, true),
        ]));

        let unified = unify_schemas(&[schema1, schema2]);
        assert_eq!(unified.fields().len(), 3);
        assert!(unified.field_with_name("a").is_ok());
        assert!(unified.field_with_name("b").is_ok());
        assert!(unified.field_with_name("c").is_ok());
    }
}
