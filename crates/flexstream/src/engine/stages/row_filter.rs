use anyhow::Result;
use arrow::compute::take_record_batch;
use arrow::array::UInt32Array;
use async_trait::async_trait;

use super::lag::CompiledFilter;
use crate::engine::stage::{Stage, StageBatch, StageContext};

pub struct RowFilterStage {
    pub filter: CompiledFilter,
    /// Optional table guard. When set, only batches whose `table_name` matches
    /// this value are filtered; all others pass through unchanged.
    pub target_table: Option<String>,
}

#[async_trait]
impl Stage for RowFilterStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }
        let in_rows = input.batch.num_rows();
        let matching = self.filter.matches_batch(&input.batch)?;
        let kept = matching.len();
        if kept < in_rows {
            tracing::info!(
                table = ?input.table_name,
                in_rows = in_rows,
                kept = kept,
                dropped = in_rows - kept,
                filter = %self.filter.column,
                "RowFilterStage: dropped rows"
            );
        }
        if kept == in_rows {
            return Ok(vec![input]);
        }
        if matching.is_empty() {
            return Ok(vec![]);
        }
        let indices = UInt32Array::from(matching);
        let filtered = take_record_batch(&input.batch, &indices)?;
        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: filtered,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "row_filter" }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{StringArray, Int64Array};
    use arrow::datatypes::{Schema, Field, DataType};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;
    use crate::engine::stage::StageContext;
    use crate::metrics::prometheus::FlexStreamMetrics;

    fn create_test_context() -> StageContext {
        StageContext {
            metrics: Arc::new(FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: Default::default(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(Default::default()),
            bq_window_collector: None,
        }
    }

    fn create_test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("status", DataType::Utf8, false),
            Field::new("count", DataType::Int64, false),
        ]));

        let status = StringArray::from(vec!["active", "inactive", "active", "pending"]);
        let count = Int64Array::from(vec![10, 20, 30, 40]);

        RecordBatch::try_new(
            schema,
            vec![Arc::new(status), Arc::new(count)],
        ).unwrap()
    }

    #[tokio::test]
    async fn test_row_filter_basic() {
        let filter = CompiledFilter::parse("status = 'active'").unwrap();
        let stage = RowFilterStage {
            filter,
            target_table: None,
        };

        let batch = create_test_batch();
        let input = StageBatch::new(batch, 1000);
        let ctx = create_test_context();

        let result = stage.process(input, &ctx).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 2); // Two "active" rows
    }

    #[tokio::test]
    async fn test_row_filter_no_matches() {
        let filter = CompiledFilter::parse("status = 'deleted'").unwrap();
        let stage = RowFilterStage {
            filter,
            target_table: None,
        };

        let batch = create_test_batch();
        let input = StageBatch::new(batch, 1000);
        let ctx = create_test_context();

        let result = stage.process(input, &ctx).await.unwrap();

        assert_eq!(result.len(), 0); // No matches, empty result
    }

    #[tokio::test]
    async fn test_row_filter_all_match() {
        let filter = CompiledFilter::parse("count > 5").unwrap();
        let stage = RowFilterStage {
            filter,
            target_table: None,
        };

        let batch = create_test_batch();
        let input = StageBatch::new(batch.clone(), 1000);
        let ctx = create_test_context();

        let result = stage.process(input, &ctx).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 4); // All rows match
    }

    #[tokio::test]
    async fn test_target_table_passthrough() {
        let filter = CompiledFilter::parse("status = 'active'").unwrap();
        let stage = RowFilterStage {
            filter,
            target_table: Some("other_table".to_string()),
        };

        let batch = create_test_batch();
        let input = StageBatch::named("my_table", batch.clone(), 1000);
        let ctx = create_test_context();

        let result = stage.process(input, &ctx).await.unwrap();

        // Should pass through unchanged because table name doesn't match
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 4); // All original rows
        assert_eq!(result[0].table_name.as_deref(), Some("my_table"));
    }

    #[tokio::test]
    async fn test_target_table_match_with_filter() {
        let filter = CompiledFilter::parse("status = 'active'").unwrap();
        let stage = RowFilterStage {
            filter,
            target_table: Some("my_table".to_string()),
        };

        let batch = create_test_batch();
        let input = StageBatch::named("my_table", batch, 1000);
        let ctx = create_test_context();

        let result = stage.process(input, &ctx).await.unwrap();

        // Should apply filter because table name matches
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 2); // Only "active" rows
        assert_eq!(result[0].table_name.as_deref(), Some("my_table"));
    }

    #[tokio::test]
    async fn test_target_table_none_always_filters() {
        let filter = CompiledFilter::parse("status = 'active'").unwrap();
        let stage = RowFilterStage {
            filter,
            target_table: None,
        };

        let batch = create_test_batch();
        let input = StageBatch::named("any_table", batch, 1000);
        let ctx = create_test_context();

        let result = stage.process(input, &ctx).await.unwrap();

        // Should filter regardless of table name when target_table is None
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 2); // Only "active" rows
    }
}
