//! Expression evaluation stage — arithmetic/IF-ELSE expressions.
//!
//! Used for both pre-aggregation and post-aggregation expressions.
//! The expression engine is the same (`post_agg::apply_post_aggregation`),
//! the position in the chain determines when it runs.

use anyhow::Result;
use arrow::array::Array;
use async_trait::async_trait;

use crate::config::pipeline::PostAggExpression;
use crate::engine::post_agg;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Expression evaluation stage.
///
/// Evaluates derived columns using arithmetic, IF/ELSE, and column references.
/// Supports chained references (each expression can reference prior results).
/// When `target_table` is set, only batches whose table_name matches are
/// processed; all others pass through unchanged (same semantics as DeriveStage).
pub struct ExpressionStage {
    pub columns: Vec<PostAggExpression>,
    pub target_table: Option<String>,
}

#[async_trait]
impl Stage for ExpressionStage {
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

        if self.columns.is_empty() {
            return Ok(vec![input]);
        }

        let output = post_agg::apply_post_aggregation(&input.batch, &self.columns)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "expression" }
}
