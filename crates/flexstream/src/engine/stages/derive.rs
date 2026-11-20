//! Derived columns stage — arithmetic expressions on output batch.

use anyhow::Result;
use async_trait::async_trait;

use crate::config::pipeline::DeriveConfig;
use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::derive;

/// Derive stage.
///
/// Evaluates derived column expressions (arithmetic on existing columns).
/// Typically the last stage before encoding.
pub struct DeriveStage {
    /// If set, only process batches whose table_name matches; pass others through unchanged.
    pub target_table: Option<String>,
    pub columns: Vec<DeriveConfig>,
}

#[async_trait]
impl Stage for DeriveStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Target table filter — pass through batches with a different (or absent) table_name.
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        if self.columns.is_empty() {
            return Ok(vec![input]);
        }

        let output = derive::apply_derive(&input.batch, &self.columns)?;
        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "derive" }
}
