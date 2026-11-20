//! Post-aggregation JOIN stage — stream and dimension JOINs.

use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;

use crate::engine::join::LookupTable;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Join configuration for a single JOIN operation.
pub struct JoinOp {
    /// Alias for logging.
    pub alias: String,
    /// The lookup table (stream or dimension).
    pub lookup_table: Arc<LookupTable>,
    /// Column name used as the join key.
    pub join_key_column: String,
}

/// Post-aggregation JOIN stage.
///
/// Applies one or more LEFT JOINs against stream or dimension lookup tables.
/// JOINs are applied in sequence on the same batch.
/// Uses `LookupTable::enrich(&batch, col_idx)` — the existing enrichment API.
pub struct JoinStage {
    pub joins: Vec<JoinOp>,
}

#[async_trait]
impl Stage for JoinStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let mut batch = input.batch;

        for join_op in &self.joins {
            let key_idx = batch.schema().index_of(&join_op.join_key_column)
                .map_err(|_| anyhow::anyhow!(
                    "JOIN key column '{}' not found in batch schema",
                    join_op.join_key_column
                ))?;
            batch = join_op.lookup_table.enrich(&batch, key_idx)?;
        }

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "join" }
}
