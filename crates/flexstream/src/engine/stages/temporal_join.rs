//! Temporal (point-in-time) JOIN stage.
//!
//! For each row in the main batch, looks up the latest entry in the temporal
//! reference table with `record_ts <= row[target_ts_column]` (within `max_lag_secs`).
//! LEFT-join semantics: rows with no match get NULLs for the enriched columns.
//!
//! See `engine/temporal_join.rs` for the underlying TemporalLookupTable.

use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::temporal_join::TemporalLookupTable;

/// Configuration for a single temporal-join operation at runtime.
pub struct TemporalJoinOp {
    /// Human-readable alias (for logging).
    pub alias: String,
    /// The time-sorted lookup table (populated by a secondary Kafka consumer).
    pub lookup_table: Arc<TemporalLookupTable>,
    /// Column in the main batch used as the join key (e.g. macaddr).
    pub join_key_column: String,
    /// Column in the main batch carrying the target timestamp for point-in-time
    /// alignment (e.g. record_ts). Must be Int64.
    pub target_ts_column: String,
    /// Maximum allowed lag between target_ts and the chosen entry's record_ts
    /// (in seconds). Probes that find an entry older than this return None →
    /// LEFT-join NULLs.
    pub max_lag_secs: i64,
    /// Optional `prefer_match` tie-break between the entries just before and just
    /// after target_ts. `None` keeps plain nearest-entry selection.
    pub prefer_match: Option<PreferMatch>,
}

/// Prefer the neighbouring entry whose lookup value at `value_idx` equals the row's
/// `left_column` value (e.g. NDR carrier_id == row bsid).
pub struct PreferMatch {
    /// Column in the main batch to compare (e.g. bsid).
    pub left_column: String,
    /// Index of the compared column within the lookup table's `select` columns.
    pub value_idx: usize,
}

/// Post-merge / post-aggregation temporal JOIN stage.
pub struct TemporalJoinStage {
    pub joins: Vec<TemporalJoinOp>,
}

#[async_trait]
impl Stage for TemporalJoinStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let mut batch = input.batch;

        for op in &self.joins {
            let key_idx = batch
                .schema()
                .index_of(&op.join_key_column)
                .map_err(|_| anyhow::anyhow!(
                    "TemporalJoin key column '{}' not found in batch schema",
                    op.join_key_column
                ))?;
            let ts_idx = batch
                .schema()
                .index_of(&op.target_ts_column)
                .map_err(|_| anyhow::anyhow!(
                    "TemporalJoin target_ts column '{}' not found in batch schema",
                    op.target_ts_column
                ))?;
            let prefer = match &op.prefer_match {
                Some(pm) => {
                    let left_idx = batch
                        .schema()
                        .index_of(&pm.left_column)
                        .map_err(|_| anyhow::anyhow!(
                            "TemporalJoin prefer_match column '{}' not found in batch schema",
                            pm.left_column
                        ))?;
                    Some((left_idx, pm.value_idx))
                }
                None => None,
            };
            batch = op
                .lookup_table
                .enrich(&batch, key_idx, ts_idx, op.max_lag_secs, prefer)?;
        }

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "temporal_join" }
}
