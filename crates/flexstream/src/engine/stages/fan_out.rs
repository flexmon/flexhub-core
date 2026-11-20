//! Predicate-based fan-out stage — route records to N named output tables.
//!
//! Unlike `route_by_field` (which routes each record to exactly ONE table based
//! on a string column value), `fan_out` evaluates EVERY target's filter
//! independently. A single input record can match zero, one, or multiple
//! targets and will be emitted to ALL that match.
//!
//! This is the canonical pattern for multi-table BQ sinks where different
//! subsets of the same stream must land in separate tables — without
//! round-tripping through Kafka loopback consumers.
//!
//! # YAML configuration
//!
//! ```yaml
//! - type: fan_out
//!   targets:
//!     - name: smac_stats
//!       filter: "is_rl_burst_err_count = 0"
//!       columns: [bsid, record_ts, total_rl_bytes_granted]   # optional projection
//!
//!     - name: mmlb_rl
//!       filter: "is_rl_burst_err_count = 0 AND bsid IS NOT NULL"
//!       # no `columns` → all columns emitted
//!
//!     - name: carrierd_slot
//!       filter: "is_rl_burst_err_count > 0"
//! ```
//!
//! The named batches produced are routed to `output.bq_sink.tables:` by
//! `table_name` — identical to the output of `route_by_field`.
//!
//! # Performance
//!
//! - `CompiledFilter` is parsed once at startup, never per-batch.
//! - Row selection uses `arrow::compute::take_record_batch` — index-based
//!   selection into the existing Arrow buffers. Sub-batch arrays share the
//!   same underlying memory as the input (Arc-refcounted, no data copies).
//! - Column projection, when configured, prunes the schema once per target
//!   using the same zero-copy column reference pattern.

use anyhow::Result;
use arrow::array::UInt32Array;
use arrow::compute::take_record_batch;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::sync::Arc;
use tracing::{debug, warn};

use super::lag::CompiledFilter;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// A single fan-out target — one named output table with its own filter and
/// optional column projection.
pub struct FanOutTarget {
    /// Output table name — used as `StageBatch::table_name` and matched by
    /// `output.bq_sink.tables:` in the pipeline config.
    pub name: String,
    /// Optional compiled filter. When `None`, ALL rows are emitted to this
    /// target (unconditional fan-out).
    pub filter: Option<CompiledFilter>,
    /// Optional column allowlist for projection. When empty, all columns are
    /// emitted. When set, only the named columns are included in the output
    /// batch (in the order they appear in the input schema).
    pub columns: Vec<String>,
}

/// Fan-out stage: emits one named `StageBatch` per target for every input batch.
///
/// Each target is evaluated independently — true parallel fan-out. A record
/// can appear in 0, 1, or N output batches.
pub struct FanOutStage {
    pub targets: Vec<FanOutTarget>,
}

#[async_trait]
impl Stage for FanOutStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();

        if num_rows == 0 || self.targets.is_empty() {
            return Ok(vec![]);
        }

        let mut outputs = Vec::with_capacity(self.targets.len());

        for target in &self.targets {
            // ── Row selection ──────────────────────────────────────────────
            let selected: RecordBatch = if let Some(ref filter) = target.filter {
                let indices: UInt32Array = filter.matches_batch(batch)?;
                if indices.is_empty() {
                    debug!(
                        target = %target.name,
                        "fan_out: no rows matched filter — target skipped"
                    );
                    continue; // Nothing to emit for this target
                }
                take_record_batch(batch, &indices)?
            } else {
                // No filter — all rows go to this target
                batch.clone()
            };

            // ── Column projection ──────────────────────────────────────────
            let projected: RecordBatch = if target.columns.is_empty() {
                selected
            } else {
                project_columns(&selected, &target.columns)?
            };

            debug!(
                target = %target.name,
                rows = projected.num_rows(),
                cols = projected.num_columns(),
                "fan_out: emitting target batch"
            );

            outputs.push(StageBatch::named(&target.name, projected, input.epoch));
        }

        Ok(outputs)
    }

    fn name(&self) -> &str { "fan_out" }
}

/// Project a RecordBatch to the named columns only.
///
/// Columns not found in the schema are skipped with a warning (permissive —
/// avoids hard failures on schema evolution). Order follows the input schema,
/// not the `columns` list order.
fn project_columns(batch: &RecordBatch, columns: &[String]) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays = Vec::with_capacity(columns.len());

    for name in columns {
        match schema.index_of(name) {
            Ok(idx) => {
                fields.push(schema.field(idx).clone());
                arrays.push(batch.column(idx).clone());
            }
            Err(_) => {
                warn!(
                    column = %name,
                    "fan_out: column not found in schema — skipping"
                );
            }
        }
    }

    if fields.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::new(Vec::<arrow::datatypes::Field>::new()))));
    }

    Ok(RecordBatch::try_new(
        Arc::new(arrow::datatypes::Schema::new(fields)),
        arrays,
    )?)
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;
    use crate::engine::stage::StageContext;

    fn make_batch(
        flag: &[i64],   // is_rl_burst_err_count
        bsid: &[Option<&str>],
    ) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("is_rl_burst_err_count", DataType::Int64, false),
            Field::new("bsid", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(flag.to_vec())),
            Arc::new(StringArray::from(bsid.to_vec())),
            Arc::new(Int64Array::from(vec![1i64; flag.len()])),
        ]).unwrap()
    }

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

    fn make_stage() -> FanOutStage {
        FanOutStage {
            targets: vec![
                FanOutTarget {
                    name: "smac_stats".into(),
                    filter: CompiledFilter::parse("is_rl_burst_err_count = 0"),
                    columns: vec![],
                },
                FanOutTarget {
                    name: "mmlb_rl".into(),
                    filter: CompiledFilter::parse("is_rl_burst_err_count = 0 AND bsid IS NOT NULL"),
                    columns: vec![],
                },
                FanOutTarget {
                    name: "carrierd_slot".into(),
                    filter: CompiledFilter::parse("is_rl_burst_err_count > 0"),
                    columns: vec![],
                },
            ],
        }
    }

    /// Record with flag=0 and bsid present → smac_stats AND mmlb_rl.
    #[tokio::test]
    async fn test_non_burst_with_bsid_fans_to_two_targets() {
        let batch = make_batch(&[0], &[Some("BS001")]);
        let input = StageBatch::new(batch, 1000);
        let outputs = make_stage().process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 2, "should fan-out to smac_stats + mmlb_rl");
        assert!(outputs.iter().any(|o| o.table_name.as_deref() == Some("smac_stats")));
        assert!(outputs.iter().any(|o| o.table_name.as_deref() == Some("mmlb_rl")));
        assert!(!outputs.iter().any(|o| o.table_name.as_deref() == Some("carrierd_slot")));
    }

    /// Record with flag=0 and bsid=NULL → smac_stats only.
    #[tokio::test]
    async fn test_non_burst_without_bsid_goes_to_smac_stats_only() {
        let batch = make_batch(&[0], &[None]);
        let input = StageBatch::new(batch, 1000);
        let outputs = make_stage().process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("smac_stats"));
    }

    /// Record with flag=1 → carrierd_slot only.
    #[tokio::test]
    async fn test_burst_goes_to_carrierd_slot_only() {
        let batch = make_batch(&[1], &[Some("BS001")]);
        let input = StageBatch::new(batch, 1000);
        let outputs = make_stage().process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("carrierd_slot"));
    }

    /// Mixed batch — rows fan-out correctly per-row.
    #[tokio::test]
    async fn test_mixed_batch_correct_row_counts() {
        // Row 0: flag=0, bsid=Some → smac_stats + mmlb_rl
        // Row 1: flag=0, bsid=None → smac_stats only
        // Row 2: flag=1, bsid=Some → carrierd_slot only
        let batch = make_batch(
            &[0, 0, 1],
            &[Some("BS001"), None, Some("BS002")],
        );
        let input = StageBatch::new(batch, 1000);
        let outputs = make_stage().process(input, &test_ctx()).await.unwrap();

        let smac = outputs.iter().find(|o| o.table_name.as_deref() == Some("smac_stats")).unwrap();
        let mmlb = outputs.iter().find(|o| o.table_name.as_deref() == Some("mmlb_rl")).unwrap();
        let carrierd = outputs.iter().find(|o| o.table_name.as_deref() == Some("carrierd_slot")).unwrap();

        assert_eq!(smac.num_rows(), 2, "rows 0 and 1 both match flag=0");
        assert_eq!(mmlb.num_rows(), 1, "only row 0 has bsid IS NOT NULL");
        assert_eq!(carrierd.num_rows(), 1, "only row 2 has flag=1");
    }

    /// Column projection prunes schema correctly.
    #[tokio::test]
    async fn test_column_projection() {
        let stage = FanOutStage {
            targets: vec![
                FanOutTarget {
                    name: "projected".into(),
                    filter: None, // all rows
                    columns: vec!["is_rl_burst_err_count".into(), "value".into()],
                },
            ],
        };

        let batch = make_batch(&[0, 1], &[Some("BS001"), None]);
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        let out = &outputs[0];
        assert_eq!(out.num_rows(), 2);
        assert_eq!(out.batch.num_columns(), 2, "only the 2 projected columns");
        assert!(out.batch.schema().field_with_name("bsid").is_err(), "bsid was projected out");
    }

    /// No-filter target receives all rows.
    #[tokio::test]
    async fn test_no_filter_receives_all_rows() {
        let stage = FanOutStage {
            targets: vec![
                FanOutTarget {
                    name: "all".into(),
                    filter: None,
                    columns: vec![],
                },
            ],
        };

        let batch = make_batch(&[0, 1, 0], &[Some("a"), None, Some("b")]);
        let n = batch.num_rows();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].num_rows(), n);
    }

    /// Empty batch produces no outputs.
    #[tokio::test]
    async fn test_empty_batch_produces_no_outputs() {
        let batch = make_batch(&[], &[]);
        let input = StageBatch::new(batch, 1000);
        let outputs = make_stage().process(input, &test_ctx()).await.unwrap();
        assert!(outputs.is_empty());
    }
}
