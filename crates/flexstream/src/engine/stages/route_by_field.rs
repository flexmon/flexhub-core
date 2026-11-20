//! Field-value routing stage — fan-out by string column value.
//!
//! Splits a flat stream of records into named sub-tables based on the unique
//! values of a single string column. Each unique value produces a separate
//! `StageBatch` with `table_name` set to that value, enabling downstream
//! stages (map_extract, lag, derive) and the BQ sink to operate per-type.
//!
//! Performance: uses `arrow::compute::take` — index-based selection into the
//! existing Arrow buffers. No row-by-row copies; the sub-batch arrays share
//! the same underlying memory as the input batch.

use anyhow::Result;
use arrow::array::{Array, Int64Array, StringArray, UInt32Array};
use arrow::compute;
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use tracing::warn;

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Routes records into named sub-tables by a string field value.
///
/// Three modes depending on `known_values` and `fallback`:
///
/// | `known_values` | `fallback` | Behavior |
/// |----------------|-----------|----------|
/// | empty          | —         | Route all unique values (cardinality risk) |
/// | set            | absent    | Only listed values emitted; others dropped |
/// | set            | set       | Listed values routed; others go to fallback |
pub struct RouteByFieldStage {
    /// Column name to partition on (must be Utf8 / StringArray).
    pub field: String,
    /// Whitelist of accepted values as a HashSet for O(1) per-row lookup.
    /// Empty = route all unique values.
    pub known_values: HashSet<String>,
    /// Table name for values not in `known_values`. If `None`, unknown values
    /// are dropped silently (a warning is emitted once per batch).
    pub fallback: Option<String>,
    /// Optional table name for an additional un-split copy of the full batch.
    /// When set, a clone of the entire input batch is emitted as a named sub-table
    /// in addition to the per-value fan-out batches.
    pub also_emit_unified: Option<String>,
    /// Optional table guard. When set, only batches whose `table_name` matches
    /// this value are routed; all others pass through unchanged.
    pub target_table: Option<String>,
}

#[async_trait]
impl Stage for RouteByFieldStage {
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
        let batch = &input.batch;
        let schema = batch.schema();

        // Locate the routing column — pass through unchanged if absent.
        let col_idx = match schema.index_of(&self.field) {
            Ok(i) => i,
            Err(_) => {
                warn!(
                    field = %self.field,
                    "route_by_field: column not found in schema — passing batch through"
                );
                return Ok(vec![input]);
            }
        };

        let col = batch.column(col_idx);
        let num_rows = batch.num_rows();
        let use_whitelist = !self.known_values.is_empty();

        // Group row indices by field value.
        // Output batch order is HashMap-iteration order (arbitrary but stable within a run).
        // Downstream stages route by table_name, not position, so ordering doesn't matter.
        let mut groups: HashMap<String, Vec<u32>> = HashMap::new();
        let mut fallback_rows: Vec<u32> = Vec::new();
        let mut dropped = 0usize;

        // Try String array first (most common case)
        if let Some(str_arr) = col.as_any().downcast_ref::<StringArray>() {
            for i in 0..num_rows {
                if str_arr.is_null(i) {
                    match &self.fallback {
                        Some(_) => fallback_rows.push(i as u32),
                        None => dropped += 1,
                    }
                    continue;
                }

                let val = str_arr.value(i);

                if use_whitelist {
                    if self.known_values.contains(val) {
                        groups.entry(val.to_string()).or_default().push(i as u32);
                    } else {
                        match &self.fallback {
                            Some(_) => fallback_rows.push(i as u32),
                            None => dropped += 1,
                        }
                    }
                } else {
                    groups.entry(val.to_string()).or_default().push(i as u32);
                }
            }
        }
        // Support Int64 arrays (e.g. __source_index__)
        else if let Some(int_arr) = col.as_any().downcast_ref::<Int64Array>() {
            for i in 0..num_rows {
                if int_arr.is_null(i) {
                    match &self.fallback {
                        Some(_) => fallback_rows.push(i as u32),
                        None => dropped += 1,
                    }
                    continue;
                }

                let val = int_arr.value(i).to_string();

                if use_whitelist {
                    if self.known_values.contains(val.as_str()) {
                        groups.entry(val).or_default().push(i as u32);
                    } else {
                        match &self.fallback {
                            Some(_) => fallback_rows.push(i as u32),
                            None => dropped += 1,
                        }
                    }
                } else {
                    groups.entry(val).or_default().push(i as u32);
                }
            }
        }
        // Unsupported type
        else {
            warn!(
                field = %self.field,
                data_type = ?col.data_type(),
                "route_by_field: column is not Utf8 or Int64 — passing batch through"
            );
            return Ok(vec![input]);
        }

        if dropped > 0 {
            warn!(
                field = %self.field,
                dropped,
                "route_by_field: dropped rows with unknown/null values (no fallback configured)"
            );
        }

        // Build output batches — one per unique value, plus optional fallback.
        let mut outputs = Vec::with_capacity(groups.len() + 1);

        for (value, indices) in groups {
            let index_arr = UInt32Array::from(indices);
            let sub_batch = compute::take_record_batch(batch, &index_arr)?;
            outputs.push(StageBatch::named(value, sub_batch, input.epoch));
        }

        if let Some(ref fallback_name) = self.fallback {
            if !fallback_rows.is_empty() {
                let index_arr = UInt32Array::from(fallback_rows);
                let sub_batch = compute::take_record_batch(batch, &index_arr)?;
                outputs.push(StageBatch::named(fallback_name, sub_batch, input.epoch));
            }
        }

        // Emit an additional un-split copy of the full batch if configured.
        // Arrow RecordBatch is Arc-backed — clone is pointer-copy, not data-copy.
        if let Some(ref unified_name) = self.also_emit_unified {
            outputs.push(StageBatch::named(unified_name, batch.clone(), input.epoch));
        }

        Ok(outputs)
    }

    fn name(&self) -> &str { "route_by_field" }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;
    use crate::engine::stage::StageContext;

    fn make_batch(names: &[&str], values: &[i64]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Int64, false),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(names.to_vec())),
            Arc::new(Int64Array::from(values.to_vec())),
        ])
        .unwrap()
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

    #[tokio::test]
    async fn test_route_all_unique_values() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: HashSet::new(),
            fallback: None,
            also_emit_unified: None,
                    target_table: None,
        };

        let batch = make_batch(
            &["cpu_usage", "disk_full", "cpu_usage", "network_error"],
            &[1, 2, 3, 4],
        );
        let input = StageBatch::new(batch, 1000);
        let mut outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 3);
        outputs.sort_by(|a, b| a.table_name.cmp(&b.table_name));

        let cpu = outputs.iter().find(|o| o.table_name.as_deref() == Some("cpu_usage")).unwrap();
        assert_eq!(cpu.num_rows(), 2);

        let disk = outputs.iter().find(|o| o.table_name.as_deref() == Some("disk_full")).unwrap();
        assert_eq!(disk.num_rows(), 1);

        let net = outputs.iter().find(|o| o.table_name.as_deref() == Some("network_error")).unwrap();
        assert_eq!(net.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_whitelist_drops_unknown() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage", "disk_full"].iter().map(|s| s.to_string()).collect(),
            fallback: None,
            also_emit_unified: None,
                    target_table: None,
        };

        let batch = make_batch(
            &["cpu_usage", "unknown_event", "disk_full", "another_unknown"],
            &[1, 2, 3, 4],
        );
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 2);
        assert!(outputs.iter().any(|o| o.table_name.as_deref() == Some("cpu_usage")));
        assert!(outputs.iter().any(|o| o.table_name.as_deref() == Some("disk_full")));
        assert!(!outputs.iter().any(|o| o.table_name.as_deref() == Some("unknown_event")));
    }

    #[tokio::test]
    async fn test_whitelist_with_fallback() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage"].iter().map(|s| s.to_string()).collect(),
            fallback: Some("other_events".into()),
            also_emit_unified: None,
                    target_table: None,
        };

        let batch = make_batch(
            &["cpu_usage", "unknown_a", "cpu_usage", "unknown_b"],
            &[1, 2, 3, 4],
        );
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 2);

        let cpu = outputs.iter().find(|o| o.table_name.as_deref() == Some("cpu_usage")).unwrap();
        assert_eq!(cpu.num_rows(), 2);

        let other = outputs.iter().find(|o| o.table_name.as_deref() == Some("other_events")).unwrap();
        assert_eq!(other.num_rows(), 2);
    }

    #[tokio::test]
    async fn test_missing_column_passthrough() {
        let stage = RouteByFieldStage {
            field: "nonexistent".into(),
            known_values: HashSet::new(),
            fallback: None,
            also_emit_unified: None,
                    target_table: None,
        };

        let batch = make_batch(&["cpu_usage"], &[1]);
        let num_rows = batch.num_rows();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Should pass through with table_name=None
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name, None);
        assert_eq!(outputs[0].num_rows(), num_rows);
    }

    #[tokio::test]
    async fn test_all_rows_same_value() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: HashSet::new(),
            fallback: None,
            also_emit_unified: None,
                    target_table: None,
        };

        let batch = make_batch(&["cpu_usage", "cpu_usage", "cpu_usage"], &[1, 2, 3]);
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("cpu_usage"));
        assert_eq!(outputs[0].num_rows(), 3);
    }

    #[tokio::test]
    async fn test_empty_batch() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: HashSet::new(),
            fallback: None,
            also_emit_unified: None,
                    target_table: None,
        };

        let batch = make_batch(&[], &[]);
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        assert_eq!(outputs.len(), 0);
    }

    #[tokio::test]
    async fn test_null_values_routed_to_fallback() {
        // NULL values in the routing column should land in the fallback table,
        // not be silently dropped, when a fallback is configured.
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage"].iter().map(|s| s.to_string()).collect(),
            fallback: Some("other_events".into()),
            also_emit_unified: None,
                    target_table: None,
        };

        // Build a batch with explicit NULLs in the nullable routing column.
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),  // nullable
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![
                Some("cpu_usage"),
                None,               // NULL → fallback
                Some("cpu_usage"),
                None,               // NULL → fallback
            ])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        ])
        .unwrap();

        let total_rows = batch.num_rows();
        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Expect exactly two output batches: cpu_usage and other_events.
        assert_eq!(outputs.len(), 2);

        let cpu = outputs.iter().find(|o| o.table_name.as_deref() == Some("cpu_usage")).unwrap();
        assert_eq!(cpu.num_rows(), 2);

        let fallback = outputs.iter().find(|o| o.table_name.as_deref() == Some("other_events")).unwrap();
        assert_eq!(fallback.num_rows(), 2, "both NULL rows should land in the fallback table");

        // No rows lost.
        let total_out: usize = outputs.iter().map(|o| o.num_rows()).sum();
        assert_eq!(total_out, total_rows);
    }

    #[tokio::test]
    async fn test_null_values_dropped_without_fallback() {
        // NULL values should be silently dropped (counted in warning) when no
        // fallback is configured, not cause a panic or incorrect routing.
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage"].iter().map(|s| s.to_string()).collect(),
            fallback: None,
            also_emit_unified: None,
                    target_table: None,
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),  // nullable
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec![
                Some("cpu_usage"),
                None,               // NULL → dropped (no fallback)
                Some("cpu_usage"),
            ])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ])
        .unwrap();

        let input = StageBatch::new(batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Only the cpu_usage sub-table should be emitted; the NULL row is dropped.
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("cpu_usage"));
        assert_eq!(outputs[0].num_rows(), 2);
    }

    #[tokio::test]
    async fn test_also_emit_unified() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage", "disk_full"].iter().map(|s| s.to_string()).collect(),
            fallback: None,
            also_emit_unified: Some("unified".into()),
            target_table: None,
        };

        let batch = make_batch(
            &["cpu_usage", "disk_full", "cpu_usage"],
            &[1, 2, 3],
        );
        let input = StageBatch::new(batch.clone(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Should have: cpu_usage (2 rows) + disk_full (1 row) + unified (3 rows)
        assert_eq!(outputs.len(), 3);

        let cpu = outputs.iter().find(|o| o.table_name.as_deref() == Some("cpu_usage")).unwrap();
        assert_eq!(cpu.num_rows(), 2);

        let disk = outputs.iter().find(|o| o.table_name.as_deref() == Some("disk_full")).unwrap();
        assert_eq!(disk.num_rows(), 1);

        let unified = outputs.iter().find(|o| o.table_name.as_deref() == Some("unified")).unwrap();
        assert_eq!(unified.num_rows(), 3, "unified batch should contain all input rows");
    }

    #[tokio::test]
    async fn test_target_table_passthrough() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage"].iter().map(|s| s.to_string()).collect(),
            fallback: None,
            also_emit_unified: None,
            target_table: Some("metrics".to_string()),
        };

        let batch = make_batch(&["cpu_usage", "disk_full"], &[1, 2]);
        let input = StageBatch::named("other_table", batch.clone(), 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Should pass through unchanged because table name doesn't match
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].table_name.as_deref(), Some("other_table"));
        assert_eq!(outputs[0].num_rows(), 2); // All rows preserved
    }

    #[tokio::test]
    async fn test_target_table_match_routes_normally() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage", "disk_full"].iter().map(|s| s.to_string()).collect(),
            fallback: None,
            also_emit_unified: None,
            target_table: Some("metrics".to_string()),
        };

        let batch = make_batch(&["cpu_usage", "disk_full", "cpu_usage"], &[1, 2, 3]);
        let input = StageBatch::named("metrics", batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Should route normally because table name matches
        assert_eq!(outputs.len(), 2);

        let cpu = outputs.iter().find(|o| o.table_name.as_deref() == Some("cpu_usage")).unwrap();
        assert_eq!(cpu.num_rows(), 2);

        let disk = outputs.iter().find(|o| o.table_name.as_deref() == Some("disk_full")).unwrap();
        assert_eq!(disk.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_target_table_none_always_routes() {
        let stage = RouteByFieldStage {
            field: "name".into(),
            known_values: ["cpu_usage"].iter().map(|s| s.to_string()).collect(),
            fallback: None,
            also_emit_unified: None,
            target_table: None,
        };

        let batch = make_batch(&["cpu_usage", "other"], &[1, 2]);
        let input = StageBatch::named("any_table", batch, 1000);
        let outputs = stage.process(input, &test_ctx()).await.unwrap();

        // Should route regardless of table name when target_table is None
        assert_eq!(outputs.len(), 1); // cpu_usage only (other goes to fallback=None)
        assert_eq!(outputs[0].table_name.as_deref(), Some("cpu_usage"));
        assert_eq!(outputs[0].num_rows(), 1);
    }
}
