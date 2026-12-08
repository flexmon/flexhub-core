use anyhow::Result;
use arrow::array::*;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Module-wide latch so the "no __kafka_timestamp__ — falling back to wall clock"
/// warning only fires once per pod lifetime instead of per batch.
static WALL_CLOCK_FALLBACK_WARNED: AtomicBool = AtomicBool::new(false);

/// Resolve the event-time stamp (epoch seconds) to associate with state writes
/// from this batch. Prefers max(`__kafka_timestamp__`) across the batch's rows;
/// falls back to wall clock if the column is absent, all-null, or not Int64.
///
/// Returns seconds so it can be compared directly against `flushed_epoch`
/// in `evict_state(flushed_epoch)`.
pub(crate) fn batch_event_secs(batch: &RecordBatch) -> i64 {
    if let Ok(idx) = batch.schema().index_of("__kafka_timestamp__") {
        if let Some(arr) = batch.column(idx).as_any().downcast_ref::<Int64Array>() {
            let mut max_ms: Option<i64> = None;
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    let v = arr.value(i);
                    max_ms = Some(max_ms.map_or(v, |m| m.max(v)));
                }
            }
            if let Some(ms) = max_ms {
                return ms / 1000;
            }
        }
    }
    if !WALL_CLOCK_FALLBACK_WARNED.swap(true, Ordering::Relaxed) {
        warn!(
            "State TTL: __kafka_timestamp__ missing/empty on a batch — falling back to wall clock. \
             This will only be logged once; expect mis-eviction during backfill/replay."
        );
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Direct state update stage — per-record state updates without aggregation.
///
/// Updates state immediately for each record based on source_tag routing.
/// Does NOT emit output records.
pub struct DirectStateUpdateStage {
    pub target_table: Option<String>,
    pub key_columns: Vec<String>,
    pub updates: Vec<DirectUpdate>,
    pub state: Arc<DashMap<String, StateRecord>>,
    /// Named state table to write instead of `state` (`state_table:` in YAML).
    pub table: Option<Arc<crate::state::table::StateTable>>,
    /// Forward batches that match no update instead of dropping them.
    pub pass_through_unmatched: bool,
}

#[derive(Clone)]
pub struct DirectUpdate {
    pub source_tag: String,
    /// When set, matches batches by `__source_index__` instead of the legacy tag.
    pub source_index: Option<i64>,
    pub state_fields: Vec<StateFieldUpdate>,
}

#[derive(Clone)]
pub struct StateFieldUpdate {
    pub field: String,
    pub output: String,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct StateRecord {
    pub fields: std::collections::HashMap<String, StateValue>,
    /// Event-time of the most recent write to this entry, in epoch seconds
    /// (derived from `__kafka_timestamp__`). Used by the pipeline-level TTL
    /// evictor in `pipeline.rs` to drop entries older than
    /// `flushed_epoch - shared_state_ttl_secs`.
    pub last_seen_secs: i64,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum StateValue {
    Int64(i64),
    Float64(f64),
    String(String),
}

#[async_trait]
impl Stage for DirectStateUpdateStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        // Target table filter
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target) {
                return Ok(vec![input]);
            }
        }

        // Batches are single-source, so the first row's __source_index__ names the source.
        let source_index = extract_source_index(&input.batch);
        let source_tag = legacy_source_tag(source_index);
        let update_spec = self.updates.iter().find(|u| match u.source_index {
            Some(i) => source_index == Some(i),
            None => u.source_tag == source_tag,
        });

        match update_spec {
            Some(spec) => {
                self.update_state(&input.batch, spec)?;
                debug!(source_index = ?source_index, source_tag = %spec.source_tag, rows = input.batch.num_rows(), state_size = self.state.len(), "DirectStateUpdate applied");
            }
            None => {
                debug!(source_index = ?source_index, source_tag = %source_tag, "DirectStateUpdate: no update matches this batch");
                if self.pass_through_unmatched {
                    return Ok(vec![input]);
                }
            }
        }

        // State-only stage: matched batches are consumed.
        Ok(vec![])
    }

    fn name(&self) -> &str { "direct_state_update" }

    /// `role` is a `source_tag`: snapshot rows go through that tag's field mapping.
    fn check_state_seed(&self, role: &str) -> Result<()> {
        if self.updates.iter().any(|u| u.source_tag == role) {
            return Ok(());
        }
        anyhow::bail!(
            "direct_state_update: role must be one of its source_tags {:?}, got `{}`",
            self.updates.iter().map(|u| &u.source_tag).collect::<Vec<_>>(),
            role
        )
    }

    async fn seed_state(&self, role: &str, _table: &str, batch: &RecordBatch) -> Result<()> {
        self.check_state_seed(role)?;
        let spec = self.updates.iter().find(|u| u.source_tag == role).unwrap();
        self.update_state(batch, spec)
    }
}

impl DirectStateUpdateStage {
    fn update_state(&self, batch: &RecordBatch, spec: &DirectUpdate) -> Result<()> {
        if let Some(table) = &self.table {
            let fields: Vec<(String, String)> =
                spec.state_fields.iter().map(|f| (f.field.clone(), f.output.clone())).collect();
            table.merge_batch(batch, &self.key_columns, &fields)?;
            return Ok(());
        }
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        // ✅ Pre-resolve key column indices ONCE
        let mut key_indices = Vec::with_capacity(self.key_columns.len());
        for col in &self.key_columns {
            key_indices.push(batch.schema().index_of(col)?);
        }

        // Build keys for each row
        let mut keys = Vec::with_capacity(num_rows);
        for row_idx in 0..num_rows {
            let mut key_parts = Vec::with_capacity(self.key_columns.len());
            for &col_idx in &key_indices {
                let col = batch.column(col_idx);
                let val = extract_string_value(col, row_idx);
                key_parts.push(val);
            }
            keys.push(key_parts.join(":"));
        }

        // Stamp once per batch — cheaper than per-row, and the few-second
        // resolution of `flushed_epoch` doesn't benefit from per-row precision.
        let batch_secs = batch_event_secs(batch);

        // Process each state field update
        for field_update in &spec.state_fields {
            let field_idx = match batch.schema().index_of(&field_update.field) {
                Ok(idx) => idx,
                Err(_) => {
                    warn!(
                        "DirectStateUpdate field not found field={:?} available_fields={:?}",
                        field_update.field,
                        batch.schema().fields().iter().map(|f| f.name()).collect::<Vec<_>>()
                    );
                    continue;
                }
            };
            let field_col = batch.column(field_idx);

            let mut updated_count = 0;
            let mut null_count = 0;
            let mut sample_value: Option<String> = None;
            let mut sample_key: Option<String> = None;

            // Update state for each row
            for (row_idx, key) in keys.iter().enumerate() {
                if field_col.is_null(row_idx) {
                    null_count += 1;
                    continue;
                }

                let state_value = extract_state_value(field_col, row_idx);

                if sample_value.is_none() {
                    sample_value = Some(format!("{:?}", state_value));
                    sample_key = Some(key.clone());
                }

                self.state.entry(key.clone()).and_modify(|record| {
                    record.fields.insert(field_update.output.clone(), state_value.clone());
                    // Take max so out-of-order batches don't pull last_seen_secs backwards.
                    if batch_secs > record.last_seen_secs {
                        record.last_seen_secs = batch_secs;
                    }
                }).or_insert_with(|| {
                    let mut fields = std::collections::HashMap::new();
                    fields.insert(field_update.output.clone(), state_value.clone());
                    StateRecord {
                        fields,
                        last_seen_secs: batch_secs,
                    }
                });
                updated_count += 1;
            }

            debug!(
                "DirectStateUpdate field processed field={:?} → output={:?} updated={} nulls={} sample_key={:?} sample_value={:?}",
                field_update.field,
                field_update.output,
                updated_count,
                null_count,
                sample_key,
                sample_value
            );
        }

        Ok(())
    }
}

/// Extract string value from any Arrow array type at given row index.
fn extract_string_value(col: &Arc<dyn arrow::array::Array>, row_idx: usize) -> String {
    use arrow::datatypes::DataType;

    if col.is_null(row_idx) {
        return "null".to_string();
    }

    match col.data_type() {
        DataType::Utf8 => {
            col.as_any().downcast_ref::<StringArray>().unwrap().value(row_idx).to_string()
        }
        DataType::Int64 => {
            col.as_any().downcast_ref::<Int64Array>().unwrap().value(row_idx).to_string()
        }
        DataType::Int32 => {
            col.as_any().downcast_ref::<Int32Array>().unwrap().value(row_idx).to_string()
        }
        DataType::Float64 => {
            col.as_any().downcast_ref::<Float64Array>().unwrap().value(row_idx).to_string()
        }
        _ => format!("<unsupported:{:?}>", col.data_type()),
    }
}

/// Extract StateValue from any Arrow array type at given row index.
fn extract_state_value(col: &Arc<dyn arrow::array::Array>, row_idx: usize) -> StateValue {
    use arrow::datatypes::DataType;

    match col.data_type() {
        DataType::Utf8 => {
            let val = col.as_any().downcast_ref::<StringArray>().unwrap().value(row_idx);
            StateValue::String(val.to_string())
        }
        DataType::Int64 => {
            let val = col.as_any().downcast_ref::<Int64Array>().unwrap().value(row_idx);
            StateValue::Int64(val)
        }
        DataType::Int32 => {
            let val = col.as_any().downcast_ref::<Int32Array>().unwrap().value(row_idx) as i64;
            StateValue::Int64(val)
        }
        DataType::Float64 => {
            let val = col.as_any().downcast_ref::<Float64Array>().unwrap().value(row_idx);
            StateValue::Float64(val)
        }
        _ => StateValue::String(format!("<unsupported:{:?}>", col.data_type())),
    }
}

/// First row's `__source_index__`, or `None` for a batch without one (snapshot rows).
fn extract_source_index(batch: &RecordBatch) -> Option<i64> {
    let idx = batch.schema().index_of("__source_index__").ok()?;
    let arr = batch.column(idx).as_any().downcast_ref::<Int64Array>()?;
    (arr.len() > 0 && !arr.is_null(0)).then(|| arr.value(0))
}

/// Tag for the two sources the original pipelines used; anything else is
/// `"unknown"`. New pipelines set `source_index` on the update instead.
fn legacy_source_tag(source_index: Option<i64>) -> &'static str {
    match source_index {
        Some(2) => "rldec_ut",
        Some(3) => "mcast",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    #[tokio::test]
    async fn seed_state_uses_the_role_as_source_tag() {
        let state = Arc::new(DashMap::new());
        let stage = DirectStateUpdateStage {
            target_table: None,
            key_columns: vec!["macaddr".to_string()],
            updates: vec![DirectUpdate {
                source_tag: "rldec_ut".to_string(),
                source_index: None,
                state_fields: vec![StateFieldUpdate {
                    field: "chip".to_string(),
                    output: "rl_chip_rate".to_string(),
                }],
            }],
            state: state.clone(),
            table: None,
            pass_through_unmatched: false,
        };
        // Snapshot rows have no __source_index__; the role picks the mapping.
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("macaddr", DataType::Utf8, false),
                Field::new("chip", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["m1", "m2"])),
                Arc::new(StringArray::from(vec!["c1", "c2"])),
            ],
        )
        .unwrap();

        assert!(stage.check_state_seed("mcast").is_err());
        stage.seed_state("rldec_ut", "snap", &batch).await.unwrap();

        assert_eq!(state.len(), 2);
        let m2 = state.get("m2").unwrap();
        match m2.fields.get("rl_chip_rate") {
            Some(StateValue::String(v)) => assert_eq!(v, "c2"),
            other => panic!("unexpected {:?}", other),
        };
    }

    fn union_batch(source_index: i64, macs: Vec<&str>, bsids: Vec<Option<&str>>) -> StageBatch {
        let n = macs.len();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("modem_mac", DataType::Utf8, false),
                Field::new("bsid", DataType::Utf8, true),
                Field::new("__source_index__", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(macs)),
                Arc::new(StringArray::from(bsids)),
                Arc::new(Int64Array::from(vec![source_index; n])),
            ],
        )
        .unwrap();
        StageBatch { table_name: None, batch, epoch: 0 }
    }

    /// An event source (union source 1) keeps a state table current while the
    /// primary source (index 0) flows on to the next stage.
    #[tokio::test]
    async fn event_source_updates_state_table_and_primary_passes_through() {
        let registry = crate::state::table::StateTableRegistry::build(&[serde_yaml::from_str(
            "name: modem_bsid\nkey: [modem_mac]\ncolumns: [bsid]",
        )
        .unwrap()])
        .unwrap();
        let table = registry.writer("modem_bsid", "test").unwrap();
        let stage = DirectStateUpdateStage {
            target_table: None,
            key_columns: vec!["modem_mac".to_string()],
            updates: vec![DirectUpdate {
                source_tag: "events".to_string(),
                source_index: Some(1),
                state_fields: vec![StateFieldUpdate { field: "bsid".to_string(), output: "bsid".to_string() }],
            }],
            state: Arc::new(DashMap::new()),
            table: Some(table.clone()),
            pass_through_unmatched: true,
        };
        let ctx = StageContext::test_default();

        let out = stage
            .process(union_batch(1, vec!["m1", "m2"], vec![Some("b1"), None]), &ctx)
            .await
            .unwrap();
        assert!(out.is_empty(), "event batches are consumed");
        // A null BSID (e.g. a terminate event) creates the row but never blanks a value.
        stage.process(union_batch(1, vec!["m1"], vec![None]), &ctx).await.unwrap();
        assert_eq!(table.len(), 2);
        let row = table.get("m1").unwrap().unwrap();
        assert!(matches!(&row[1], crate::engine::join::LookupValue::Utf8(v) if v == "b1"));

        let out = stage.process(union_batch(0, vec!["m1"], vec![Some("x")]), &ctx).await.unwrap();
        assert_eq!(out.len(), 1, "primary batch must reach the next stage");
        let row = table.get("m1").unwrap().unwrap();
        assert!(matches!(&row[1], crate::engine::join::LookupValue::Utf8(v) if v == "b1"), "primary rows never write state");
    }

    #[tokio::test]
    async fn unmatched_batches_are_dropped_unless_pass_through() {
        let mut stage = DirectStateUpdateStage {
            target_table: None,
            key_columns: vec!["modem_mac".to_string()],
            updates: vec![DirectUpdate {
                source_tag: "events".to_string(),
                source_index: Some(1),
                state_fields: vec![],
            }],
            state: Arc::new(DashMap::new()),
            table: None,
            pass_through_unmatched: false,
        };
        let ctx = StageContext::test_default();
        assert!(stage.process(union_batch(0, vec!["m1"], vec![Some("b")]), &ctx).await.unwrap().is_empty());
        stage.pass_through_unmatched = true;
        assert_eq!(stage.process(union_batch(0, vec!["m1"], vec![Some("b")]), &ctx).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_direct_state_update() {
        let state = Arc::new(DashMap::new());

        let stage = DirectStateUpdateStage {
            target_table: None,
            key_columns: vec!["macaddr".to_string(), "bsid".to_string()],
            updates: vec![
                DirectUpdate {
                    source_tag: "rldec_ut".to_string(),
                source_index: None,
                    state_fields: vec![
                        StateFieldUpdate {
                            field: "rl_chip_rate".to_string(),
                            output: "rl_chip_rate".to_string(),
                        },
                    ],
                },
            ],
            state: state.clone(),
            table: None,
            pass_through_unmatched: false,
        };

        // Create test batch. `extract_source_tag` reads __source_index__
        // (Int64) and maps 2 → "rldec_ut" — the legacy _source_tag string
        // column it used to read no longer exists.
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("bsid", DataType::Utf8, false),
            Field::new("rl_chip_rate", DataType::Utf8, false),
            Field::new("__source_index__", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(StringArray::from(vec!["bsid1"])),
                Arc::new(StringArray::from(vec!["rlc_5_mcps"])),
                Arc::new(Int64Array::from(vec![2i64])),
            ],
        ).unwrap();

        let input = StageBatch {
            table_name: None,
            batch,
            epoch: 0,
        };

        let ctx = StageContext::test_default();

        let result = stage.process(input, &ctx).await.unwrap();

        // Should not emit output
        assert_eq!(result.len(), 0);

        // Check state was updated
        let key = "aa:bb:cc:bsid1";
        assert!(state.contains_key(key));
        let record = state.get(key).unwrap();
        assert!(record.fields.contains_key("rl_chip_rate"));
    }

    #[tokio::test]
    async fn test_last_seen_secs_tracks_kafka_timestamp() {
        // Batch carries __kafka_timestamp__ — last_seen_secs should reflect
        // max(timestamp)/1000, NOT wall clock.
        let state = Arc::new(DashMap::new());
        let stage = DirectStateUpdateStage {
            target_table: None,
            key_columns: vec!["macaddr".to_string(), "bsid".to_string()],
            updates: vec![DirectUpdate {
                source_tag: "rldec_ut".to_string(),
                source_index: None,
                state_fields: vec![StateFieldUpdate {
                    field: "rl_chip_rate".to_string(),
                    output: "rl_chip_rate".to_string(),
                }],
            }],
            state: state.clone(),
            table: None,
            pass_through_unmatched: false,
        };

        // First batch — older event time
        let ts_old_ms: i64 = 1_700_000_000_000; // 2023-11-14T22:13:20Z
        let schema = Arc::new(Schema::new(vec![
            Field::new("_source_tag", DataType::Utf8, false),
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("bsid", DataType::Utf8, false),
            Field::new("rl_chip_rate", DataType::Utf8, false),
            Field::new("__source_index__", DataType::Int64, false),
            Field::new("__kafka_timestamp__", DataType::Int64, false),
        ]));
        let batch_old = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["rldec_ut"])),
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(StringArray::from(vec!["bsid1"])),
                Arc::new(StringArray::from(vec!["rlc_5_mcps"])),
                Arc::new(Int64Array::from(vec![2i64])), // 2 → rldec_ut per extract_source_tag
                Arc::new(Int64Array::from(vec![ts_old_ms])),
            ],
        )
        .unwrap();
        let ctx = StageContext::test_default();
        stage.process(StageBatch { table_name: None, batch: batch_old, epoch: 0 }, &ctx)
            .await
            .unwrap();
        let key = "aa:bb:cc:bsid1";
        let after_old = state.get(key).unwrap().last_seen_secs;
        assert_eq!(after_old, ts_old_ms / 1000, "last_seen_secs must equal kafka ts in seconds");

        // Second batch — newer event time → last_seen_secs should advance
        let ts_new_ms: i64 = 1_750_000_000_000;
        let batch_new = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["rldec_ut"])),
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(StringArray::from(vec!["bsid1"])),
                Arc::new(StringArray::from(vec!["rlc_10_mcps"])),
                Arc::new(Int64Array::from(vec![2i64])),
                Arc::new(Int64Array::from(vec![ts_new_ms])),
            ],
        )
        .unwrap();
        stage.process(StageBatch { table_name: None, batch: batch_new, epoch: 0 }, &ctx)
            .await
            .unwrap();
        assert_eq!(state.get(key).unwrap().last_seen_secs, ts_new_ms / 1000);

        // Out-of-order: replay the older batch — last_seen_secs must NOT regress.
        let batch_replay = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["rldec_ut"])),
                Arc::new(StringArray::from(vec!["aa:bb:cc"])),
                Arc::new(StringArray::from(vec!["bsid1"])),
                Arc::new(StringArray::from(vec!["rlc_20_mcps"])),
                Arc::new(Int64Array::from(vec![2i64])),
                Arc::new(Int64Array::from(vec![ts_old_ms])),
            ],
        )
        .unwrap();
        stage.process(StageBatch { table_name: None, batch: batch_replay, epoch: 0 }, &ctx)
            .await
            .unwrap();
        assert_eq!(state.get(key).unwrap().last_seen_secs, ts_new_ms / 1000,
            "out-of-order batch must not pull last_seen_secs backward");
    }

    #[test]
    fn test_evict_predicate_drops_only_stale_entries() {
        // Direct test of the retain predicate the pipeline-level evictor uses.
        let state: Arc<DashMap<String, StateRecord>> = Arc::new(DashMap::new());
        let mk = |secs: i64| StateRecord {
            fields: std::collections::HashMap::new(),
            last_seen_secs: secs,
        };
        state.insert("recent".to_string(), mk(1_000));
        state.insert("borderline".to_string(), mk(700));
        state.insert("stale".to_string(),  mk(699));

        let flushed_epoch: i64 = 1_000;
        let ttl_secs: i64 = 300;
        let cutoff = flushed_epoch - ttl_secs;
        state.retain(|_, v| v.last_seen_secs >= cutoff);

        assert!(state.contains_key("recent"));
        assert!(state.contains_key("borderline"));  // >= cutoff is retained
        assert!(!state.contains_key("stale"));
        assert_eq!(state.len(), 2);
    }
}
