//! Horizontal join across named sub-tables.
//!
//! `json_unnest` fans one input batch into several named `StageBatch`es that
//! then travel down the chain independently. Nothing else in the engine can
//! put them back together, so a pipeline cannot emit a single record holding,
//! say, RL scalars alongside FL scalars alongside a collected array.
//!
//! `table_join` buffers one row per `(key, source_table)` and emits a joined
//! row as soon as every configured source has contributed for that key. That
//! completion always happens within one executor pass, because every
//! sub-table descends from the same input batch — so no flush hook is needed
//! for the common case.
//!
//! # Ordering
//!
//! This is a 1:1 join. Any 1:N sub-table must be collapsed by `array_collect`
//! first:
//!
//! ```text
//! json_unnest → lag ×N → fan_out → array_collect (per 1:N family) → table_join
//! ```
//!
//! If a source contributes more than one row for a key, the last one wins and
//! a warn-once fires.
//!
//! Place this stage **after** `fan_out`, so `sources` names `fan_out` targets.
//! `fan_out` cannot route a joined batch: its filters are `CompiledFilter`s
//! evaluated against batch *columns* (`fan_out.rs`), so `table_name` is not
//! addressable, and it never pushes its input through — every output is a
//! freshly named per-target copy. A joined batch reaching `fan_out` is
//! therefore dropped, or relabelled as whichever target its carried-over
//! filter columns happen to match. Downstream sinks route by `table_name`
//! directly and need no filter.

use anyhow::{anyhow, Result};
use arrow::array::UInt32Array;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use std::sync::Arc;
use tracing::warn;

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::stages::row_key::{concat_rows, encode_key, try_resolve_key_columns};

/// Buffered rows for one composite key, one slot per configured source.
pub struct JoinEntry {
    /// Indexed by position in `TableJoinStage::sources`. `None` until that
    /// source contributes a row for this key. Each is a one-row batch.
    pub rows: Vec<Option<RecordBatch>>,
    /// Epoch of the most recent contribution, used for eviction.
    pub epoch: i64,
}

impl JoinEntry {
    fn new(n_sources: usize, epoch: i64) -> Self {
        Self {
            rows: (0..n_sources).map(|_| None).collect(),
            epoch,
        }
    }

    fn is_complete(&self) -> bool {
        self.rows.iter().all(|r| r.is_some())
    }
}

pub struct TableJoinStage {
    /// Source table names, in output column order. All are required.
    pub sources: Vec<String>,
    /// Composite key columns. Must exist in every source.
    pub key_columns: Vec<String>,
    /// Table name stamped on the joined output batch.
    pub target_table: String,
    /// Re-emit each source batch unchanged (default true) so existing sinks
    /// keep working. Set false only when the sources feed nothing else.
    pub passthrough: bool,
    /// Idle-key state TTL in seconds.
    pub state_ttl: i64,
    /// Per-key buffered rows.
    pub state: Arc<DashMap<String, JoinEntry>>,
}

impl TableJoinStage {
    /// Position of `table` in `sources`, or `None` if we do not join it.
    fn source_index(&self, table: Option<&str>) -> Option<usize> {
        let name = table?;
        self.sources.iter().position(|s| s == name)
    }

    /// Buffer each row of `batch` under its composite key, then report which
    /// keys became complete. Returns keys in first-touched order so the emitted
    /// batch is deterministic.
    fn ingest(&self, batch: &RecordBatch, src_idx: usize, epoch: i64) -> Result<Vec<String>> {
        let Some(key_cols) = try_resolve_key_columns(batch, &self.key_columns)? else {
            // A key column is absent: this batch is not really one of ours.
            return Ok(Vec::new());
        };

        let mut touched: Vec<String> = Vec::new();
        let mut key_buf = String::new();

        for row in 0..batch.num_rows() {
            key_buf.clear();
            encode_key(&key_cols, row, &mut key_buf);

            let idx = UInt32Array::from(vec![row as u32]);
            let one = arrow::compute::take_record_batch(batch, &idx)?;

            let mut entry = self
                .state
                .entry(key_buf.clone())
                .or_insert_with(|| JoinEntry::new(self.sources.len(), epoch));
            if entry.rows[src_idx].is_some() {
                warn_duplicate(&self.sources[src_idx]);
            }
            entry.rows[src_idx] = Some(one);
            entry.epoch = epoch;
            drop(entry);

            if !touched.contains(&key_buf) {
                touched.push(key_buf.clone());
            }
        }

        // Report only the keys this batch completed. `touched.contains` above is
        // O(n²) in distinct keys per batch; batches are one message's worth of
        // sub-table rows, so this is fine.
        Ok(touched
            .into_iter()
            .filter(|k| self.state.get(k).map(|e| e.is_complete()).unwrap_or(false))
            .collect())
    }

    /// Assemble one output batch from the buffered rows of `keys`.
    ///
    /// Column order is key columns (in `key:` order) followed by each source's
    /// remaining columns in `sources:` order, first occurrence of a name
    /// winning. `json_unnest` broadcasts the same parent columns into every
    /// sub-table with identical values, so first-wins is the correct dedup.
    ///
    /// Order must be deterministic: `bq_sink` numbers protobuf fields by column
    /// index, so a reshuffle silently misassigns data.
    ///
    /// Returns `None` when `keys` is empty. Consumes the state entries.
    fn build_output(&self, keys: &[String], epoch: i64) -> Result<Option<StageBatch>> {
        use arrow::array::ArrayRef;
        use arrow::datatypes::{Field, Schema};
        use std::collections::HashSet;

        if keys.is_empty() {
            return Ok(None);
        }

        // Pull every key's rows out of state up front so we hold no locks while
        // building, and so a key is never emitted twice.
        let mut per_key: Vec<Vec<RecordBatch>> = Vec::with_capacity(keys.len());
        for k in keys {
            let Some((_, entry)) = self.state.remove(k) else {
                continue;
            };
            // `is_complete()` was checked by `ingest`, so every slot is Some.
            per_key.push(entry.rows.into_iter().flatten().collect());
        }
        if per_key.is_empty() {
            return Ok(None);
        }

        let n_sources = self.sources.len();
        let mut fields: Vec<Field> = Vec::new();
        let mut arrays: Vec<ArrayRef> = Vec::new();
        let mut taken: HashSet<String> = HashSet::new();

        // Key columns first, read from the first source.
        for key_name in &self.key_columns {
            let parts = collect_column(&per_key, 0, key_name)?;
            let arr = concat_rows(&parts)?;
            fields.push(Field::new(key_name, arr.data_type().clone(), true));
            arrays.push(arr);
            taken.insert(key_name.clone());
        }

        // Then each source's remaining columns, in `sources:` order.
        for si in 0..n_sources {
            let schema = per_key[0][si].schema();
            for field in schema.fields() {
                let name = field.name();
                if !taken.insert(name.clone()) {
                    continue;
                }
                let parts = collect_column(&per_key, si, name)?;
                let arr = concat_rows(&parts)?;
                fields.push(Field::new(name, arr.data_type().clone(), true));
                arrays.push(arr);
            }
        }

        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        Ok(Some(StageBatch::named(&self.target_table, batch, epoch)))
    }
}

/// Gather column `name` from source `si` across every key, in key order.
fn collect_column(
    per_key: &[Vec<RecordBatch>],
    si: usize,
    name: &str,
) -> Result<Vec<arrow::array::ArrayRef>> {
    per_key
        .iter()
        .map(|rows| {
            let b = &rows[si];
            let idx = b.schema().index_of(name).map_err(|_| {
                anyhow!(
                    "table_join: column '{}' missing from a buffered row — \
                     sources must have a stable schema across batches",
                    name
                )
            })?;
            Ok(b.column(idx).clone())
        })
        .collect()
}

/// One warning per source table, not per row.
fn warn_duplicate(source: &str) {
    use std::collections::HashSet;
    use std::sync::{Mutex, OnceLock};
    static SEEN: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

    let seen = SEEN.get_or_init(|| Mutex::new(HashSet::new()));
    if let Ok(mut g) = seen.lock() {
        if !g.insert(source.to_string()) {
            return;
        }
    }
    warn!(
        source = %source,
        "table_join: source contributed more than one row for a key — last wins. \
         This usually means a 1:N sub-table needs an array_collect stage before the join."
    );
}

#[async_trait]
impl Stage for TableJoinStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        let Some(src_idx) = self.source_index(input.table_name.as_deref()) else {
            // Not one of ours — pass through untouched.
            return Ok(vec![input]);
        };

        let epoch = input.epoch;
        let completed = self.ingest(&input.batch, src_idx, epoch)?;

        let mut out = Vec::with_capacity(2);
        if self.passthrough {
            out.push(input);
        }
        if let Some(joined) = self.build_output(&completed, epoch)? {
            out.push(joined);
        }
        Ok(out)
    }

    fn name(&self) -> &str {
        "table_join"
    }

    /// Drop keys that never completed within `state_ttl` of the watermark.
    ///
    /// `json_unnest` omits a sub-table entirely when its array is empty
    /// (`json_unnest.rs:80`), so incomplete keys are expected, not
    /// exceptional. The `Stage` trait's eviction hook returns `()` and cannot
    /// emit batches, so these rows are dropped rather than flushed.
    ///
    /// `flushed_epoch` is the pipeline's event-time watermark, and each stage
    /// subtracts its own retention from it — the same convention `lag`,
    /// `array_collect`, `stateful_pivot` and `log_anomaly` already use. This
    /// stage previously compared against the watermark directly and never read
    /// `state_ttl` at all, so the configured value did nothing and a key was
    /// dropped the instant its own epoch was passed.
    fn evict_state(&self, flushed_epoch: i64) {
        if self.state_ttl <= 0 {
            return; // retention disabled — keep everything
        }
        let cutoff = flushed_epoch.saturating_sub(self.state_ttl);
        let before = self.state.len();
        self.state.retain(|_, entry| entry.epoch >= cutoff);
        let dropped = before.saturating_sub(self.state.len());
        if dropped > 0 {
            warn!(
                dropped,
                flushed_epoch,
                cutoff,
                state_ttl = self.state_ttl,
                target_table = %self.target_table,
                "table_join: dropped incomplete keys at eviction — \
                 a source never contributed a row for them"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn test_ctx() -> StageContext {
        StageContext::test_default()
    }

    fn named(table: &str, cols: Vec<(&str, ArrayRef)>) -> StageBatch {
        let schema = Arc::new(Schema::new(
            cols.iter()
                .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                .collect::<Vec<_>>(),
        ));
        let batch =
            RecordBatch::try_new(schema, cols.into_iter().map(|(_, a)| a).collect()).unwrap();
        StageBatch::named(table, batch, 0)
    }

    fn stage(sources: &[&str]) -> TableJoinStage {
        TableJoinStage {
            sources: sources.iter().map(|s| s.to_string()).collect(),
            key_columns: vec!["bsid".into()],
            target_table: "combined".into(),
            passthrough: true,
            state_ttl: 600,
            state: Arc::new(DashMap::new()),
        }
    }

    /// A batch from a table we do not join must come back untouched.
    #[tokio::test]
    async fn unknown_table_passes_through() {
        let s = stage(&["rl", "fl"]);
        let input = named(
            "term_type",
            vec![
                ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                (
                    "term_type_id",
                    Arc::new(Int64Array::from(vec![7i64])) as ArrayRef,
                ),
            ],
        );
        let original = input.batch.clone();

        let out = s.process(input, &test_ctx()).await.unwrap();

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].table_name.as_deref(), Some("term_type"));
        assert_eq!(out[0].batch, original);
    }

    /// A source batch is re-emitted so downstream sinks keep receiving it,
    /// even before the join completes.
    #[tokio::test]
    async fn source_batch_is_re_emitted() {
        let s = stage(&["rl", "fl"]);
        let input = named(
            "rl",
            vec![
                ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                (
                    "rl_bytes",
                    Arc::new(Int64Array::from(vec![1i64])) as ArrayRef,
                ),
            ],
        );
        let original = input.batch.clone();

        let out = s.process(input, &test_ctx()).await.unwrap();

        // `fl` has not arrived, so no join yet — but `rl` still flows on.
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].table_name.as_deref(), Some("rl"));
        assert_eq!(out[0].batch, original);
    }

    /// With passthrough off, a source batch is consumed.
    #[tokio::test]
    async fn passthrough_false_consumes_source_batches() {
        let mut s = stage(&["rl", "fl"]);
        s.passthrough = false;
        let input = named(
            "rl",
            vec![("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef)],
        );

        let out = s.process(input, &test_ctx()).await.unwrap();
        assert!(out.is_empty());
    }

    /// Two sources, one key: the second arrival completes the join.
    #[tokio::test]
    async fn second_source_completes_the_join() {
        let s = stage(&["rl", "fl"]);
        let ctx = test_ctx();

        let out1 = s
            .process(
                named(
                    "rl",
                    vec![
                        ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                        (
                            "rl_bytes",
                            Arc::new(Int64Array::from(vec![1i64])) as ArrayRef,
                        ),
                    ],
                ),
                &ctx,
            )
            .await
            .unwrap();
        assert_eq!(out1.len(), 1, "rl passes through, no join yet");

        let out2 = s
            .process(
                named(
                    "fl",
                    vec![
                        ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                        ("fl_pct", Arc::new(Int64Array::from(vec![9i64])) as ArrayRef),
                    ],
                ),
                &ctx,
            )
            .await
            .unwrap();

        assert_eq!(out2.len(), 2, "fl passes through AND the join emits");
        let joined = out2
            .iter()
            .find(|b| b.table_name.as_deref() == Some("combined"))
            .expect("a batch named 'combined'");
        assert_eq!(joined.batch.num_rows(), 1);
    }

    /// Keys that do not appear in every source never emit.
    #[tokio::test]
    async fn incomplete_key_does_not_emit() {
        let s = stage(&["rl", "fl"]);
        let ctx = test_ctx();

        s.process(
            named(
                "rl",
                vec![(
                    "bsid",
                    Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                )],
            ),
            &ctx,
        )
        .await
        .unwrap();

        let out = s
            .process(
                named(
                    "fl",
                    // only "a"
                    vec![("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef)],
                ),
                &ctx,
            )
            .await
            .unwrap();

        let joined = out
            .iter()
            .find(|b| b.table_name.as_deref() == Some("combined"))
            .unwrap();
        assert_eq!(joined.batch.num_rows(), 1, "only key 'a' is complete");
    }

    /// A key column missing from a source means this is not really our table —
    /// pass through rather than killing the batch.
    #[tokio::test]
    async fn missing_key_column_passes_through() {
        let s = stage(&["rl", "fl"]);
        let out = s
            .process(
                named(
                    "rl",
                    vec![(
                        "something_else",
                        Arc::new(Int64Array::from(vec![1i64])) as ArrayRef,
                    )],
                ),
                &test_ctx(),
            )
            .await
            .expect("must not error");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].table_name.as_deref(), Some("rl"));
    }

    /// Two rows for the same key from one source: last wins, no error.
    #[tokio::test]
    async fn duplicate_row_per_key_last_wins() {
        let s = stage(&["rl", "fl"]);
        let ctx = test_ctx();

        s.process(
            named(
                "rl",
                vec![
                    (
                        "bsid",
                        Arc::new(StringArray::from(vec!["a", "a"])) as ArrayRef,
                    ),
                    (
                        "rl_bytes",
                        Arc::new(Int64Array::from(vec![1i64, 2])) as ArrayRef,
                    ),
                ],
            ),
            &ctx,
        )
        .await
        .unwrap();

        let out = s
            .process(
                named(
                    "fl",
                    vec![
                        ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                        ("fl_pct", Arc::new(Int64Array::from(vec![9i64])) as ArrayRef),
                    ],
                ),
                &ctx,
            )
            .await
            .unwrap();

        let joined = out
            .iter()
            .find(|b| b.table_name.as_deref() == Some("combined"))
            .unwrap();
        assert_eq!(joined.batch.num_rows(), 1, "one row per key, not two");
    }

    /// The joined row carries columns from every source, with the broadcast
    /// key column appearing exactly once.
    #[tokio::test]
    async fn joined_row_merges_columns_first_source_wins() {
        let s = stage(&["rl", "fl"]);
        let ctx = test_ctx();

        s.process(
            named(
                "rl",
                vec![
                    ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                    (
                        "beam_id",
                        Arc::new(Int64Array::from(vec![42i64])) as ArrayRef,
                    ),
                    (
                        "rl_bytes",
                        Arc::new(Int64Array::from(vec![1i64])) as ArrayRef,
                    ),
                ],
            ),
            &ctx,
        )
        .await
        .unwrap();

        let out = s
            .process(
                named(
                    "fl",
                    vec![
                        ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                        // Same broadcast column, same value — must not duplicate.
                        (
                            "beam_id",
                            Arc::new(Int64Array::from(vec![42i64])) as ArrayRef,
                        ),
                        ("fl_pct", Arc::new(Int64Array::from(vec![9i64])) as ArrayRef),
                    ],
                ),
                &ctx,
            )
            .await
            .unwrap();

        let joined = out
            .iter()
            .find(|b| b.table_name.as_deref() == Some("combined"))
            .unwrap();
        // `schema()` returns an owned SchemaRef, so collect owned names rather
        // than borrowing from a temporary.
        let names: Vec<String> = joined
            .batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        assert_eq!(
            names,
            vec!["bsid", "beam_id", "rl_bytes", "fl_pct"],
            "key first, then rl's columns, then fl's new columns only"
        );

        let rl_bytes = joined
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(rl_bytes.value(0), 1);
        let fl_pct = joined
            .batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(fl_pct.value(0), 9);
    }

    /// Multiple keys emit in first-touched order, and values stay aligned to
    /// their own key rather than being shuffled by DashMap iteration.
    #[tokio::test]
    async fn multiple_keys_stay_aligned_and_ordered() {
        let s = stage(&["rl", "fl"]);
        let ctx = test_ctx();

        s.process(
            named(
                "rl",
                vec![
                    (
                        "bsid",
                        Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
                    ),
                    (
                        "rl_bytes",
                        Arc::new(Int64Array::from(vec![1i64, 2, 3])) as ArrayRef,
                    ),
                ],
            ),
            &ctx,
        )
        .await
        .unwrap();

        let out = s
            .process(
                named(
                    "fl",
                    vec![
                        (
                            "bsid",
                            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
                        ),
                        (
                            "fl_pct",
                            Arc::new(Int64Array::from(vec![10i64, 20, 30])) as ArrayRef,
                        ),
                    ],
                ),
                &ctx,
            )
            .await
            .unwrap();

        let joined = &out
            .iter()
            .find(|b| b.table_name.as_deref() == Some("combined"))
            .unwrap()
            .batch;
        assert_eq!(joined.num_rows(), 3);

        let bsid = joined
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let rl = joined
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let fl = joined
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        assert_eq!((bsid.value(0), rl.value(0), fl.value(0)), ("a", 1, 10));
        assert_eq!((bsid.value(1), rl.value(1), fl.value(1)), ("b", 2, 20));
        assert_eq!((bsid.value(2), rl.value(2), fl.value(2)), ("c", 3, 30));
    }

    /// A List column produced by array_collect survives the join intact.
    #[tokio::test]
    async fn list_column_survives_the_join() {
        use arrow::array::{Int64Builder, ListBuilder};

        let s = stage(&["rl", "rl_sym_rate"]);
        let ctx = test_ctx();

        s.process(
            named(
                "rl",
                vec![("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef)],
            ),
            &ctx,
        )
        .await
        .unwrap();

        let mut lb = ListBuilder::new(Int64Builder::new());
        lb.values().append_value(11);
        lb.values().append_value(22);
        lb.append(true);
        let list: ArrayRef = Arc::new(lb.finish());

        let out = s
            .process(
                named(
                    "rl_sym_rate",
                    vec![
                        ("bsid", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                        ("num_uts_online_list", list),
                    ],
                ),
                &ctx,
            )
            .await
            .unwrap();

        let joined = &out
            .iter()
            .find(|b| b.table_name.as_deref() == Some("combined"))
            .unwrap()
            .batch;
        assert!(matches!(
            joined.schema().field(1).data_type(),
            DataType::List(_)
        ));
    }

    /// Push `count` incomplete keys into the state map at a chosen epoch.
    async fn seed(s: &TableJoinStage, epoch: i64, keys: Vec<&str>) {
        let mut b = named(
            "rl",
            vec![("bsid", Arc::new(StringArray::from(keys)) as ArrayRef)],
        );
        b.epoch = epoch;
        s.process(b, &test_ctx()).await.unwrap();
    }

    /// Keys that never complete are dropped once they fall `state_ttl` behind
    /// the watermark — and not one epoch sooner.
    ///
    /// `flushed_epoch` is the pipeline watermark, not a per-key deadline. The
    /// stage used to compare against it directly, which dropped a key the
    /// instant the watermark passed its own epoch and made `state_ttl` dead
    /// config. A late source arriving within the TTL had nothing to join to.
    #[tokio::test]
    async fn incomplete_keys_are_evicted_only_after_the_ttl() {
        let s = stage(&["rl", "fl"]); // state_ttl = 600
        seed(&s, 1000, vec!["a", "b"]).await;
        assert_eq!(s.state.len(), 2);

        s.evict_state(1000);
        assert_eq!(s.state.len(), 2, "watermark just reached the epoch — too early");

        s.evict_state(1600);
        assert_eq!(s.state.len(), 2, "exactly at the TTL boundary — still retained");

        s.evict_state(1601);
        assert_eq!(s.state.len(), 0, "past the TTL — incomplete keys are dropped");
    }

    /// Eviction must not drop keys from an epoch that is still in flight.
    #[tokio::test]
    async fn eviction_spares_newer_epochs() {
        let s = stage(&["rl", "fl"]);
        seed(&s, 1000, vec!["old"]).await;
        seed(&s, 2000, vec!["new"]).await;

        s.evict_state(1700); // cutoff 1100 — drops the 1000 entry, keeps 2000
        assert_eq!(s.state.len(), 1);
        let survivor = s.state.iter().next().unwrap().epoch;
        assert_eq!(survivor, 2000, "the newer epoch must survive");

        s.evict_state(2700);
        assert_eq!(s.state.len(), 0);
    }

    /// A non-positive `state_ttl` disables eviction rather than evicting
    /// everything — the same opt-out the other stateful stages honour.
    #[tokio::test]
    async fn zero_ttl_disables_eviction() {
        let mut s = stage(&["rl", "fl"]);
        s.state_ttl = 0;
        seed(&s, 1000, vec!["a"]).await;

        s.evict_state(i64::MAX);
        assert_eq!(s.state.len(), 1, "ttl 0 means retain, not purge");
    }
}
