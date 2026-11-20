//! Tests for AggregateStage::process() bypass path.
//!
//! When `target_table` is set and an incoming batch has a DIFFERENT table_name,
//! the batch must bypass the window accumulator and flow directly through the
//! downstream executor — NOT be accumulated into the window store.
//!
//! This is the fix in commit 6e799bcf. The affected pipelines are the ones with
//! multi-source union inputs where mach3 pre-aggregated rows (table "2") must pass
//! through the post-aggregation stages (route_by_field → loopback → BQ) without
//! being re-accumulated by the tumbling window that owns table "bsid_vno_records"
//! or "cid_records".
//!
//! Without the fix, bypass rows reached the Kafka loopback but never BigQuery.
//! The inline bypass submit to bq_window_collector in process() is the only path
//! that gets them into BQ for windowed pipelines (per-batch BqSink is skipped by
//! the sink factory for all through-window rows).
//!
//! What we CAN test in isolation (no live Kafka/BQ required):
//!   - A batch whose table_name does NOT match target_table is returned directly by
//!     process(), not held in the window store.
//!   - A batch whose table_name MATCHES target_table is NOT returned synchronously
//!     (it is queued in the window store for the background ticker to flush).
//!   - The returned batch from a bypass has the same columns/row count as the input
//!     (since the empty downstream executor is a passthrough).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::config::pipeline::AggregationSpec;
use flexstream::engine::aggregator::AggPlan;
use flexstream::engine::stage::{Stage, StageBatch, StageChainExecutor, StageContext};
use flexstream::engine::stages::aggregate::AggregateStage;
use flexstream::engine::window::{SharedWindowStore, WindowAssigner};
use flexstream::metrics::prometheus::FlexStreamMetrics;

fn test_ctx() -> StageContext {
    StageContext {
        metrics: Arc::new(FlexStreamMetrics::new("test")),
        avro_schema: None,
        arrow_schema: None,
        lag_states: vec![],
        lookup_tables: HashMap::new(),
        partition: 0,
        merge_collector: None,
        loopback_map: Arc::new(HashMap::new()),
        bq_window_collector: None,
    }
}

fn minimal_agg_stage(target_table: Option<&str>) -> AggregateStage {
    let assigner = WindowAssigner::tumbling(60);
    let agg_plan = Arc::new(AggPlan::from_config(
        &["bsid".to_string()],
        &[AggregationSpec {
            column: "bytes".into(),
            function: "sum".into(),
            expr: None,
            output: None,
            weight_column: None,
        }],
    ));
    let store = Arc::new(SharedWindowStore::new(360, 10, 1, 3600));
    let downstream = Arc::new(StageChainExecutor::new(vec![]));
    let partition_count = Arc::new(AtomicUsize::new(1));

    AggregateStage::new(
        assigner,
        agg_plan,
        store,
        vec!["bsid".to_string()],
        vec!["bytes".to_string()],
        Some("bucket_ts".into()),
        downstream,
        partition_count,
        "test-pipeline".into(),
        target_table.map(str::to_string),
        Arc::new(vec![]),
    )
}

fn make_batch(table: Option<&str>) -> StageBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bsid",      DataType::Utf8,  false),
        Field::new("bytes",     DataType::Int64, false),
        Field::new("bucket_ts", DataType::Int64, false),
    ]));
    use arrow::array::StringArray;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["aa:bb:cc"])),
            Arc::new(Int64Array::from(vec![1000i64])),
            Arc::new(Int64Array::from(vec![1_700_000_060i64])),
        ],
    ).unwrap();
    match table {
        Some(t) => StageBatch::named(t, batch, 1_700_000_060),
        None    => StageBatch::new(batch, 1_700_000_060),
    }
}

// ─── Test 1: non-matching table_name bypasses the window store ────────────────
//
// Scenario: AggregateStage targets "bsid_vno_records". Mach3 pre-aggregated rows
// arrive as table_name="2". They must be returned synchronously by process() — NOT
// held in the window store awaiting the 60s flush ticker.

#[tokio::test]
async fn test_bypass_non_matching_table_returns_batch_synchronously() {
    let stage = minimal_agg_stage(Some("bsid_vno_records"));
    let ctx = test_ctx();

    // Table "2" ≠ "bsid_vno_records" → bypass path
    let input = make_batch(Some("2"));
    let out = stage.process(input, &ctx).await.unwrap();

    // The empty downstream executor passes the batch through unchanged.
    // Bypass returns Ok(out) where out comes from downstream.execute() —
    // with an empty chain that is just the input batch.
    assert_eq!(out.len(), 1, "bypass must return the batch synchronously (not buffer it)");
    assert_eq!(out[0].batch.num_rows(), 1, "batch row count preserved through bypass");
}

// ─── Test 2: matching table_name is accumulated (not returned synchronously) ──
//
// Batches whose table_name matches target_table go into the window store.
// The accumulator returns nothing synchronously (the flush ticker produces output
// asynchronously). So process() must return an empty vec for accumulated batches.

#[tokio::test]
async fn test_matching_table_is_accumulated_not_returned() {
    let stage = minimal_agg_stage(Some("bsid_vno_records"));
    let ctx = test_ctx();

    // table_name="bsid_vno_records" matches → accumulated into window store
    let input = make_batch(Some("bsid_vno_records"));
    let out = stage.process(input, &ctx).await.unwrap();

    assert!(out.is_empty(),
        "accumulated batch must return empty vec — output comes from the flush ticker, not process()");
}

// ─── Test 3: no target_table → all batches go into window store ───────────────
//
// When target_table is None, every batch is accumulated regardless of table_name.
// This is the default for simple (non-union) L2 pipelines.

#[tokio::test]
async fn test_no_target_table_always_accumulates() {
    let stage = minimal_agg_stage(None);
    let ctx = test_ctx();

    // No target_table → accumulate regardless of table_name
    let input = make_batch(Some("any_table"));
    let out = stage.process(input, &ctx).await.unwrap();

    assert!(out.is_empty(),
        "with no target_table, all batches are accumulated → process() returns empty vec");
}

// ─── Test 4: bypass preserves table_name in output ───────────────────────────

#[tokio::test]
async fn test_bypass_output_preserves_table_name() {
    let stage = minimal_agg_stage(Some("bsid_vno_records"));
    let ctx = test_ctx();

    let input = make_batch(Some("mach3_pre_agg"));
    let out = stage.process(input, &ctx).await.unwrap();

    assert_eq!(out.len(), 1);
    assert_eq!(out[0].table_name.as_deref(), Some("mach3_pre_agg"),
        "bypass must preserve the batch's table_name for downstream routing");
}
