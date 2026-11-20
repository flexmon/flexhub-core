//! Tests for ExpressionStage::process() — the Stage wrapper around the post_agg evaluator.
//!
//! The underlying evaluator (post_agg.rs) has its own unit tests. These tests cover:
//!   1. target_table filtering — the wrapper behavior not exercised by post_agg tests.
//!   2. End-to-end expression evaluation via the stage API using real expressions
//!      from the 29 production pipelines, so engine changes that break those
//!      specific expression patterns are caught even if post_agg unit tests still pass.
//!
//! Expressions anchored to real pipeline YAML (grep for `type: expression` in
//! rtdp-flexstream-pipelines/pipelines/level1-smac-* and level2-*):
//!
//!   - L1 CID-type filter: `IF(cid_type = 'fl_xport', 1, IF(cid_type = 'rl_xport', 1, IF(cid_type = 'fl_mcast', 1, 0)))`
//!   - L2 cid_bytes:       `IF(bytes > mrtr_bytes, bytes - mrtr_bytes, 0)`
//!   - L2 symbol math:     `IF(bits_per_sym > 0, byte_count_delta * 8.0 / bits_per_sym, NULL())`
//!   - L2 fl/rl split:     `IF(cid_type = 'fl_xport', 1, 0)` / `IF(cid_type = 'rl_xport', 1, 0)`
//!   - L2 chained bytes:   `is_fl * bytes`, `is_fl * mrtr_bytes`

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::config::pipeline::PostAggExpression;
use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::expression::ExpressionStage;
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

// ─── Helpers ──────────────────────────────────────────────────────────────────

fn expr(column: &str, e: &str) -> PostAggExpression {
    PostAggExpression { column: column.into(), expr: e.into() }
}

fn stage_with_target(columns: Vec<PostAggExpression>, target_table: Option<&str>) -> ExpressionStage {
    ExpressionStage {
        columns,
        target_table: target_table.map(str::to_string),
    }
}

// ─── Test 1: target_table=None → every batch is processed ────────────────────

#[tokio::test]
async fn test_no_target_table_processes_all_batches() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bytes", DataType::Int64, false),
        Field::new("mrtr_bytes", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1000i64, 500])),
            Arc::new(Int64Array::from(vec![200i64, 600])),
        ],
    ).unwrap();

    // cid_bytes = IF(bytes > mrtr_bytes, bytes - mrtr_bytes, 0)
    // From level2-terminal-usage-1min and level2-multicast-usage-1min
    let stage = stage_with_target(
        vec![expr("cid_bytes", "IF(bytes > mrtr_bytes, bytes - mrtr_bytes, 0)")],
        None,
    );
    let ctx = test_ctx();
    let input = StageBatch::new(batch, 0);
    let out = stage.process(input, &ctx).await.unwrap();

    assert_eq!(out.len(), 1);
    assert!(out[0].table_name.is_none());
    let cid_bytes = out[0].batch
        .column(out[0].batch.schema().index_of("cid_bytes").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(cid_bytes.value(0), 800, "1000 - 200 = 800");
    assert_eq!(cid_bytes.value(1), 0,   "500 < 600 → 0");
}

// ─── Test 2: target_table mismatch → batch passes through unchanged ───────────
//
// Used in every pipeline that routes by table: the batch for table "1" must not
// be mutated by an expression stage scoped to table "2".

#[tokio::test]
async fn test_target_table_mismatch_passes_through_unchanged() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bytes", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![42i64]))],
    ).unwrap();

    let stage = stage_with_target(
        vec![expr("derived", "bytes + 0")],
        Some("2"),  // stage targets table "2"
    );
    let ctx = test_ctx();
    // Submit as table "1" — must not be processed
    let input = StageBatch::named("1", batch.clone(), 0);
    let out = stage.process(input, &ctx).await.unwrap();

    assert_eq!(out.len(), 1, "one batch out");
    assert_eq!(out[0].table_name.as_deref(), Some("1"), "table_name preserved");
    assert_eq!(out[0].batch.num_columns(), 1, "no extra column added");
    assert!(out[0].batch.schema().index_of("derived").is_err(), "derived column must NOT be present");
}

// ─── Test 3: target_table match → batch is processed ─────────────────────────

#[tokio::test]
async fn test_target_table_match_processes_batch() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bits_per_sym", DataType::Float64, false),
        Field::new("byte_count_delta", DataType::Float64, false),
    ]));
    // bits_per_sym=4.0 → symbols = byte_count_delta * 8 / 4 = 200
    // bits_per_sym=0.0 → NULL()
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Float64Array::from(vec![4.0f64, 0.0])),
            Arc::new(Float64Array::from(vec![100.0f64, 50.0])),
        ],
    ).unwrap();

    // From level2-terminal-sdfid-usage-1min, stage 9 (target_table: "2"):
    //   symbols = IF(bits_per_sym > 0, byte_count_delta * 8.0 / bits_per_sym, NULL())
    let stage = stage_with_target(
        vec![expr("symbols", "IF(bits_per_sym > 0, byte_count_delta * 8.0 / bits_per_sym, NULL())")],
        Some("2"),
    );
    let ctx = test_ctx();
    let input = StageBatch::named("2", batch, 0);
    let out = stage.process(input, &ctx).await.unwrap();

    assert_eq!(out.len(), 1);
    assert_eq!(out[0].table_name.as_deref(), Some("2"), "table_name preserved through processing");
    let symbols = out[0].batch
        .column(out[0].batch.schema().index_of("symbols").unwrap())
        .as_any().downcast_ref::<Float64Array>().unwrap();
    let expected = 100.0 * 8.0 / 4.0; // 200.0
    assert!((symbols.value(0) - expected).abs() < 1e-9, "symbols row0 = {}", symbols.value(0));
    assert!(symbols.is_null(1), "NULL() when bits_per_sym = 0");
}

// ─── Test 4: L1 CID-type filter — 8+ pipelines depend on this expression ─────
//
// level1-smac-flmac-enqueue-cid-mach3 (and -eu), level1-smac-flmac-scheduler-cid-mach3
// (and -eu), level1-smac-rlmac-decoder-cid-mach3 (and -eu), level1-smac-rlmac-scheduler-cid-mach3
// (and -eu): stage emits _keep_cid=1 for fl_xport/rl_xport/fl_mcast, 0 otherwise.
// A row_filter stage immediately after drops _keep_cid=0 rows.

#[tokio::test]
async fn test_l1_cid_type_filter_expression() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("cid_type", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec![
            "fl_xport",  // → 1
            "rl_xport",  // → 1
            "fl_mcast",  // → 1
            "rl_mcast",  // → 0
            "other",     // → 0
        ]))],
    ).unwrap();

    let stage = stage_with_target(
        vec![expr(
            "_keep_cid",
            "IF(cid_type = 'fl_xport', 1, IF(cid_type = 'rl_xport', 1, IF(cid_type = 'fl_mcast', 1, 0)))",
        )],
        None,
    );
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let keep = out[0].batch
        .column(out[0].batch.schema().index_of("_keep_cid").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(keep.value(0), 1, "fl_xport → 1");
    assert_eq!(keep.value(1), 1, "rl_xport → 1");
    assert_eq!(keep.value(2), 1, "fl_mcast → 1");
    assert_eq!(keep.value(3), 0, "rl_mcast → 0");
    assert_eq!(keep.value(4), 0, "other → 0");
}

// ─── Test 5: L2 FL/RL split + chained byte calc (level2-terminal-usage-1min) ─
//
// Stage sequence used by both level2-terminal-usage-1min and -smoothed:
//   is_fl = IF(cid_type = 'fl_xport', 1, 0)
//   is_rl = IF(cid_type = 'rl_xport', 1, 0)
//   [next expression stage, referencing is_fl/is_rl]:
//   fl_bytes      = is_fl * bytes
//   fl_mrtr_bytes = is_fl * mrtr_bytes
//
// Tests that chained references across two expression stages work via separate calls,
// and that the intermediate columns (is_fl, is_rl) are preserved for downstream use.

#[tokio::test]
async fn test_l2_fl_rl_split_and_chained_bytes() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("cid_type", DataType::Utf8, false),
        Field::new("bytes", DataType::Int64, false),
        Field::new("mrtr_bytes", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["fl_xport", "rl_xport", "other"])),
            Arc::new(Int64Array::from(vec![1000i64, 2000, 500])),
            Arc::new(Int64Array::from(vec![100i64, 200, 50])),
        ],
    ).unwrap();

    // Stage A: derive is_fl and is_rl
    let stage_a = stage_with_target(
        vec![
            expr("is_fl", "IF(cid_type = 'fl_xport', 1, 0)"),
            expr("is_rl", "IF(cid_type = 'rl_xport', 1, 0)"),
        ],
        None,
    );
    let ctx = test_ctx();
    let mid = stage_a.process(StageBatch::new(batch, 0), &ctx).await.unwrap().remove(0);

    // Stage B: derive per-direction byte categories
    let stage_b = stage_with_target(
        vec![
            expr("fl_bytes",      "is_fl * bytes"),
            expr("fl_mrtr_bytes", "is_fl * mrtr_bytes"),
            expr("rl_bytes",      "is_rl * bytes"),
        ],
        None,
    );
    let out = stage_b.process(mid, &ctx).await.unwrap();

    let schema_out = out[0].batch.schema();
    let fl_bytes = out[0].batch
        .column(schema_out.index_of("fl_bytes").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    let rl_bytes = out[0].batch
        .column(schema_out.index_of("rl_bytes").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();

    assert_eq!(fl_bytes.value(0), 1000, "fl_xport row: is_fl=1 → fl_bytes=bytes");
    assert_eq!(fl_bytes.value(1), 0,    "rl_xport row: is_fl=0 → fl_bytes=0");
    assert_eq!(fl_bytes.value(2), 0,    "other row:   is_fl=0 → fl_bytes=0");
    assert_eq!(rl_bytes.value(0), 0,    "fl_xport row: is_rl=0 → rl_bytes=0");
    assert_eq!(rl_bytes.value(1), 2000, "rl_xport row: is_rl=1 → rl_bytes=bytes");
}

// ─── Test 6: symbol math with NULL() — the hotfixed behavior (29decb00) ──────
//
// NULL() was unimplemented in post_agg before the fix; it parsed as a bare column
// reference → always 0.0. These pipelines all emit null symbols when bits_per_sym=0:
//   level2-terminal-sdfid-usage-1min, level2-multicast-sdfid-usage-1min,
//   level2-multicast-usage-1min, level2-terminal-usage-1min, level2-bsid-vno-usage-1min
//
// If NULL() regresses, all symbol columns in every L2 pipeline will be 0.0 instead
// of null, silently corrupting avg_symbols aggregations.

#[tokio::test]
async fn test_symbol_math_null_when_bits_per_sym_zero() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bits_per_sym", DataType::Float64, true),
        Field::new("byte_count_delta", DataType::Float64, false),
        Field::new("mrtr_byte_count_delta", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Float64Array::from(vec![Some(8.0f64), Some(0.0), None])),
            Arc::new(Float64Array::from(vec![800.0f64, 400.0, 200.0])),
            Arc::new(Float64Array::from(vec![80.0f64, 40.0, 20.0])),
        ],
    ).unwrap();

    let stage = stage_with_target(
        vec![
            expr("symbols",      "IF(bits_per_sym > 0, byte_count_delta      * 8.0 / bits_per_sym, NULL())"),
            expr("mrtr_symbols", "IF(bits_per_sym > 0, mrtr_byte_count_delta * 8.0 / bits_per_sym, NULL())"),
        ],
        None,
    );
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();
    let batch_out = &out[0].batch;

    let symbols = batch_out.column(batch_out.schema().index_of("symbols").unwrap())
        .as_any().downcast_ref::<Float64Array>().unwrap();
    let mrtr = batch_out.column(batch_out.schema().index_of("mrtr_symbols").unwrap())
        .as_any().downcast_ref::<Float64Array>().unwrap();

    // Row 0: bits_per_sym=8 → symbols = 800*8/8 = 800
    assert!(!symbols.is_null(0));
    assert!((symbols.value(0) - 800.0).abs() < 1e-9, "symbols row0={}", symbols.value(0));
    assert!((mrtr.value(0) - 80.0).abs() < 1e-9,    "mrtr_symbols row0={}", mrtr.value(0));

    // Row 1: bits_per_sym=0 → NULL()
    assert!(symbols.is_null(1), "symbols must be null when bits_per_sym=0 (NULL() regression check)");
    assert!(mrtr.is_null(1),    "mrtr_symbols must be null when bits_per_sym=0");

    // Row 2: bits_per_sym=null → NULL()
    assert!(symbols.is_null(2), "symbols must be null when bits_per_sym=null");
}

// ─── Test 7: target_table="fl_cid_all" (named table routing) ─────────────────
//
// level2-mach3-dsmac-sdfid-usage-1min and level2-multicast-sdfid-usage-1min use
// named tables ("fl_cid_all", "rl_cid_all") not just "0"/"1"/"2" numeric strings.
// The target_table filter must do an exact string match on table_name.

#[tokio::test]
async fn test_named_table_routing_fl_cid_all() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("cid_type", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec!["fl_xport"]))],
    ).unwrap();

    let stage = stage_with_target(
        vec![expr("_keep_cid", "IF(cid_type = 'fl_xport', 1, 0)")],
        Some("fl_cid_all"),
    );
    let ctx = test_ctx();

    // Wrong table — must pass through
    let wrong = StageBatch::named("rl_cid_all", batch.clone(), 0);
    let out_wrong = stage.process(wrong, &ctx).await.unwrap();
    assert!(out_wrong[0].batch.schema().index_of("_keep_cid").is_err(),
        "_keep_cid must NOT appear for rl_cid_all batch");

    // Correct table — must be processed
    let correct = StageBatch::named("fl_cid_all", batch.clone(), 0);
    let out_correct = stage.process(correct, &ctx).await.unwrap();
    let keep = out_correct[0].batch
        .column(out_correct[0].batch.schema().index_of("_keep_cid").unwrap())
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(keep.value(0), 1);
}

// ─── Test 8: empty columns list → batch passes through unchanged ──────────────

#[tokio::test]
async fn test_empty_columns_no_op() {
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![7i64]))],
    ).unwrap();

    let stage = ExpressionStage { columns: vec![], target_table: None };
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    assert_eq!(out.len(), 1);
    assert_eq!(out[0].batch.num_columns(), 1, "no columns added");
}

// ─── Test 9: IS_NULL() — complement of IS_NOT_NULL ───────────────────────────
//
// IS_NULL(col) returns 1.0 for null rows, 0.0 for non-null rows.
// Added alongside IS_NOT_NULL but has no dedicated test. Used in pipelines that need
// an explicit null-check flag (inverse of the IS_NOT_NULL pattern in SINR formulas).

#[tokio::test]
async fn test_is_null_function() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("bits_per_sym", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Float64Array::from(vec![Some(8.0f64), None, Some(0.0)]))],
    ).unwrap();

    // IS_NULL(bits_per_sym): 0.0 for non-null, 1.0 for null
    let stage = stage_with_target(
        vec![expr("is_missing", "IS_NULL(bits_per_sym)")],
        None,
    );
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let col = out[0].batch
        .column(out[0].batch.schema().index_of("is_missing").unwrap())
        .as_any().downcast_ref::<Float64Array>().unwrap();
    assert!((col.value(0) - 0.0).abs() < 1e-9, "non-null → IS_NULL = 0.0");
    assert!((col.value(1) - 1.0).abs() < 1e-9, "null → IS_NULL = 1.0");
    assert!((col.value(2) - 0.0).abs() < 1e-9, "0.0 value is non-null → IS_NULL = 0.0");
}
