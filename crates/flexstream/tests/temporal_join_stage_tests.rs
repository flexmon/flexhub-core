//! Tests for TemporalJoinStage::process() — the stage wrapper around TemporalLookupTable::enrich().
//!
//! The underlying TemporalLookupTable data-structure (upsert, probe_at, history pruning)
//! is already tested inline in src/engine/temporal_join.rs. These tests cover the
//! STAGE-level behaviour that is only exercised via Stage::process():
//!   - Schema-based column index resolution (→ error if key/ts column missing)
//!   - LEFT-join semantics: non-matching rows get null-filled enriched columns
//!   - table_name and epoch are preserved in the output StageBatch
//!   - Multiple join ops are applied in sequence on the same batch
//!   - `prefer_match` and `match_mode` reach the probe

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::config::pipeline::TemporalMatchMode;
use flexstream::engine::join::LookupValue;
use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::temporal_join::{PreferMatch, TemporalJoinOp, TemporalJoinStage};
use flexstream::engine::temporal_join::TemporalLookupTable;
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

/// Build a minimal batch: macaddr (Utf8) + record_ts (Int64).
fn make_batch(macs: &[Option<&str>], ts_vals: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("macaddr",   DataType::Utf8,  true),
        Field::new("record_ts", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(macs.iter().map(|m| *m).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(ts_vals.to_vec())),
        ],
    ).unwrap()
}

// ─── Test 1: matching key+ts → enriched column appended ──────────────────────

#[tokio::test]
async fn test_temporal_join_stage_enriches_matching_rows() {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["terminal_type".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));
    // Upsert a terminal entry: macaddr="aabb" had terminal_type="V2" at record_ts=1000
    table.upsert("aabb".into(), vec![LookupValue::Utf8("V2".into())], 1000);

    let stage = TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "sms".into(),
            lookup_table: Arc::clone(&table),
            join_key_column: "macaddr".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 300,
            match_mode: TemporalMatchMode::Nearest,
            prefer_match: None,
        }],
    };

    let batch = make_batch(&[Some("aabb")], &[1100]); // 100s after upsert → within 300s
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 42), &ctx).await.unwrap();

    assert_eq!(out.len(), 1);
    let out_batch = &out[0].batch;
    let tt_col = out_batch.column(out_batch.schema().index_of("terminal_type").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(tt_col.value(0), "V2", "matching key must be enriched");
    assert!(!tt_col.is_null(0));
}

// ─── Test 2: non-matching key → null-filled enriched columns ─────────────────

#[tokio::test]
async fn test_temporal_join_stage_null_fills_no_match() {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["terminal_type".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));
    table.upsert("aabb".into(), vec![LookupValue::Utf8("V2".into())], 1000);

    let stage = TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "sms".into(),
            lookup_table: Arc::clone(&table),
            join_key_column: "macaddr".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 300,
            match_mode: TemporalMatchMode::Nearest,
            prefer_match: None,
        }],
    };

    // "ccdd" is not in the table → LEFT join → null
    let batch = make_batch(&[Some("aabb"), Some("ccdd")], &[1100, 1100]);
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let tt_col = out[0].batch.column(out[0].batch.schema().index_of("terminal_type").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(tt_col.value(0), "V2");
    assert!(tt_col.is_null(1), "unknown mac → null terminal_type (LEFT join semantics)");
}

// ─── Test 3: max_lag_secs exceeded → null (stale entry ignored) ──────────────

#[tokio::test]
async fn test_temporal_join_stage_stale_entry_beyond_max_lag_gives_null() {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["terminal_type".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));
    // Entry at ts=1000, query at ts=1400 → lag=400s > max_lag_secs=300
    table.upsert("aabb".into(), vec![LookupValue::Utf8("V2".into())], 1000);

    let stage = TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "sms".into(),
            lookup_table: Arc::clone(&table),
            join_key_column: "macaddr".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 300,
            match_mode: TemporalMatchMode::Nearest,
            prefer_match: None,
        }],
    };

    let batch = make_batch(&[Some("aabb")], &[1400]);
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let tt_col = out[0].batch.column(out[0].batch.schema().index_of("terminal_type").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert!(tt_col.is_null(0), "entry older than max_lag_secs must produce null");
}

// ─── Test 4: missing key column → returns error ───────────────────────────────

#[tokio::test]
async fn test_temporal_join_stage_missing_key_column_returns_error() {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["terminal_type".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));

    let stage = TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "sms".into(),
            lookup_table: Arc::clone(&table),
            join_key_column: "nonexistent_column".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 300,
            match_mode: TemporalMatchMode::Nearest,
            prefer_match: None,
        }],
    };

    let batch = make_batch(&[Some("aabb")], &[1000]);
    let ctx = test_ctx();
    let result = stage.process(StageBatch::new(batch, 0), &ctx).await;
    assert!(result.is_err(), "missing key column must return an error");
}

// ─── Test 5: table_name and epoch are preserved through the stage ─────────────

#[tokio::test]
async fn test_temporal_join_stage_preserves_table_name_and_epoch() {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["bits_per_sym".into()],
        vec![DataType::Float64],
        3600,
        86400,
    ));
    table.upsert("aabb".into(), vec![LookupValue::Float64(8.0)], 1000);

    let stage = TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "modcod".into(),
            lookup_table: Arc::clone(&table),
            join_key_column: "macaddr".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 300,
            match_mode: TemporalMatchMode::Nearest,
            prefer_match: None,
        }],
    };

    let batch = make_batch(&[Some("aabb")], &[1050]);
    let ctx = test_ctx();
    let input = StageBatch::named("cid_records", batch, 9876);
    let out = stage.process(input, &ctx).await.unwrap();

    assert_eq!(out[0].table_name.as_deref(), Some("cid_records"), "table_name must pass through");
    assert_eq!(out[0].epoch, 9876, "epoch must pass through");

    let bps = out[0].batch.column(out[0].batch.schema().index_of("bits_per_sym").unwrap())
        .as_any().downcast_ref::<Float64Array>().unwrap();
    assert!((bps.value(0) - 8.0).abs() < 1e-9);
}

// ─── Test 6: multiple join ops applied in sequence ────────────────────────────

#[tokio::test]
async fn test_temporal_join_stage_multiple_ops_applied_in_sequence() {
    // First table: macaddr → terminal_type
    let type_table = Arc::new(TemporalLookupTable::new(
        vec!["terminal_type".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));
    type_table.upsert("aabb".into(), vec![LookupValue::Utf8("V2".into())], 1000);

    // Second table: macaddr → bits_per_sym
    let modcod_table = Arc::new(TemporalLookupTable::new(
        vec!["bits_per_sym".into()],
        vec![DataType::Float64],
        3600,
        86400,
    ));
    modcod_table.upsert("aabb".into(), vec![LookupValue::Float64(6.0)], 1000);

    let stage = TemporalJoinStage {
        joins: vec![
            TemporalJoinOp {
                alias: "sms".into(),
                lookup_table: Arc::clone(&type_table),
                join_key_column: "macaddr".into(),
                target_ts_column: "record_ts".into(),
                max_lag_secs: 300,
                match_mode: TemporalMatchMode::Nearest,
                prefer_match: None,
            },
            TemporalJoinOp {
                alias: "modcod".into(),
                lookup_table: Arc::clone(&modcod_table),
                join_key_column: "macaddr".into(),
                target_ts_column: "record_ts".into(),
                max_lag_secs: 300,
                match_mode: TemporalMatchMode::Nearest,
                prefer_match: None,
            },
        ],
    };

    let batch = make_batch(&[Some("aabb")], &[1100]);
    let ctx = test_ctx();
    let out = stage.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let schema = out[0].batch.schema();
    assert!(schema.index_of("terminal_type").is_ok(), "first join result must be present");
    assert!(schema.index_of("bits_per_sym").is_ok(), "second join result must be present");

    let tt = out[0].batch.column(schema.index_of("terminal_type").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    let bps = out[0].batch.column(schema.index_of("bits_per_sym").unwrap())
        .as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(tt.value(0), "V2");
    assert!((bps.value(0) - 6.0).abs() < 1e-9);
}

// ─── prefer_match: matching bsid beats a nearer NDR; missing column errors ───

fn make_bsid_batch(bsids: &[Option<&str>], ts_vals: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("macaddr",   DataType::Utf8,  true),
        Field::new("record_ts", DataType::Int64, false),
        Field::new("bsid",      DataType::Utf8,  true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("aabb"); bsids.len()])),
            Arc::new(Int64Array::from(ts_vals.to_vec())),
            Arc::new(StringArray::from(bsids.to_vec())),
        ],
    ).unwrap()
}

fn ndr_stage(prefer: bool) -> TemporalJoinStage {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["carrier_id".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));
    table.upsert("aabb".into(), vec![LookupValue::Utf8("A".into())], 1000);
    table.upsert("aabb".into(), vec![LookupValue::Utf8("B".into())], 1100);
    TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "mmcms".into(),
            lookup_table: table,
            join_key_column: "macaddr".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 300,
            match_mode: TemporalMatchMode::Nearest,
            prefer_match: prefer.then(|| PreferMatch { left_column: "bsid".into(), value_idx: 0 }),
        }],
    }
}

fn carrier_ids(out: &[StageBatch]) -> Vec<String> {
    let schema = out[0].batch.schema();
    let c = out[0].batch.column(schema.index_of("carrier_id").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    (0..c.len()).map(|i| c.value(i).to_string()).collect()
}

#[tokio::test]
async fn test_temporal_join_stage_prefer_match() {
    // 1090 is nearer the B NDR (1100); row bsid A matches the earlier NDR.
    let batch = make_bsid_batch(&[Some("A"), Some("C"), None], &[1090, 1090, 1090]);
    let ctx = test_ctx();

    let off = ndr_stage(false).process(StageBatch::new(batch.clone(), 0), &ctx).await.unwrap();
    assert_eq!(carrier_ids(&off), ["B", "B", "B"], "without prefer_match the nearest NDR wins");

    let on = ndr_stage(true).process(StageBatch::new(batch, 0), &ctx).await.unwrap();
    assert_eq!(carrier_ids(&on), ["A", "B", "B"], "matching bsid wins; no match / null bsid → nearest");
}

#[tokio::test]
async fn test_temporal_join_stage_prefer_match_missing_column_errors() {
    let batch = make_batch(&[Some("aabb")], &[1090]);
    let err = ndr_stage(true).process(StageBatch::new(batch, 0), &test_ctx()).await.err().unwrap();
    assert!(err.to_string().contains("prefer_match column 'bsid'"), "{err}");
}

#[test]
fn test_temporal_join_config_prefer_match_is_optional() {
    use flexstream::config::pipeline::TemporalJoinConfig;
    let base = "source: mmcms\non: [{ left: macaddr, right: macaddress }]\nselect: [carrier_id]\nleft_ts_field: bucket_ts\n";
    let off: TemporalJoinConfig = serde_yaml::from_str(base).unwrap();
    assert!(off.prefer_match.is_none());
    let on: TemporalJoinConfig = serde_yaml::from_str(
        &format!("{base}prefer_match: {{ left: bsid, right: carrier_id }}\n")).unwrap();
    let pm = on.prefer_match.unwrap();
    assert_eq!((pm.left.as_str(), pm.right.as_str()), ("bsid", "carrier_id"));
}

// ─── match_mode: at_or_before never uses an entry after target_ts ────────────

#[tokio::test]
async fn test_temporal_join_stage_at_or_before() {
    let table = Arc::new(TemporalLookupTable::new(
        vec!["carrier_id".into()],
        vec![DataType::Utf8],
        3600,
        86400,
    ));
    table.upsert("aabb".into(), vec![LookupValue::Utf8("A".into())], 1000);
    table.upsert("aabb".into(), vec![LookupValue::Utf8("B".into())], 1100);
    let stage = TemporalJoinStage {
        joins: vec![TemporalJoinOp {
            alias: "mmcms".into(),
            lookup_table: table,
            join_key_column: "macaddr".into(),
            target_ts_column: "record_ts".into(),
            max_lag_secs: 60,
            match_mode: TemporalMatchMode::AtOrBefore,
            prefer_match: None,
        }],
    };

    // 1050: A is 50s old (B is equally near but after) → A.
    // 1090: B is 10s ahead, A is 90s old (> 60s lag) → null; nearest would pick B.
    // 1100: B, equal timestamp. 990: only after-entries exist → null.
    let batch = make_batch(&[Some("aabb"); 4], &[1050, 1090, 1100, 990]);
    let out = stage.process(StageBatch::new(batch, 0), &test_ctx()).await.unwrap();
    let c = out[0].batch.column(out[0].batch.schema().index_of("carrier_id").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    let got: Vec<Option<&str>> = (0..c.len()).map(|i| (!c.is_null(i)).then(|| c.value(i))).collect();
    assert_eq!(got, [Some("A"), None, Some("B"), None]);
}

#[test]
fn test_temporal_join_config_right_ts_field_and_match_mode_defaults() {
    use flexstream::config::pipeline::TemporalJoinConfig;
    let base = "source: mmcms\non: [{ left: macaddr, right: macaddress }]\nselect: [carrier_id]\nleft_ts_field: bucket_ts\n";
    let parse = |extra: &str| -> TemporalJoinConfig {
        serde_yaml::from_str(&format!("{base}{extra}")).unwrap()
    };

    let default = parse("");
    assert_eq!(default.right_ts_field, "record_ts");
    assert_eq!(default.match_mode, TemporalMatchMode::Nearest);

    assert_eq!(parse("right_ts_field: event_ts\n").right_ts_field, "event_ts");
    assert_eq!(parse("match_mode: nearest\n").match_mode, TemporalMatchMode::Nearest);
    assert_eq!(parse("match_mode: at_or_before\n").match_mode, TemporalMatchMode::AtOrBefore);

    let unknown: Result<TemporalJoinConfig, _> =
        serde_yaml::from_str(&format!("{base}match_mode: at_or_after\n"));
    assert!(unknown.is_err(), "at_or_after is not a supported match_mode");
}
