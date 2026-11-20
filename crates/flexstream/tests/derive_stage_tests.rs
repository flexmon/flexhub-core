//! Tests for DeriveStage functions not covered by inline tests in derive.rs.
//!
//! Covered here:
//!   - CONCAT('literal', col)   — used by level2-mach3-dsmac-sdfid-usage-1min to
//!     synthesize multi-source keys like 'mcast_' + sdfid (Int64 or Utf8)
//!   - COALESCE on Dictionary<UInt32, Utf8> — h3_enrich returns Dictionary output;
//!     COALESCE(h3_col, fallback_utf8_col) must handle the mixed types without panic
//!   - ts_to_unix_secs auto-detection: YEAR() on millisecond and microsecond timestamps
//!     must land on the correct year (not 1970 from a missed /1000 or /1_000_000)

use std::sync::Arc;

use arrow::array::{Array, DictionaryArray, Int32Array, Int64Array, StringArray, StringDictionaryBuilder};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, UInt32Type};
use arrow::record_batch::RecordBatch;

use flexstream::config::pipeline::DeriveConfig;
use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::derive::DeriveStage;
use flexstream::metrics::prometheus::FlexStreamMetrics;

fn test_ctx() -> StageContext {
    StageContext {
        metrics: Arc::new(FlexStreamMetrics::new("test")),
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

fn derive(output: &str, expr: &str) -> DeriveConfig {
    DeriveConfig { output: output.into(), expr: expr.into() }
}

fn stage(columns: Vec<DeriveConfig>) -> DeriveStage {
    DeriveStage { target_table: None, columns }
}

// ─── CONCAT tests ─────────────────────────────────────────────────────────────

// From level2-mach3-dsmac-sdfid-usage-1min: synthesise compound key like 'mcast_' + sdfid.
// sdfid may be Int64 (typical) or Utf8 (string SDFID fields).

#[tokio::test]
async fn test_concat_literal_with_utf8_column() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sdfid", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(vec![Some("abc123"), None, Some("def456")]))],
    ).unwrap();

    let s = stage(vec![derive("mcast_sdfid", "CONCAT('mcast_', sdfid)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let col = out[0].batch.column(out[0].batch.schema().index_of("mcast_sdfid").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(col.value(0), "mcast_abc123");
    assert!(col.is_null(1), "null input → null output");
    assert_eq!(col.value(2), "mcast_def456");
}

#[tokio::test]
async fn test_concat_literal_with_int64_column() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sdfid", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![Some(12345i64), None, Some(99999)]))],
    ).unwrap();

    let s = stage(vec![derive("mcast_sdfid", "CONCAT('mcast_', sdfid)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let col = out[0].batch.column(out[0].batch.schema().index_of("mcast_sdfid").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(col.value(0), "mcast_12345");
    assert!(col.is_null(1), "null Int64 → null output");
    assert_eq!(col.value(2), "mcast_99999");
}

#[tokio::test]
async fn test_concat_literal_with_int32_column() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("chip_rate", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![4, 8, 16]))],
    ).unwrap();

    let s = stage(vec![derive("chip_key", "CONCAT('rate_', chip_rate)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let col = out[0].batch.column(out[0].batch.schema().index_of("chip_key").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(col.value(0), "rate_4");
    assert_eq!(col.value(1), "rate_8");
    assert_eq!(col.value(2), "rate_16");
}

// ─── CONCAT with several columns and literals ────────────────────────────────
//
// Builds a single key column from several columns, e.g. a composite entity_key:
// CONCAT(site, ':', unit). Quoted args are literals, bare args are columns.

/// A batch with `site` (Utf8) and `unit` (Int64).
fn site_unit_batch(site: Vec<Option<&str>>, unit: Vec<Option<i64>>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("site", DataType::Utf8, true),
        Field::new("unit", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(site)), Arc::new(Int64Array::from(unit))],
    ).unwrap()
}

async fn derive_strings(batch: RecordBatch, output: &str, expr: &str) -> StringArray {
    let out = stage(vec![derive(output, expr)])
        .process(StageBatch::new(batch, 0), &test_ctx()).await.unwrap();
    out[0].batch.column(out[0].batch.schema().index_of(output).unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap().clone()
}

#[tokio::test]
async fn test_concat_two_columns_with_literal_separator() {
    let batch = site_unit_batch(vec![Some("aa01"), Some("bb02")], vec![Some(7), Some(12)]);
    let col = derive_strings(batch, "entity_id", "CONCAT(site, ':', unit)").await;
    assert_eq!(col.value(0), "aa01:7");
    assert_eq!(col.value(1), "bb02:12");
}

#[tokio::test]
async fn test_concat_three_or_more_columns() {
    // Any number of columns, mixed with literals in any position and type.
    let schema = Arc::new(Schema::new(vec![
        Field::new("site", DataType::Utf8, true),
        Field::new("unit", DataType::Int64, true),
        Field::new("slot", DataType::Int32, true),
        Field::new("zone", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("aa01"), Some("bb02")])),
            Arc::new(Int64Array::from(vec![Some(7), Some(12)])),
            Arc::new(Int32Array::from(vec![Some(3), None])),
            Arc::new(StringArray::from(vec![Some("east"), Some("west")])),
        ],
    ).unwrap();
    let col = derive_strings(batch, "entity_id", "CONCAT('k-', site, ':', unit, ':', slot, '/', zone)").await;
    assert_eq!(col.value(0), "k-aa01:7:3/east");
    assert!(col.is_null(1), "any null column among several → null");
}

#[tokio::test]
async fn test_concat_columns_without_literal() {
    let batch = site_unit_batch(vec![Some("aa01")], vec![Some(7)]);
    let col = derive_strings(batch, "entity_id", "CONCAT(site, unit)").await;
    assert_eq!(col.value(0), "aa017");
}

#[tokio::test]
async fn test_concat_null_in_any_column_gives_null() {
    // A null part must not collapse into a shared key like "aa01:" — the whole
    // result is null, so key-based consumers skip the row instead.
    let batch = site_unit_batch(vec![Some("aa01"), None, Some("cc03")], vec![None, Some(5), Some(9)]);
    let col = derive_strings(batch, "entity_id", "CONCAT(site, ':', unit)").await;
    assert!(col.is_null(0), "null unit → null");
    assert!(col.is_null(1), "null site → null");
    assert_eq!(col.value(2), "cc03:9");
}

#[tokio::test]
async fn test_concat_literal_may_contain_comma_and_paren() {
    let batch = site_unit_batch(vec![Some("aa01")], vec![Some(7)]);
    let col = derive_strings(batch, "label", "CONCAT(site, ', (', unit, ')')").await;
    assert_eq!(col.value(0), "aa01, (7)");
}

#[tokio::test]
async fn test_concat_dictionary_column() {
    // enum32 output columns arrive dictionary-encoded.
    let mut b = StringDictionaryBuilder::<UInt32Type>::new();
    b.append_value("aa01");
    b.append_null();
    let dict: DictionaryArray<UInt32Type> = b.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("site", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), true),
        Field::new("unit", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(dict), Arc::new(Int64Array::from(vec![Some(7), Some(8)]))],
    ).unwrap();
    let col = derive_strings(batch, "entity_id", "CONCAT(site, ':', unit)").await;
    assert_eq!(col.value(0), "aa01:7");
    assert!(col.is_null(1), "null dictionary value → null");
}

#[tokio::test]
async fn test_concat_unknown_column_errors() {
    let batch = site_unit_batch(vec![Some("aa01")], vec![Some(7)]);
    let err = stage(vec![derive("k", "CONCAT(site, ':', nope)")])
        .process(StageBatch::new(batch, 0), &test_ctx()).await.unwrap_err();
    assert!(err.to_string().contains("nope"), "error names the missing column: {err}");
}

#[tokio::test]
async fn test_concat_requires_at_least_two_args() {
    let batch = site_unit_batch(vec![Some("aa01")], vec![Some(7)]);
    let err = stage(vec![derive("k", "CONCAT(site)")])
        .process(StageBatch::new(batch, 0), &test_ctx()).await.unwrap_err();
    assert!(err.to_string().contains("CONCAT"), "{err}");
}

// ─── COALESCE on Dictionary<UInt32, Utf8> columns ────────────────────────────
//
// h3_enrich emits Dictionary<UInt32, Utf8> columns (e.g. h3_r7).
// COALESCE(h3_col, fallback_utf8_col) must handle the mixed types.
// Before the utf8_or_dict_accessor fix, this panicked with a downcast failure
// because the accessor tried to cast Dictionary as plain StringArray.

#[tokio::test]
async fn test_coalesce_dict_utf8_primary_and_utf8_fallback() {
    // Build a Dictionary<UInt32, Utf8> column (as h3_enrich would emit)
    let mut dict_builder: StringDictionaryBuilder<UInt32Type> =
        StringDictionaryBuilder::new();
    dict_builder.append_value("872830827ffffff");
    dict_builder.append_null();                  // missing → should fall back
    dict_builder.append_value("872830823ffffff");
    let dict_col: DictionaryArray<UInt32Type> = dict_builder.finish();

    let fallback = StringArray::from(vec![
        Some("fallback_a"),
        Some("fallback_b"),  // fills the null dict row
        Some("fallback_c"),
    ]);

    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_r7",     DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), true),
        Field::new("h3_r7_raw", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(dict_col), Arc::new(fallback)],
    ).unwrap();

    let s = stage(vec![derive("h3_resolved", "COALESCE(h3_r7, h3_r7_raw)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let col = out[0].batch.column(out[0].batch.schema().index_of("h3_resolved").unwrap())
        .as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(col.value(0), "872830827ffffff", "dict value present → use dict");
    assert_eq!(col.value(1), "fallback_b",      "dict null → fall through to utf8");
    assert_eq!(col.value(2), "872830823ffffff", "dict value present → use dict");
}

// ─── ts_to_unix_secs branch tests ────────────────────────────────────────────
//
// bucket_ts in L2 pipelines is epoch milliseconds (e.g. 1_700_000_000_000).
// YEAR(bucket_ts) must auto-detect ms and divide by 1000 before calling
// Utc::timestamp_opt(), otherwise it would try to parse year ~55000 from a
// nanosecond-scale value and produce a wrong result.

#[tokio::test]
async fn test_year_from_millisecond_timestamp() {
    // 2023-11-14T22:13:20Z in milliseconds = 1_700_000_000_000
    let schema = Arc::new(Schema::new(vec![Field::new("bucket_ts", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_700_000_000_000i64]))],
    ).unwrap();

    let s = stage(vec![derive("yr", "YEAR(bucket_ts)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let yr = out[0].batch.column(out[0].batch.schema().index_of("yr").unwrap())
        .as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(yr.value(0), 2023, "millisecond bucket_ts must yield year 2023, not 1970 or garbage");
}

#[tokio::test]
async fn test_year_from_microsecond_timestamp() {
    // 2023-11-14T22:13:20Z in microseconds = 1_700_000_000_000_000
    let schema = Arc::new(Schema::new(vec![Field::new("bucket_ts", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_700_000_000_000_000i64]))],
    ).unwrap();

    let s = stage(vec![derive("yr", "YEAR(bucket_ts)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let yr = out[0].batch.column(out[0].batch.schema().index_of("yr").unwrap())
        .as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(yr.value(0), 2023, "microsecond bucket_ts must yield year 2023");
}

#[tokio::test]
async fn test_year_from_unix_second_timestamp() {
    // Verify the seconds path still works (regression guard)
    let schema = Arc::new(Schema::new(vec![Field::new("flow_end", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1_700_000_000i64]))],
    ).unwrap();

    let s = stage(vec![derive("yr", "YEAR(flow_end)")]);
    let ctx = test_ctx();
    let out = s.process(StageBatch::new(batch, 0), &ctx).await.unwrap();

    let yr = out[0].batch.column(out[0].batch.schema().index_of("yr").unwrap())
        .as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(yr.value(0), 2023, "second-epoch flow_end must yield year 2023");
}
