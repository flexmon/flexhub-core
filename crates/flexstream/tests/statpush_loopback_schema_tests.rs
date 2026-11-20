//! Tests for statpush loopback — why are _bytes_per_second fields null?
//!
//! Uses the ACTUAL registry schema from topic d86c306a (67 fields) and
//! replicates the exact FlexStream pipeline: LAG → derive → Avro publish.

use std::sync::Arc;

use apache_avro::types::Value as AvroValue;
use apache_avro::Schema as AvroSchema;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use dashmap::DashMap;

use flexstream::config::pipeline::{DeriveConfig, LagColumnSpec};
use flexstream::transform::derive::apply_derive;
use flexstream::transform::lag::LagState;

// ═══════════════════════════════════════════════════════════════
// Helpers
// ═══════════════════════════════════════════════════════════════

fn make_rlqs_batch(
    msid: &str,
    record_ts: i64,
    cid: i32,
    raw_bytes: i64,
    bytes_count: i64,
    acc_bytes: i64,
) -> RecordBatch {
    let fields = vec![
        Field::new("msid", DataType::Utf8, true),
        Field::new("record_ts", DataType::Int64, true),
        Field::new("cid", DataType::Int32, true),
        Field::new("raw_bytes", DataType::Int64, true),
        Field::new("bytes_count", DataType::Int64, true),
        Field::new("acc_bytes", DataType::Int64, true),
    ];
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(StringArray::from(vec![msid])),
        Arc::new(Int64Array::from(vec![record_ts])),
        Arc::new(Int32Array::from(vec![cid])),
        Arc::new(Int64Array::from(vec![raw_bytes])),
        Arc::new(Int64Array::from(vec![bytes_count])),
        Arc::new(Int64Array::from(vec![acc_bytes])),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn make_lag() -> LagState {
    LagState::new_shared(
        vec!["msid".into(), "cid".into()],
        vec![
            LagColumnSpec { source: "raw_bytes".into(), output: "raw_bytes_delta".into(), ..Default::default() },
            LagColumnSpec { source: "bytes_count".into(), output: "bytes_delta".into(), ..Default::default() },
            LagColumnSpec { source: "acc_bytes".into(), output: "acc_bytes_delta".into(), ..Default::default() },
        ],
        Arc::new(DashMap::new()),
        true,
    )
}

fn make_derive_configs() -> Vec<DeriveConfig> {
    vec![
        DeriveConfig { output: "ts_year".into(),   expr: "YEAR(record_ts)".into() },
        DeriveConfig { output: "ts_month".into(),  expr: "MONTH(record_ts)".into() },
        DeriveConfig { output: "ts_day".into(),    expr: "DAY(record_ts)".into() },
        DeriveConfig { output: "ts_hour".into(),   expr: "HOUR(record_ts)".into() },
        DeriveConfig { output: "ts_minute".into(), expr: "MINUTE(record_ts)".into() },
        DeriveConfig { output: "raw_bytes_per_second".into(), expr: "raw_bytes_delta / 10".into() },
        DeriveConfig { output: "bytes_per_second".into(),     expr: "bytes_delta / 10".into() },
        DeriveConfig { output: "acc_bytes_per_second".into(), expr: "acc_bytes_delta / 10".into() },
    ]
}

fn make_real_registry_schema() -> AvroSchema {
    let json = r#"{
        "type": "record",
        "name": "record",
        "namespace": "org.apache.flink.avro.generated",
        "fields": [
            {"name": "msid",                      "type": ["null", "string"],  "default": null},
            {"name": "statpush_version",           "type": ["null", "int"],     "default": null},
            {"name": "protocol_version",           "type": ["null", "string"],  "default": null},
            {"name": "an_id",                      "type": ["null", "int"],     "default": null},
            {"name": "beam_id",                    "type": ["null", "int"],     "default": null},
            {"name": "bsid",                       "type": ["null", "string"],  "default": null},
            {"name": "carrierd_id",                "type": ["null", "int"],     "default": null},
            {"name": "macd_id",                    "type": ["null", "int"],     "default": null},
            {"name": "realm",                      "type": ["null", "string"],  "default": null},
            {"name": "satellite",                  "type": ["null", "string"],  "default": null},
            {"name": "satellite_id",               "type": ["null", "int"],     "default": null},
            {"name": "service_area_id",            "type": ["null", "int"],     "default": null},
            {"name": "smac_fqdn",                  "type": ["null", "string"],  "default": null},
            {"name": "smac_name",                  "type": ["null", "string"],  "default": null},
            {"name": "terminal_type",              "type": ["null", "string"],  "default": null},
            {"name": "vasn",                       "type": ["null", "string"],  "default": null},
            {"name": "vno_id",                     "type": ["null", "string"],  "default": null},
            {"name": "vwa_cluster_name",           "type": ["null", "string"],  "default": null},
            {"name": "vwa_node_name",              "type": ["null", "string"],  "default": null},
            {"name": "waveform",                   "type": ["null", "string"],  "default": null},
            {"name": "metadata",                   "type": ["null", "string"],  "default": null},
            {"name": "cid",                        "type": ["null", "int"],     "default": null},
            {"name": "cid_type",                   "type": ["null", "int"],     "default": null},
            {"name": "sched_type",                 "type": ["null", "int"],     "default": null},
            {"name": "max_rate",                   "type": ["null", "double"],  "default": null},
            {"name": "is_accounted",               "type": ["null", "boolean"], "default": null},
            {"name": "sdfid",                      "type": ["null", "int"],     "default": null},
            {"name": "rx_pdus",                    "type": ["null", "int"],     "default": null},
            {"name": "drop_pdu_frags",             "type": ["null", "int"],     "default": null},
            {"name": "unfragmented_sdus",          "type": ["null", "int"],     "default": null},
            {"name": "sdu_fragments",              "type": ["null", "int"],     "default": null},
            {"name": "acc_pkts",                   "type": ["null", "int"],     "default": null},
            {"name": "sfid",                       "type": ["null", "int"],     "default": null},
            {"name": "is_hotspot_flow",            "type": ["null", "boolean"], "default": null},
            {"name": "direction",                  "type": ["null", "string"],  "default": null},
            {"name": "total_latency_ms",           "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_100ms",         "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_100ms_delta",   "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_200ms",         "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_200ms_delta",   "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_500ms",         "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_500ms_delta",   "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_1000ms",        "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_1000ms_delta",  "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_2000ms",        "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_2000ms_delta",  "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_5000ms",        "type": ["null", "int"],     "default": null},
            {"name": "packets_upto_5000ms_delta",  "type": ["null", "int"],     "default": null},
            {"name": "packets_over_5000ms",        "type": ["null", "int"],     "default": null},
            {"name": "packets_over_5000ms_delta",  "type": ["null", "int"],     "default": null},
            {"name": "raw_packets",                "type": ["null", "int"],     "default": null},
            {"name": "raw_packets_delta",          "type": ["null", "int"],     "default": null},
            {"name": "packets",                    "type": ["null", "int"],     "default": null},
            {"name": "packets_delta",              "type": ["null", "int"],     "default": null},
            {"name": "raw_bytes",                  "type": ["null", "int"],     "default": null},
            {"name": "raw_bytes_delta",            "type": ["null", "int"],     "default": null},
            {"name": "bytes_count",                "type": ["null", "int"],     "default": null},
            {"name": "bytes_delta",                "type": ["null", "int"],     "default": null},
            {"name": "acc_bytes",                  "type": ["null", "int"],     "default": null},
            {"name": "acc_bytes_delta",            "type": ["null", "int"],     "default": null},
            {"name": "raw_bytes_per_second",       "type": ["null", "int"],     "default": null},
            {"name": "bytes_per_second",           "type": ["null", "int"],     "default": null},
            {"name": "acc_bytes_per_second",       "type": ["null", "int"],     "default": null},
            {"name": "record_ts",                  "type": ["null", {"type": "long", "logicalType": "timestamp-millis"}], "default": null},
            {"name": "delta_record_ts",            "type": ["null", "int"],     "default": null},
            {"name": "qaflag",                     "type": ["null", "string"],  "default": null},
            {"name": "dt",                         "type": ["null", "string"],  "default": null},
            {"name": "ts_hr",                      "type": ["null", "string"],  "default": null},
            {"name": "ts_min",                     "type": ["null", "string"],  "default": null},
            {"name": "ts_sec",                     "type": ["null", "string"],  "default": null}
        ]
    }"#;
    AvroSchema::parse_str(json).unwrap()
}

fn simulate_publish(batch: &RecordBatch, avro_schema: &AvroSchema) -> Vec<(String, AvroValue)> {
    let arrow_schema = batch.schema();
    let mut result = Vec::new();
    if let AvroSchema::Record(ref rec) = *avro_schema {
        for avro_field in &rec.fields {
            let value = match arrow_schema.column_with_name(&avro_field.name) {
                Some((col_idx, arrow_field)) => {
                    let col = batch.column(col_idx);
                    if col.is_null(0) {
                        AvroValue::Union(0, Box::new(AvroValue::Null))
                    } else {
                        let inner = match arrow_field.data_type() {
                            DataType::Utf8 => AvroValue::String(
                                col.as_any().downcast_ref::<StringArray>().unwrap().value(0).to_string()),
                            DataType::Int32 => AvroValue::Int(
                                col.as_any().downcast_ref::<Int32Array>().unwrap().value(0)),
                            DataType::Int64 => AvroValue::Long(
                                col.as_any().downcast_ref::<Int64Array>().unwrap().value(0)),
                            DataType::Float64 => AvroValue::Double(
                                col.as_any().downcast_ref::<Float64Array>().unwrap().value(0)),
                            DataType::Boolean => AvroValue::Boolean(
                                col.as_any().downcast_ref::<BooleanArray>().unwrap().value(0)),
                            _ => AvroValue::Union(0, Box::new(AvroValue::Null)),
                        };
                        AvroValue::Union(1, Box::new(inner))
                    }
                }
                None => AvroValue::Union(0, Box::new(AvroValue::Null)),
            };
            result.push((avro_field.name.clone(), value));
        }
    }
    result
}

// ═══════════════════════════════════════════════════════════════
// Test 1: Normal pipeline — LAG + derive produces correct values
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_lag_then_derive_produces_bytes_per_second() {
    let lag = make_lag();
    lag.apply(&make_rlqs_batch("t1", 1773707900000, 1, 10000, 8000, 5000), 100).unwrap();
    let lagged = lag.apply(&make_rlqs_batch("t1", 1773707910000, 1, 15000, 12000, 7500), 110).unwrap();
    let derived = apply_derive(&lagged, &make_derive_configs()).unwrap();

    let raw_bps = derived.column_by_name("raw_bytes_per_second").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(raw_bps.value(0), 500, "5000/10 = 500");

    let bps = derived.column_by_name("bytes_per_second").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(bps.value(0), 400, "4000/10 = 400");

    let acc_bps = derived.column_by_name("acc_bytes_per_second").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(acc_bps.value(0), 250, "2500/10 = 250");

    println!("✅ LAG → derive: correct _bytes_per_second values");
}

// ═══════════════════════════════════════════════════════════════
// Test 2: NULL delta input → NULL _bytes_per_second output
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_null_delta_produces_null_bytes_per_second() {
    // Build a batch with NULL delta columns (simulates unclaimed LAG filter rows)
    let fields = vec![
        Field::new("msid", DataType::Utf8, true),
        Field::new("record_ts", DataType::Int64, true),
        Field::new("cid", DataType::Int32, true),
        Field::new("raw_bytes", DataType::Int64, true),
        Field::new("bytes_count", DataType::Int64, true),
        Field::new("acc_bytes", DataType::Int64, true),
        Field::new("raw_bytes_delta", DataType::Int64, true),
        Field::new("bytes_delta", DataType::Int64, true),
        Field::new("acc_bytes_delta", DataType::Int64, true),
    ];
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(StringArray::from(vec!["t1"])),
        Arc::new(Int64Array::from(vec![1773707910000i64])),
        Arc::new(Int32Array::from(vec![1i32])),
        Arc::new(Int64Array::from(vec![15000i64])),
        Arc::new(Int64Array::from(vec![12000i64])),
        Arc::new(Int64Array::from(vec![7500i64])),
        Arc::new(Int64Array::from(vec![None::<i64>])),  // NULL delta
        Arc::new(Int64Array::from(vec![None::<i64>])),  // NULL delta
        Arc::new(Int64Array::from(vec![None::<i64>])),  // NULL delta
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();

    let result = apply_derive(&batch, &make_derive_configs());
    assert!(result.is_ok(), "apply_derive should NOT fail on NULL inputs");
    let derived = result.unwrap();

    // _bytes_per_second should be NULL (not 0)
    let raw_bps = derived.column_by_name("raw_bytes_per_second").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(raw_bps.is_null(0), "raw_bytes_per_second should be NULL when delta is NULL");

    let bps = derived.column_by_name("bytes_per_second").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(bps.is_null(0), "bytes_per_second should be NULL when delta is NULL");

    let acc_bps = derived.column_by_name("acc_bytes_per_second").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(acc_bps.is_null(0), "acc_bytes_per_second should be NULL when delta is NULL");

    // Time columns should also be NULL when record_ts is present but non-NULL
    // (they use Int64 containing millis — so YEAR returns a weird value, but no crash)
    let ts_year = derived.column_by_name("ts_year").unwrap()
        .as_any().downcast_ref::<Int32Array>().unwrap();
    assert!(!ts_year.is_null(0), "ts_year should NOT be null (record_ts is not null)");

    println!("✅ NULL deltas → NULL _bytes_per_second (not 0)");
}

// ═══════════════════════════════════════════════════════════════
// Test 3: NULL record_ts → NULL time columns (YEAR, MONTH, etc.)
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_null_timestamp_produces_null_time_columns() {
    let fields = vec![
        Field::new("record_ts", DataType::Int64, true),
        Field::new("some_delta", DataType::Int64, true),
    ];
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(vec![None::<i64>])),  // NULL timestamp
        Arc::new(Int64Array::from(vec![5000i64])),
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();

    let configs = vec![
        DeriveConfig { output: "ts_year".into(), expr: "YEAR(record_ts)".into() },
        DeriveConfig { output: "rate".into(), expr: "some_delta / 10".into() },
    ];
    let derived = apply_derive(&batch, &configs).unwrap();

    // YEAR should be NULL
    let ts_year = derived.column_by_name("ts_year").unwrap()
        .as_any().downcast_ref::<Int32Array>().unwrap();
    assert!(ts_year.is_null(0), "YEAR(NULL) should be NULL");

    // rate should still be computed (non-null input)
    let rate = derived.column_by_name("rate").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(rate.value(0), 500, "5000/10 = 500");

    println!("✅ NULL timestamp → NULL YEAR/MONTH/etc, non-null arithmetic still works");
}

// ═══════════════════════════════════════════════════════════════
// Test 4: Division by zero literal → NULL
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_division_by_zero_literal_produces_null() {
    let fields = vec![Field::new("val", DataType::Int64, true)];
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(vec![5000i64])),
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();

    let configs = vec![
        DeriveConfig { output: "bad_rate".into(), expr: "val / 0".into() },
    ];
    let derived = apply_derive(&batch, &configs).unwrap();

    let bad_rate = derived.column_by_name("bad_rate").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(bad_rate.is_null(0), "division by 0 should produce NULL");

    println!("✅ Division by zero → NULL (not panic)");
}

// ═══════════════════════════════════════════════════════════════
// Test 5: Mixed rows — some NULL, some valid
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_mixed_null_and_valid_rows() {
    let fields = vec![
        Field::new("record_ts", DataType::Int64, true),
        Field::new("raw_bytes_delta", DataType::Int64, true),
    ];
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(vec![
            Some(1773707910000i64),  // row 0: valid
            None,                    // row 1: NULL
            Some(1773707920000i64),  // row 2: valid
        ])),
        Arc::new(Int64Array::from(vec![
            Some(5000i64),  // row 0: valid
            Some(3000i64),  // row 1: valid (even though ts is null)
            None,           // row 2: NULL
        ])),
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();

    let configs = vec![
        DeriveConfig { output: "ts_year".into(), expr: "YEAR(record_ts)".into() },
        DeriveConfig { output: "rate".into(), expr: "raw_bytes_delta / 10".into() },
    ];
    let derived = apply_derive(&batch, &configs).unwrap();

    let ts_year = derived.column_by_name("ts_year").unwrap()
        .as_any().downcast_ref::<Int32Array>().unwrap();
    assert!(!ts_year.is_null(0), "row 0: valid ts → valid year");
    assert!(ts_year.is_null(1), "row 1: NULL ts → NULL year");
    assert!(!ts_year.is_null(2), "row 2: valid ts → valid year");

    let rate = derived.column_by_name("rate").unwrap()
        .as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(rate.value(0), 500, "row 0: 5000/10 = 500");
    assert_eq!(rate.value(1), 300, "row 1: 3000/10 = 300");
    assert!(rate.is_null(2), "row 2: NULL delta → NULL rate");

    println!("✅ Mixed rows: nulls propagated correctly per-row");
}

// ═══════════════════════════════════════════════════════════════
// Test 6: Avro publish with real schema + NULL values
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_avro_publish_null_bytes_per_second() {
    let lag = make_lag();
    lag.apply(&make_rlqs_batch("t1", 1773707900000, 1, 1000, 800, 500), 100).unwrap();
    let lagged = lag.apply(&make_rlqs_batch("t1", 1773707910000, 1, 2000, 1600, 1000), 110).unwrap();
    let derived = apply_derive(&lagged, &make_derive_configs()).unwrap();

    let schema = make_real_registry_schema();
    let record = simulate_publish(&derived, &schema);

    let target = ["raw_bytes_per_second", "bytes_per_second", "acc_bytes_per_second"];
    println!("\n📋 Published _bytes_per_second fields:");
    for (name, value) in &record {
        if target.contains(&name.as_str()) {
            let display = match value {
                AvroValue::Union(0, _) => "NULL ❌".to_string(),
                AvroValue::Union(_, inner) => format!("{:?} ✅", inner),
                other => format!("{:?}", other),
            };
            println!("  {} = {}", name, display);
        }
    }

    for name in &target {
        let (_, val) = record.iter().find(|(n, _)| n == name).unwrap();
        assert!(!matches!(val, AvroValue::Union(0, _)), "{} should NOT be null", name);
    }
    println!("✅ Avro publish: _bytes_per_second fields are populated");
}
