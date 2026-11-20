//! Performance regression test for `kv_array_extract`.
//!
//! Gated behind `#[ignore]` so `cargo test` stays fast in CI. Run with:
//!
//!   cargo test --release --test kv_array_extract_perf -- --ignored --nocapture
//!
//! The 50ms budget comes from plans/level1-mm-events-flexstream-migration.md
//! §1.2: "10K rows with 30-element arrays should complete in <50 ms in
//! release mode." The ceiling is calibrated for typical dev hardware
//! (Apple M-series / modern x86-64). On slower CI runners, raise to 150 ms
//! and document the host class assumption inline. Do NOT remove the test
//! to avoid CI flakes — that defeats the regression-detection purpose.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::kv_array_extract::{KvArrayExtractStage, KvColumn};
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
        loopback_map: Arc::new(std::collections::HashMap::new()),
        bq_window_collector: None,
    }
}

/// Build a 30-element JSON array string mixing all four scalar types
/// (string, i32, f64, bool→string-coerced) plus a few aliases that need
/// remapping. Mirrors the production mmcms.events payload shape.
fn build_30_field_array_json() -> String {
    let mut s = String::with_capacity(2048);
    s.push('[');
    let entries: [(&str, &str); 30] = [
        // 4 strings
        ("mtMacAddr", r#""AA:BB:CC:DD:EE:FF""#),
        ("rlSymbolRate", r#""QPSK_1_2""#),
        ("countryCode", r#""US""#),
        ("beamHoOutcome", r#""SUCCESS""#),
        // 6 floats
        ("latitude", "37.5"),
        ("longtiude", "-122.1"),  // typo alias, exercises alias_index lookup
        ("altitude", "35000.0"),
        ("northSouthVelocity", "-12.3"),
        ("eastWestVelocity", "456.7"),
        ("flSinr", "11.2"),
        // 6 i32
        ("satelliteId", "2"),
        ("toSatelliteId", "3"),
        ("fromSatelliteId", "1"),
        ("beamId", "42"),
        ("fromBeamId", "10"),
        ("toBeamId", "20"),
        // 6 string fallbacks (numeric-as-string to exercise coercion)
        ("rlSinr", "8.4"),
        ("reportSeqNumber", "99"),
        ("beamHoOutcomeCode", "0"),
        ("beamHoIterationNumber", "1"),
        ("carrierId", r#""C7""#),
        ("fromCarrierId", r#""C1""#),
        // 8 string-typed fields
        ("toCarrierId", r#""C2""#),
        ("beamHoEventSequenceNumber", r#""seq-001""#),
        ("lastBeamHoEventSequenceNumber", r#""seq-000""#),
        ("beamHoTimestamp", r#""2026-01-01T00:00:00Z""#),
        ("mmForwardTimestamp", r#""2026-01-01T00:00:00Z""#),
        ("eventTimestamp", r#""2026-01-01T00:00:00Z""#),
        ("remainingTime", r#""60""#),
        ("coverageState", r#""IN_COVERAGE""#),
    ];
    for (i, (name, value)) in entries.iter().enumerate() {
        if i > 0 { s.push(','); }
        s.push_str(&format!(r#"{{"field_name":"{}","field_value":{}}}"#, name, value));
    }
    s.push(']');
    s
}

/// Build a stage with all 30 production columns mirroring the YAML at
/// pipelines/level1-mmcms-events.yaml.
fn build_production_stage() -> KvArrayExtractStage {
    let columns = vec![
        KvColumn { aliases: vec!["mtMacAddr".into()],                       output: "macaddress".into(),                          target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["macAddress".into()],                      output: "mac_address".into(),                         target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["latitude".into()],                        output: "latitude".into(),                            target_type: DataType::Float64 },
        KvColumn { aliases: vec!["longitude".into(), "longtiude".into()],   output: "longitude".into(),                           target_type: DataType::Float64 },
        KvColumn { aliases: vec!["altitude".into()],                        output: "altitude".into(),                            target_type: DataType::Float64 },
        KvColumn { aliases: vec!["northSouthVelocity".into()],              output: "nsvelocity".into(),                          target_type: DataType::Float64 },
        KvColumn { aliases: vec!["eastWestVelocity".into()],                output: "ewvelocity".into(),                          target_type: DataType::Float64 },
        KvColumn { aliases: vec!["flSinr".into()],                          output: "fl_sinr".into(),                             target_type: DataType::Float64 },
        KvColumn { aliases: vec!["rlSinr".into()],                          output: "rl_sinr".into(),                             target_type: DataType::Float64 },
        KvColumn { aliases: vec!["rlSymbolRate".into()],                    output: "rl_symbol_rate".into(),                      target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["satelliteId".into()],                     output: "satelliteid".into(),                         target_type: DataType::Int32 },
        KvColumn { aliases: vec!["toSatelliteId".into()],                   output: "to_satellite_id_ho_event".into(),            target_type: DataType::Int32 },
        KvColumn { aliases: vec!["fromSatelliteId".into()],                 output: "from_satellite_id_ho_event".into(),          target_type: DataType::Int32 },
        KvColumn { aliases: vec!["beamId".into()],                          output: "beamid".into(),                              target_type: DataType::Int32 },
        KvColumn { aliases: vec!["fromBeamId".into()],                      output: "from_beam_id_ho_event".into(),               target_type: DataType::Int32 },
        KvColumn { aliases: vec!["toBeamId".into()],                        output: "to_beam_id_ho_event".into(),                 target_type: DataType::Int32 },
        KvColumn { aliases: vec!["carrierId".into()],                       output: "carrier_id".into(),                          target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["fromCarrierId".into()],                   output: "from_carrier_id_ho_event".into(),            target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["toCarrierId".into()],                     output: "to_carrier_id_ho_event".into(),              target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["reportSeqNumber".into()],                 output: "report_seq_number".into(),                   target_type: DataType::Int32 },
        KvColumn { aliases: vec!["beamHoOutcome".into()],                   output: "beam_ho_outcome".into(),                     target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["beamHoOutcomeCode".into()],               output: "beam_ho_outcome_code".into(),                target_type: DataType::Int32 },
        KvColumn { aliases: vec!["beamHoEventSequenceNumber".into()],       output: "beam_ho_event_sequence_number".into(),       target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["beamHoIterationNumber".into()],           output: "beam_ho_iteration_number".into(),            target_type: DataType::Int32 },
        KvColumn { aliases: vec!["lastBeamHoEventSequenceNumber".into()],   output: "last_beam_ho_event_sequence_number".into(),  target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["countryCode".into()],                     output: "country_code".into(),                        target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["beamHoTimestamp".into()],                 output: "beam_ho_ts".into(),                          target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["mmForwardTimestamp".into()],              output: "mm_fwd_ts".into(),                           target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["eventTimestamp".into()],                  output: "event_timestamp".into(),                     target_type: DataType::Utf8 },
        KvColumn { aliases: vec!["remainingTime".into()],                   output: "remaining_time".into(),                      target_type: DataType::Utf8 },
    ];
    let mut alias_index = HashMap::new();
    for (i, col) in columns.iter().enumerate() {
        for alias in &col.aliases {
            alias_index.insert(alias.clone(), i);
        }
    }
    KvArrayExtractStage {
        source_field: "fields".into(),
        name_key: "field_name".into(),
        value_key: "field_value".into(),
        encrypted_value_key: Some("encrypted_field_value".into()),
        emit_encrypted_columns: true,
        drop_source: true,
        columns,
        alias_index,
        target_table: None,
    }
}

fn make_input_batch(rows: Vec<&str>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("fields", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(rows)) as Arc<dyn arrow::array::Array>],
    )
    .unwrap()
}

#[tokio::test]
#[ignore] // run with: cargo test --release --test kv_array_extract_perf -- --ignored --nocapture
async fn perf_10k_rows_30_fields_under_50ms() {
    // Calibration ceiling. Bump if a slower CI host is the perf target.
    // Bumping this without investigating WHY it regressed defeats the purpose.
    const BUDGET_MS: u128 = 50;
    const NUM_ROWS: usize = 10_000;

    let template = build_30_field_array_json();
    let strings: Vec<&str> = (0..NUM_ROWS).map(|_| template.as_str()).collect();
    let batch = make_input_batch(strings);
    let stage = build_production_stage();
    let ctx = test_ctx();

    // Warm up — first call may pay JIT/branch-predictor / page-fault costs.
    let warmup_input = StageBatch::new(batch.clone(), 1000);
    let _ = stage.process(warmup_input, &ctx).await.unwrap();

    // Timed run.
    let input = StageBatch::new(batch, 1000);
    let start = std::time::Instant::now();
    let outputs = stage.process(input, &ctx).await
        .expect("kv_array_extract perf run must succeed");
    let elapsed = start.elapsed();

    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].batch.num_rows(), NUM_ROWS,
        "row count must be preserved");
    eprintln!(
        "kv_array_extract perf: {} rows × 30 fields → {} ms (budget {} ms)",
        NUM_ROWS, elapsed.as_millis(), BUDGET_MS,
    );
    assert!(
        elapsed.as_millis() < BUDGET_MS,
        "kv_array_extract regression: {} rows × 30 fields took {} ms (budget {} ms). \
         Investigate before raising the budget — silent perf regressions defeat \
         the purpose of this guard test.",
        NUM_ROWS, elapsed.as_millis(), BUDGET_MS,
    );
}
