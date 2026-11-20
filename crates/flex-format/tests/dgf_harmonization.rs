//! DGF type harmonization tests — TDD red-phase (spec 12).
//!
//! All tests call dgf_to_record_batch which is a todo!() stub. Tests assert
//! the DESIRED behavior and FAIL in the red phase because the stub panics
//! before any assertion runs.

use std::sync::Arc;

use arrow::array::{Array, Float32Array, Float64Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

use flex_format::common::{ColumnData, ColumnDef, FlexType};
use flex_format::dgflex::{DgfData, DgfHeader, dgf_to_record_batch};

// ─────────────────────────────────────────────────────────────────
//  Helper
// ─────────────────────────────────────────────────────────────────

fn make_dgf_data(cell_ids: &[u64]) -> DgfData {
    DgfData {
        header: DgfHeader {
            version: 3,
            cell_count: cell_ids.len() as u32,
            col_count: 0,
            flags: 0,
            epoch_count: 0,
            epoch_interval: 3600,
            row_count: cell_ids.len() as u32,
        },
        schema: vec![],
        dictionary: vec![],
        cell_ids_raw: cell_ids.to_vec(),
        cell_index: None,
        is_row_level: false,
        data_count: cell_ids.len(),
        static_columns: vec![],
        temporal_columns: vec![],
        prebuilt_cell_ids: Arc::new(UInt64Array::from(cell_ids.to_vec())),
        prebuilt_static: vec![],
    }
}

// ─────────────────────────────────────────────────────────────────
//  Section 12 — Type Harmonization
// ─────────────────────────────────────────────────────────────────

/// Timestamp WITHOUT timezone → UTC relabeling, column has UTC timezone.
#[test]
fn dgf_harmonization_timestamp_tz_relabeling() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "record_ts".into(),
        flex_type: FlexType::TimestampS,
        temporal: true,
    }];
    // Provide timestamp WITHOUT timezone (schema expects UTC)
    let ts = arrow::array::TimestampSecondArray::from(vec![1_700_000_000i64, 1_700_003_600i64]);
    // No .with_timezone("UTC") call — intentionally bare
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("record_ts", Arc::new(ts) as Arc<dyn Array>)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    // Once implemented: column has UTC timezone
    let ts_col = rb.column_by_name("record_ts").unwrap();
    assert!(matches!(
        ts_col.data_type(),
        DataType::Timestamp(TimeUnit::Second, Some(_))
    ));
}

/// Numeric widening: Int32 provided where Int64 expected → column cast to Int64.
#[test]
fn dgf_harmonization_numeric_widening() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "count".into(),
        flex_type: FlexType::Int64,
        temporal: true,
    }];
    // Provide Int32 where Int64 is expected
    let int32_arr = Arc::new(arrow::array::Int32Array::from(vec![10i32, 20i32])) as Arc<dyn Array>;
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("count", int32_arr)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    // Once implemented: column cast to Int64
    let col = rb.column_by_name("count").unwrap();
    assert_eq!(col.data_type(), &DataType::Int64);
}

/// Dict index width mismatch: UInt16 provided where UInt32 expected → re-encoded.
#[test]
fn dgf_harmonization_dict_reencoding() {
    use arrow::array::StringDictionaryBuilder;
    use arrow::datatypes::{UInt16Type, UInt32Type};

    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "status".into(),
        flex_type: FlexType::Enum32,
        temporal: true,
    }];

    // Provide Dictionary(UInt16, Utf8) where Dictionary(UInt32, Utf8) expected
    let mut builder: StringDictionaryBuilder<UInt16Type> = StringDictionaryBuilder::new();
    builder.append_value("active");
    builder.append_value("idle");
    let dict_arr = builder.finish();
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("status", Arc::new(dict_arr) as Arc<dyn Array>)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    // Once implemented: column re-encoded to Dictionary(UInt32, Utf8)
    let col = rb.column_by_name("status").unwrap();
    assert!(matches!(
        col.data_type(),
        DataType::Dictionary(k, _) if k.as_ref() == &DataType::UInt32
    ));
}

/// Irreconcilable mismatch (LargeUtf8 for Float32) → null array, NOT panic.
#[test]
fn dgf_harmonization_failure_produces_null_not_panic() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "speed".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    // Provide LargeUtf8 where Float32 expected — incompatible types
    let large_utf8 = Arc::new(arrow::array::LargeStringArray::from(vec!["hello", "world"])) as Arc<dyn Array>;
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("speed", large_utf8)];

    // Returns Ok with null array for "speed", NOT panic or Err
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    let speed_col = rb.column_by_name("speed").unwrap();
    // All-null Float32Array
    assert_eq!(speed_col.data_type(), &DataType::Float32);
    assert!(speed_col.is_null(0));
    assert!(speed_col.is_null(1));
}

/// Exact type match → values pass through unchanged.
#[test]
fn dgf_harmonization_exact_match_noop() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "temp".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    let f32_arr = Arc::new(Float32Array::from(vec![22.5f32, 23.0f32])) as Arc<dyn Array>;
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("temp", f32_arr)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    let col = rb.column_by_name("temp").unwrap();
    let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
    // Values must be preserved exactly
    assert!((arr.value(0) - 22.5f32).abs() < f32::EPSILON);
    assert!((arr.value(1) - 23.0f32).abs() < f32::EPSILON);
}

/// Type reconciliation is called inside dgf_to_record_batch (doesn't crash).
#[test]
fn dgf_type_reconcile_applied_in_to_record_batch() {
    let data = make_dgf_data(&[1u64]);
    // Even with no temporal values, the function must not crash due to reconcile
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&[]), 0, 3600, None).unwrap();
    assert_eq!(rb.num_rows(), 1);
}

/// Missing temporal attr → null array, no error propagation.
#[test]
fn dgf_missing_temporal_attr_null_not_error() {
    let mut data = make_dgf_data(&[1u64, 2u64, 3u64]);
    data.schema = vec![
        ColumnDef { name: "alpha".into(), flex_type: FlexType::Float32, temporal: true },
        ColumnDef { name: "beta".into(), flex_type: FlexType::Float32, temporal: true },
    ];
    // Only "alpha" provided; "beta" is absent
    let alpha = Arc::new(Float32Array::from(vec![1.0f32, 2.0f32, 3.0f32])) as Arc<dyn Array>;
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("alpha", alpha)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    // "beta" is null-filled, "alpha" is correct
    let alpha_col = rb.column_by_name("alpha").unwrap();
    assert_eq!(alpha_col.len(), 3);
    let beta_col = rb.column_by_name("beta").unwrap();
    assert!(beta_col.is_null(0));
}

/// One bad column does not abort the other columns.
#[test]
fn dgf_harmonization_failure_does_not_abort_other_columns() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![
        ColumnDef { name: "good_a".into(), flex_type: FlexType::Float32, temporal: true },
        ColumnDef { name: "bad_col".into(), flex_type: FlexType::Float32, temporal: true },
        ColumnDef { name: "good_b".into(), flex_type: FlexType::Float64, temporal: true },
    ];
    let good_a = Arc::new(Float32Array::from(vec![1.0f32, 2.0f32])) as Arc<dyn Array>;
    // bad_col: LargeUtf8 where Float32 expected
    let bad = Arc::new(arrow::array::LargeStringArray::from(vec!["x", "y"])) as Arc<dyn Array>;
    let good_b = Arc::new(Float64Array::from(vec![100.0f64, 200.0f64])) as Arc<dyn Array>;

    let tv: Vec<(&str, Arc<dyn Array>)> = vec![
        ("good_a", good_a),
        ("bad_col", bad),
        ("good_b", good_b),
    ];

    // good_a and good_b are correct; bad_col is null-filled
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
    assert_eq!(rb.num_rows(), 2);
    let a_col = rb.column_by_name("good_a").unwrap();
    let a_arr = a_col.as_any().downcast_ref::<Float32Array>().unwrap();
    assert!((a_arr.value(0) - 1.0f32).abs() < f32::EPSILON);
}
