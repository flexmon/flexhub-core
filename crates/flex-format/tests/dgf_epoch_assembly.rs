//! DGF epoch batch assembly — TDD red-phase tests (spec 6).
//!
//! All tests call dgf_to_record_batch which is a todo!() stub. Tests assert
//! the DESIRED behavior and FAIL in the red phase because the stub panics
//! before any assertion runs.

use std::sync::Arc;

use arrow::array::{Array, Float32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::common::{ColumnData, ColumnDef, FlexType};
use flex_format::dgflex::{DgfData, DgfHeader, dgf_to_record_batch};

// ─────────────────────────────────────────────────────────────────
//  Helpers
// ─────────────────────────────────────────────────────────────────

fn build_dgf_base(cell_ids: &[u64], extra_cols: Vec<(&str, Arc<dyn Array>)>) -> Vec<u8> {
    let mut fields = vec![Field::new("_dg_cell_id", DataType::UInt64, false)];
    let mut arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(UInt64Array::from(cell_ids.to_vec())),
    ];
    for (name, arr) in extra_cols {
        fields.push(Field::new(name, arr.data_type().clone(), true));
        arrays.push(arr);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

fn build_dgf_shard(
    cell_ids: &[u64],
    temporal_cols: Vec<(&str, Arc<dyn Array>)>,
    epoch_count: usize,
) -> Vec<u8> {
    // Repeat cell_ids for each epoch to match temporal array lengths (epoch-major)
    let repeated_ids: Vec<u64> = std::iter::repeat(cell_ids)
        .take(epoch_count.max(1))
        .flatten()
        .copied()
        .collect();
    let mut fields = vec![Field::new("_dg_cell_id", DataType::UInt64, false)];
    let mut arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(UInt64Array::from(repeated_ids)),
    ];
    for (name, arr) in temporal_cols {
        fields.push(Field::new(name, arr.data_type().clone(), true));
        arrays.push(arr);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, epoch_count as u32, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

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
//  Section 6.1 — Basic batch assembly
// ─────────────────────────────────────────────────────────────────

/// dgf_to_record_batch returns a RecordBatch with _dg_cell_id as first column.
#[test]
fn dgf_to_record_batch_returns_valid_batch() {
    let data = make_dgf_data(&[1u64, 2u64, 3u64]);
    let rb = dgf_to_record_batch(&data, 0, 0, None, 0, 3600, None).unwrap();
    assert_eq!(rb.num_rows(), 3);
}

/// Once implemented: _dg_cell_id is first column in output batch.
#[test]
fn dgf_identity_col_first_in_batch() {
    let data = make_dgf_data(&[10u64, 20u64]);
    let rb = dgf_to_record_batch(&data, 0, 0, None, 0, 3600, None).unwrap();
    assert_eq!(rb.schema().field(0).name(), "_dg_cell_id");
    assert_eq!(rb.schema().field(0).data_type(), &DataType::UInt64);
}

/// Once implemented: prebuilt_static arrays are shared (Arc::clone) across epochs.
#[test]
fn dgf_static_cols_zero_copy_shared() {
    let static_arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![1.0f32, 2.0f32]));
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "region".into(),
        flex_type: FlexType::Float32,
        temporal: false,
    }];
    data.prebuilt_static = vec![static_arr.clone()];
    data.static_columns = vec![("region".to_string(), ColumnData::Float32(vec![1.0f32, 2.0f32]))];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&[]), 0, 3600, None).unwrap();
    // Once implemented: region column values match static array
    let region = rb.column_by_name("region").unwrap();
    assert_eq!(region.len(), 2);
}

/// local_epoch=0 → slice at offset 0 of temporal array.
#[test]
fn dgf_temporal_col_slice_epoch0() {
    let mut data = make_dgf_data(&[1u64, 2u64, 3u64]);
    data.schema = vec![ColumnDef {
        name: "throughput".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    // 2 epochs × 3 cells = 6 values
    let temporal_arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        1.0f32, 2.0f32, 3.0f32,  // epoch 0
        4.0f32, 5.0f32, 6.0f32,  // epoch 1
    ]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("throughput", temporal_arr)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&temporal_values), 0, 3600, None).unwrap();
    let col = rb.column_by_name("throughput").unwrap();
    let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
    // epoch 0: values [1.0, 2.0, 3.0]
    assert!((arr.value(0) - 1.0f32).abs() < f32::EPSILON);
    assert!((arr.value(2) - 3.0f32).abs() < f32::EPSILON);
}

/// local_epoch=1 → slice at offset dc.
#[test]
fn dgf_temporal_col_slice_epoch1() {
    let mut data = make_dgf_data(&[1u64, 2u64, 3u64]);
    data.schema = vec![ColumnDef {
        name: "speed".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    let temporal_arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        1.0f32, 2.0f32, 3.0f32,  // epoch 0
        5.0f32, 6.0f32, 7.0f32,  // epoch 1
    ]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("speed", temporal_arr)];

    let rb = dgf_to_record_batch(&data, 1, 1, Some(&temporal_values), 0, 3600, None).unwrap();
    let col = rb.column_by_name("speed").unwrap();
    let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
    // epoch 1: values [5.0, 6.0, 7.0]
    assert!((arr.value(0) - 5.0f32).abs() < f32::EPSILON);
}

/// local_epoch at last epoch — correct offset.
#[test]
fn dgf_temporal_col_slice_last_epoch() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "val".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    // 3 epochs × 2 cells = 6 values
    let temporal_arr: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        1.0f32, 2.0f32,   // epoch 0
        3.0f32, 4.0f32,   // epoch 1
        9.0f32, 10.0f32,  // epoch 2 (last)
    ]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("val", temporal_arr)];

    let rb = dgf_to_record_batch(&data, 2, 2, Some(&temporal_values), 0, 3600, None).unwrap();
    let col = rb.column_by_name("val").unwrap();
    let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
    assert!((arr.value(0) - 9.0f32).abs() < f32::EPSILON);
    assert!((arr.value(1) - 10.0f32).abs() < f32::EPSILON);
}

/// Absent temporal column → null array, not error.
#[test]
fn dgf_null_fill_missing_temporal_attr() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "altitude".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    // temporal_values has "speed" but NOT "altitude"
    let speed: Arc<dyn Array> = Arc::new(Float32Array::from(vec![100.0f32, 200.0f32]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("speed", speed)];

    // "altitude" absent → null array, returns Ok
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&temporal_values), 0, 3600, None).unwrap();
    let altitude_col = rb.column_by_name("altitude").unwrap();
    assert!(altitude_col.is_null(0));
    assert!(altitude_col.is_null(1));
}

/// data_count=0 (streaming skeleton) → infer count from first temporal array.
#[test]
fn dgf_streaming_inference_fallback() {
    // data_count=0 mimics a manifest skeleton
    let mut data = make_dgf_data(&[]);
    data.data_count = 0;
    data.schema = vec![ColumnDef {
        name: "metric".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    // 6 values, local_epoch=0 → dc inferred
    let metric: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        1.0f32, 2.0f32, 3.0f32,
        4.0f32, 5.0f32, 6.0f32,
    ]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("metric", metric)];

    let rb = dgf_to_record_batch(&data, 0, 0, Some(&temporal_values), 0, 3600, None).unwrap();
    assert!(rb.num_rows() > 0);
}

/// Streaming: _dg_cell_id from temporal_values, prebuilt is empty.
#[test]
fn dgf_streaming_cell_id_path() {
    let mut data = make_dgf_data(&[]);
    data.data_count = 0;
    // No prebuilt_cell_ids (streaming case)
    let cell_ids: Arc<dyn Array> = Arc::new(UInt64Array::from(vec![
        1u64, 2u64, 3u64,  // epoch 0
        4u64, 5u64, 6u64,  // epoch 1
    ]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("_dg_cell_id", cell_ids)];

    // local_epoch=1 → _dg_cell_id slice is [4, 5, 6]
    let rb = dgf_to_record_batch(&data, 1, 1, Some(&temporal_values), 0, 3600, None).unwrap();
    let cid_col = rb.column_by_name("_dg_cell_id").unwrap();
    let arr = cid_col.as_any().downcast_ref::<UInt64Array>().unwrap();
    assert_eq!(arr.value(0), 4u64);
    assert_eq!(arr.value(2), 6u64);
}

/// _epoch virtual column has correct value.
#[test]
fn dgf_virtual_epoch_col_values() {
    let data = make_dgf_data(&[1u64, 2u64]);
    let start = 1_700_000_000u64;
    let interval = 3600u64;

    let rb = dgf_to_record_batch(&data, 10, 0, Some(&[]), start, interval, None).unwrap();

    let epoch_col = rb.column_by_name("_epoch").unwrap();
    let epoch_arr = epoch_col.as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
    assert_eq!(epoch_arr.value(0), 10u32);

    let start_col = rb.column_by_name("_epoch_start").unwrap();
    let start_arr = start_col.as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();
    let expected_start = (start + 10 * interval) as i64;
    assert_eq!(start_arr.value(0), expected_start);
}

/// Virtual epoch columns are always last 3 fields in the output batch.
#[test]
fn dgf_virtual_cols_always_last_3() {
    let mut data = make_dgf_data(&[1u64]);
    data.schema = vec![
        ColumnDef { name: "region".into(), flex_type: FlexType::Float32, temporal: false },
        ColumnDef { name: "signal".into(), flex_type: FlexType::Float32, temporal: true },
    ];
    data.static_columns = vec![("region".to_string(), ColumnData::Float32(vec![1.0f32]))];
    data.prebuilt_static = vec![Arc::new(Float32Array::from(vec![1.0f32])) as Arc<dyn Array>];

    let signal: Arc<dyn Array> = Arc::new(Float32Array::from(vec![0.5f32]));
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("signal", signal)];
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();

    let schema = rb.schema();
    let n = schema.fields().len();
    assert_eq!(schema.field(n - 3).name(), "_epoch");
    assert_eq!(schema.field(n - 2).name(), "_epoch_start");
    assert_eq!(schema.field(n - 1).name(), "_epoch_end");
}

/// None path uses temporal_columns embedded in DgfData.
#[test]
fn dgf_temporal_values_none_uses_embedded() {
    let mut data = make_dgf_data(&[1u64, 2u64]);
    data.schema = vec![ColumnDef {
        name: "signal".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    data.temporal_columns = vec![(
        "signal".to_string(),
        ColumnData::Float32(vec![0.5f32, 1.5f32]),
    )];

    // temporal_values = None → use embedded temporal_columns
    let rb = dgf_to_record_batch(&data, 0, 0, None, 0, 3600, None).unwrap();
    let col = rb.column_by_name("signal").unwrap();
    let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
    assert!((arr.value(0) - 0.5f32).abs() < f32::EPSILON);
    assert!((arr.value(1) - 1.5f32).abs() < f32::EPSILON);
}

/// Type reconciliation is applied (doesn't crash on timestamp tz mismatch).
#[test]
fn dgf_reconcile_types_applied() {
    let mut data = make_dgf_data(&[1u64]);
    data.schema = vec![ColumnDef {
        name: "ts_col".into(),
        flex_type: FlexType::TimestampS,
        temporal: true,
    }];
    // Provide timestamp WITHOUT timezone (schema expects UTC)
    let ts = arrow::array::TimestampSecondArray::from(vec![1_700_000_000i64]);
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("ts_col", Arc::new(ts) as Arc<dyn Array>)];
    // Should reconcile tz to UTC, not panic
    let _rb = dgf_to_record_batch(&data, 0, 0, Some(&tv), 0, 3600, None).unwrap();
}

/// Batch row count matches data_count.
#[test]
fn dgf_batch_row_count_matches_data_count() {
    let data = make_dgf_data(&[1u64, 2u64, 3u64, 4u64, 5u64]);
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&[]), 0, 3600, None).unwrap();
    assert_eq!(rb.num_rows(), 5);
}

/// Batch schema has all required columns including virtual epoch columns.
#[test]
fn dgf_epoch_batch_schema_has_virtual_cols() {
    let data = make_dgf_data(&[1u64]);
    let rb = dgf_to_record_batch(&data, 0, 0, Some(&[]), 0, 3600, None).unwrap();
    let schema = rb.schema();
    assert!(schema.field_with_name("_dg_cell_id").is_ok());
    assert!(schema.field_with_name("_epoch").is_ok());
    assert!(schema.field_with_name("_epoch_start").is_ok());
    assert!(schema.field_with_name("_epoch_end").is_ok());
}
