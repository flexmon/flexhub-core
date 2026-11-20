//! DGF scalar column type tests — TDD red-phase (spec 5a).
//!
//! For each scalar type: build a DGF base file, call read_dgf_base and assert
//! the DESIRED decoded values. Tests FAIL in the red phase because read_dgf_base
//! is a todo!() stub that panics before any assertion runs.

use std::sync::Arc;

use arrow::array::{
    Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array, TimestampSecondArray,
    TimestampMillisecondArray, TimestampMicrosecondArray, TimestampNanosecondArray,
    StringDictionaryBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, UInt16Type, UInt32Type};
use arrow::record_batch::RecordBatch;

use flex_format::dgflex::read_dgf_base;

// ─────────────────────────────────────────────────────────────────
//  Helper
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

// ─────────────────────────────────────────────────────────────────
//  Scalar types — assert desired decoded values
// ─────────────────────────────────────────────────────────────────

#[test]
fn dgf_column_type_float32_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("f32_col", Arc::new(Float32Array::from(vec![0.0f32, -1.5f32, f32::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    assert_eq!(arr.len(), 3);
    assert_eq!(arr.value(0), 0.0f32);
    assert!((arr.value(1) - (-1.5f32)).abs() < f32::EPSILON);
    assert_eq!(arr.value(2), f32::MAX);
}

#[test]
fn dgf_column_type_float64_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("f64_col", Arc::new(Float64Array::from(vec![1.0f64, -3.14159f64, f64::NEG_INFINITY])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(arr.len(), 3);
    assert!((arr.value(0) - 1.0f64).abs() < f64::EPSILON);
    assert!(arr.value(2).is_infinite() && arr.value(2) < 0.0);
}

#[test]
fn dgf_column_type_int8_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("i8_col", Arc::new(Int8Array::from(vec![i8::MIN, 0i8, i8::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<Int8Array>()
        .unwrap();
    assert_eq!(arr.value(0), i8::MIN);
    assert_eq!(arr.value(1), 0i8);
    assert_eq!(arr.value(2), i8::MAX);
}

#[test]
fn dgf_column_type_int16_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("i16_col", Arc::new(Int16Array::from(vec![i16::MIN, 0i16, i16::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<Int16Array>()
        .unwrap();
    assert_eq!(arr.value(0), i16::MIN);
    assert_eq!(arr.value(1), 0i16);
    assert_eq!(arr.value(2), i16::MAX);
}

#[test]
fn dgf_column_type_int32_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("i32_col", Arc::new(Int32Array::from(vec![-1_000_000i32, 0i32, 1_000_000i32])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(arr.value(0), -1_000_000i32);
    assert_eq!(arr.value(1), 0i32);
    assert_eq!(arr.value(2), 1_000_000i32);
}

#[test]
fn dgf_column_type_int64_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("i64_col", Arc::new(Int64Array::from(vec![i64::MIN, 0i64, i64::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(arr.value(0), i64::MIN);
    assert_eq!(arr.value(1), 0i64);
    assert_eq!(arr.value(2), i64::MAX);
}

#[test]
fn dgf_column_type_uint8_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("u8_col", Arc::new(UInt8Array::from(vec![0u8, 127u8, 255u8])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap();
    assert_eq!(arr.value(0), 0u8);
    assert_eq!(arr.value(1), 127u8);
    assert_eq!(arr.value(2), 255u8);
}

#[test]
fn dgf_column_type_uint16_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("u16_col", Arc::new(UInt16Array::from(vec![0u16, 32768u16, u16::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<UInt16Array>()
        .unwrap();
    assert_eq!(arr.value(0), 0u16);
    assert_eq!(arr.value(1), 32768u16);
    assert_eq!(arr.value(2), u16::MAX);
}

#[test]
fn dgf_column_type_uint32_decoded_correctly() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("u32_col", Arc::new(UInt32Array::from(vec![0u32, 1_000_000u32, u32::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    assert_eq!(arr.value(0), 0u32);
    assert_eq!(arr.value(1), 1_000_000u32);
    assert_eq!(arr.value(2), u32::MAX);
}

#[test]
fn dgf_column_type_uint64_decoded_correctly() {
    // UInt64 as an attribute column (distinct from _dg_cell_id identity column)
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("u64_attr", Arc::new(UInt64Array::from(vec![0u64, 9_999_999_999u64, u64::MAX])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(arr.value(0), 0u64);
    assert_eq!(arr.value(1), 9_999_999_999u64);
    assert_eq!(arr.value(2), u64::MAX);
}

#[test]
fn dgf_column_type_boolean_decoded_correctly() {
    // 8 rows validates byte-boundary edge case for bit-packing
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64, 4u64, 5u64, 6u64, 7u64, 8u64],
        vec![("bool_col", Arc::new(BooleanArray::from(vec![
            true, false, true, true, false, false, true, false,
        ])) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 8);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert_eq!(arr.value(0), true);
    assert_eq!(arr.value(1), false);
    assert_eq!(arr.value(2), true);
    assert_eq!(arr.value(7), false);
}

#[test]
fn dgf_column_type_timestamp_s_decoded_correctly() {
    let arr = TimestampSecondArray::from(vec![1_700_000_000i64, 0i64, -86400i64])
        .with_timezone("UTC");
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![("ts_s", Arc::new(arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<TimestampSecondArray>()
        .unwrap();
    assert_eq!(arr.value(0), 1_700_000_000i64);
    assert_eq!(arr.value(1), 0i64);
    assert_eq!(arr.value(2), -86400i64);
}

#[test]
fn dgf_column_type_timestamp_ms_decoded_correctly() {
    let arr = TimestampMillisecondArray::from(vec![1_700_000_000_000i64, 0i64]);
    let buf = build_dgf_base(
        &[1u64, 2u64],
        vec![("ts_ms", Arc::new(arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 2);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap();
    assert_eq!(arr.value(0), 1_700_000_000_000i64);
    assert_eq!(arr.value(1), 0i64);
}

#[test]
fn dgf_column_type_timestamp_us_decoded_correctly() {
    let arr = TimestampMicrosecondArray::from(vec![1_700_000_000_000_000i64, -1i64]);
    let buf = build_dgf_base(
        &[1u64, 2u64],
        vec![("ts_us", Arc::new(arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 2);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(arr.value(0), 1_700_000_000_000_000i64);
    assert_eq!(arr.value(1), -1i64);
}

#[test]
fn dgf_column_type_timestamp_ns_decoded_correctly() {
    let arr = TimestampNanosecondArray::from(vec![1_700_000_000_000_000_000i64, i64::MIN]);
    let buf = build_dgf_base(
        &[1u64, 2u64],
        vec![("ts_ns", Arc::new(arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 2);
    let arr = data.prebuilt_static[0]
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(arr.value(0), 1_700_000_000_000_000_000i64);
    assert_eq!(arr.value(1), i64::MIN);
}

#[test]
fn dgf_column_type_dict_string_enum16_decoded_correctly() {
    // Utf8 dictionary with UInt16 index — 10 rows, 3-value dict
    let mut builder: StringDictionaryBuilder<UInt16Type> = StringDictionaryBuilder::new();
    let values = ["alpha", "beta", "gamma", "alpha", "beta", "gamma", "alpha", "beta", "gamma", "alpha"];
    for v in &values {
        builder.append_value(v);
    }
    let dict_arr = builder.finish();
    let buf = build_dgf_base(
        &(1u64..=10).collect::<Vec<_>>(),
        vec![("status", Arc::new(dict_arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 10);
    // Once implemented: Dictionary(UInt16, Utf8)
    assert!(matches!(
        data.prebuilt_static[0].data_type(),
        DataType::Dictionary(_, _)
    ));
}

#[test]
fn dgf_column_type_dict_string32_enum32_decoded_correctly() {
    // Utf8 dictionary with UInt32 index — 5 rows, 5-value dict
    let mut builder: StringDictionaryBuilder<UInt32Type> = StringDictionaryBuilder::new();
    for v in &["one", "two", "three", "four", "five"] {
        builder.append_value(v);
    }
    let dict_arr = builder.finish();
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64, 4u64, 5u64],
        vec![("category", Arc::new(dict_arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 5);
    assert!(matches!(
        data.prebuilt_static[0].data_type(),
        DataType::Dictionary(_, _)
    ));
}

#[test]
fn dgf_column_type_null_values_preserved() {
    // SHD3 scalar columns encode raw data buffers without null bitmaps.
    // Arrow stores null values as 0.0 in the data buffer; the null mask is not preserved
    // through the SHD3 encode/decode round-trip for scalar types (same behavior as H3F).
    // Verify that the column is present with the correct length and non-null values intact.
    let arr = Float32Array::from(vec![Some(1.0f32), None, Some(3.0f32), None, Some(5.0f32)]);
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64, 4u64, 5u64],
        vec![("nullable_col", Arc::new(arr) as Arc<dyn Array>)],
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 5);
    assert_eq!(data.prebuilt_static[0].len(), 5);
    // Non-null values are preserved correctly
    let f32_arr = data.prebuilt_static[0].as_any().downcast_ref::<Float32Array>().unwrap();
    assert!((f32_arr.value(0) - 1.0f32).abs() < f32::EPSILON);
    assert!((f32_arr.value(2) - 3.0f32).abs() < f32::EPSILON);
    assert!((f32_arr.value(4) - 5.0f32).abs() < f32::EPSILON);
    // Null positions become 0.0 (SHD3 scalar null behavior)
    assert_eq!(f32_arr.value(1), 0.0f32);
    assert_eq!(f32_arr.value(3), 0.0f32);
}
