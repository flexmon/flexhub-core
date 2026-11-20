//! SHD3 repeated-type (list/array) roundtrip tests.
//!
//! Each test builds an Arrow RecordBatch with one or more list columns,
//! encodes it to SHD3, decodes it back through the synchronous base reader,
//! and asserts the values survive the roundtrip.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use flex_format::base_reader::read_flex_base_shd3;
use flex_format::encode_shard_v3::encode_shard_v3;

fn encode_decode(batch: &RecordBatch) -> flex_format::base_reader::FlexBaseData {
    let bytes = encode_shard_v3(batch, 1, batch.num_rows() as u32).unwrap();
    read_flex_base_shd3(&bytes, None).unwrap()
}

fn list_field(name: &str, elem: DataType) -> Field {
    Field::new(name, DataType::List(Arc::new(Field::new("item", elem, true))), true)
}

#[test]
fn roundtrip_list_int32() {
    let mut b = ListBuilder::new(Int32Builder::new());
    b.values().append_slice(&[1, 2, 3]);
    b.append(true); // row 0: [1,2,3]
    b.append(true); // row 1: [] (empty, non-null)
    b.values().append_slice(&[7]);
    b.append(true); // row 2: [7]
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("vals", DataType::Int32)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("vals").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.len(), 3);
    assert_eq!(list.value(0).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[1, 2, 3]);
    assert_eq!(list.value(1).len(), 0);
    assert_eq!(list.value(2).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[7]);
}

#[test]
fn roundtrip_list_int64() {
    let mut b = ListBuilder::new(Int64Builder::new());
    b.values().append_slice(&[10, 20]);
    b.append(true);
    b.values().append_slice(&[-5, 0, 9999999999]);
    b.append(true);
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("vals", DataType::Int64)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("vals").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[10, 20]);
    assert_eq!(list.value(1).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[-5, 0, 9999999999]);
}

#[test]
fn roundtrip_list_float64() {
    let mut b = ListBuilder::new(Float64Builder::new());
    b.values().append_slice(&[1.5, 2.25]);
    b.append(true);
    b.values().append_slice(&[3.125]);
    b.append(true);
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("vals", DataType::Float64)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("vals").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).as_any().downcast_ref::<Float64Array>().unwrap().values(), &[1.5, 2.25]);
    assert_eq!(list.value(1).as_any().downcast_ref::<Float64Array>().unwrap().values(), &[3.125]);
}

#[test]
fn roundtrip_list_int8_and_uint16() {
    // int8 list
    let mut b8 = ListBuilder::new(Int8Builder::new());
    b8.values().append_slice(&[-1, 2, 127]);
    b8.append(true);
    let a8 = b8.finish();
    // uint16 list
    let mut b16 = ListBuilder::new(UInt16Builder::new());
    b16.values().append_slice(&[0, 65535, 300]);
    b16.append(true);
    let a16 = b16.finish();

    let schema = Arc::new(Schema::new(vec![
        list_field("i8", DataType::Int8),
        list_field("u16", DataType::UInt16),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(a8), Arc::new(a16)]).unwrap();

    let decoded = encode_decode(&batch);
    let l8 = decoded.arrays.get("i8").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(l8.value(0).as_any().downcast_ref::<Int8Array>().unwrap().values(), &[-1, 2, 127]);
    let l16 = decoded.arrays.get("u16").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(l16.value(0).as_any().downcast_ref::<UInt16Array>().unwrap().values(), &[0, 65535, 300]);
}

#[test]
fn roundtrip_list_timestamp_ms() {
    let item = TimestampMillisecondBuilder::new().with_timezone("UTC");
    let mut b = ListBuilder::new(item);
    b.values().append_value(1_700_000_000_000);
    b.values().append_value(1_700_000_001_000);
    b.append(true);
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field(
        "ts",
        DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("ts").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    let row = list.value(0);
    let ts = row.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
    assert_eq!(ts.value(0), 1_700_000_000_000);
    assert_eq!(ts.value(1), 1_700_000_001_000);
}

#[test]
fn roundtrip_list_boolean_with_nulls() {
    let mut b = ListBuilder::new(BooleanBuilder::new());
    b.values().append_value(true);
    b.values().append_value(false);
    b.values().append_value(true);
    b.append(true); // row 0: [t,f,t]
    b.values().append_value(true);
    b.values().append_null();
    b.append(true); // row 1: [t, null]
    b.append(false); // row 2: null list
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("flags", DataType::Boolean)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("flags").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert!(list.is_null(2));
    let r0 = list.value(0);
    let r0 = r0.as_any().downcast_ref::<BooleanArray>().unwrap();
    assert!(r0.value(0) && !r0.value(1) && r0.value(2));
    let r1 = list.value(1);
    let r1 = r1.as_any().downcast_ref::<BooleanArray>().unwrap();
    assert!(r1.value(0));
    assert!(r1.is_null(1));
}

#[test]
fn roundtrip_list_string_with_nulls() {
    let mut b = ListBuilder::new(StringBuilder::new());
    b.values().append_value("a");
    b.values().append_value("bb");
    b.values().append_value("a"); // repeat — exercises dict dedup
    b.append(true); // row 0: ["a","bb","a"]
    b.values().append_value("c");
    b.values().append_null();
    b.append(true); // row 1: ["c", null]
    b.append(false); // row 2: null list
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("tags", DataType::Utf8)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("tags").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert!(list.is_null(2));
    let r0 = list.value(0);
    let r0 = r0.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(r0.value(0), "a");
    assert_eq!(r0.value(1), "bb");
    assert_eq!(r0.value(2), "a");
    let r1 = list.value(1);
    let r1 = r1.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(r1.value(0), "c");
    assert!(r1.is_null(1));
}

#[test]
fn roundtrip_list_compact_no_nulls() {
    // No list-level or element-level nulls anywhere — exercises the compact
    // (len == 0) validity-bitmap path on both bitmaps.
    let mut b = ListBuilder::new(Float32Builder::new());
    b.values().append_slice(&[1.0, 2.0]);
    b.append(true);
    b.values().append_slice(&[3.0]);
    b.append(true);
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("xs", DataType::Float32)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("xs").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.null_count(), 0);
    assert_eq!(list.value(0).as_any().downcast_ref::<Float32Array>().unwrap().values(), &[1.0, 2.0]);
    assert_eq!(list.value(1).as_any().downcast_ref::<Float32Array>().unwrap().values(), &[3.0]);
}

#[test]
fn roundtrip_list_with_null_list_rows() {
    let mut b = ListBuilder::new(Int32Builder::new());
    b.values().append_slice(&[1, 2]);
    b.append(true); // row 0
    b.append(false); // row 1: null list
    b.values().append_slice(&[9]);
    b.append(true); // row 2
    let arr = b.finish();
    let schema = Arc::new(Schema::new(vec![list_field("vals", DataType::Int32)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

    let decoded = encode_decode(&batch);
    let list = decoded.arrays.get("vals").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[1, 2]);
    assert!(list.is_null(1));
    assert_eq!(list.value(2).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[9]);
}

#[test]
fn roundtrip_mixed_scalar_and_list() {
    // Scalar Int64 + scalar Utf8 + List<Float32> together in one shard.
    let ids = Int64Array::from(vec![1, 2]);
    let names = StringArray::from(vec!["alice", "bob"]);
    let mut lb = ListBuilder::new(Float32Builder::new());
    lb.values().append_slice(&[0.1, 0.2]);
    lb.append(true);
    lb.values().append_slice(&[0.3]);
    lb.append(true);
    let metrics = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        list_field("metrics", DataType::Float32),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(ids), Arc::new(names), Arc::new(metrics)],
    )
    .unwrap();

    let decoded = encode_decode(&batch);
    assert_eq!(
        decoded.arrays.get("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().values(),
        &[1, 2]
    );
    // Utf8 scalar columns decode to a dictionary (DictString32) by design.
    assert!(decoded.arrays.get("name").is_some());
    let list = decoded.arrays.get("metrics").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.value(0).as_any().downcast_ref::<Float32Array>().unwrap().values(), &[0.1, 0.2]);
    assert_eq!(list.value(1).as_any().downcast_ref::<Float32Array>().unwrap().values(), &[0.3]);
}
