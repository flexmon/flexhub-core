//! GFB list/repeated-column roundtrip tests. GFB base files are SHD3 on disk,
//! so these encode via encode_shard_v3, read via the GFB reader, and project
//! through gfb_to_record_batch, asserting list columns survive.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::gfb::{gfb_to_record_batch, read_gfb_base_with_names, GfbTemporalInput};

fn list_field(name: &str, elem: DataType) -> Field {
    Field::new(name, DataType::List(Arc::new(Field::new("item", elem, true))), true)
}

/// Build a GFB batch: longitude/latitude (f32) + one int32 list column.
fn batch_with_int_list() -> RecordBatch {
    let lon = Float32Array::from(vec![1.0f32, 2.0, 3.0]);
    let lat = Float32Array::from(vec![4.0f32, 5.0, 6.0]);
    let mut lb = ListBuilder::new(Int32Builder::new());
    lb.values().append_slice(&[10, 20]);
    lb.append(true); // row 0: [10,20]
    lb.append(true); // row 1: [] empty
    lb.values().append_slice(&[30]);
    lb.append(false); // row 2: null list (values appended but list marked null)
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, true),
        Field::new("latitude", DataType::Float32, true),
        list_field("tags", DataType::Int32),
    ]));
    RecordBatch::try_new(schema, vec![Arc::new(lon), Arc::new(lat), Arc::new(list)]).unwrap()
}

#[test]
fn gfb_static_int_list_roundtrips() {
    let batch = batch_with_int_list();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let names = vec!["longitude".to_string(), "latitude".to_string(), "tags".to_string()];
    let data = read_gfb_base_with_names(&encoded, Some(&names)).unwrap();

    let rb = gfb_to_record_batch(&data, 0, 0, GfbTemporalInput::None, 0, 1, None, None).unwrap();
    let idx = rb.schema().index_of("tags").expect("tags column present in GFB output");
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(col.len(), 3);
    assert_eq!(col.value(0).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[10, 20]);
    assert_eq!(col.value(1).len(), 0);
    assert!(col.is_null(2));
}

#[test]
fn gfb_static_float64_list_roundtrips() {
    let lon = Float32Array::from(vec![1.0f32, 2.0, 3.0]);
    let lat = Float32Array::from(vec![3.0f32, 4.0, 5.0]);
    let mut lb = ListBuilder::new(Float64Builder::new());
    lb.values().append_slice(&[1.1, 2.2]);
    lb.append(true); // [1.1, 2.2]
    lb.append(true); // [] empty
    lb.values().append_value(3.3);
    lb.append(false); // null list
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, true),
        Field::new("latitude", DataType::Float32, true),
        list_field("measurements", DataType::Float64),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(lon), Arc::new(lat), Arc::new(list)]).unwrap();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let names = vec!["longitude".into(), "latitude".into(), "measurements".into()];
    let data = read_gfb_base_with_names(&encoded, Some(&names)).unwrap();

    let rb = gfb_to_record_batch(&data, 0, 0, GfbTemporalInput::None, 0, 1, None, None).unwrap();
    let idx = rb.schema().index_of("measurements").unwrap();
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(col.len(), 3);
    assert_eq!(col.value(0).as_any().downcast_ref::<Float64Array>().unwrap().values(), &[1.1, 2.2]);
    assert_eq!(col.value(1).len(), 0);
    assert!(col.is_null(2));
}

#[test]
fn gfb_static_string_list_roundtrips() {
    let lon = Float32Array::from(vec![1.0f32, 2.0]);
    let lat = Float32Array::from(vec![3.0f32, 4.0]);
    let mut lb = ListBuilder::new(StringBuilder::new());
    lb.values().append_value("a");
    lb.values().append_null();
    lb.append(true); // ["a", null]
    lb.values().append_value("b");
    lb.append(true); // ["b"]
    let list = lb.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, true),
        Field::new("latitude", DataType::Float32, true),
        list_field("labels", DataType::Utf8),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(lon), Arc::new(lat), Arc::new(list)]).unwrap();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let names = vec!["longitude".into(), "latitude".into(), "labels".into()];
    let data = read_gfb_base_with_names(&encoded, Some(&names)).unwrap();
    let rb = gfb_to_record_batch(&data, 0, 0, GfbTemporalInput::None, 0, 1, None, None).unwrap();
    let idx = rb.schema().index_of("labels").unwrap();
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    let r0 = col.value(0);
    let r0 = r0.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(r0.value(0), "a");
    assert!(r0.is_null(1));
    assert_eq!(col.value(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "b");
}

#[test]
fn gfb_static_bool_list_roundtrips() {
    let lon = Float32Array::from(vec![1.0f32, 2.0, 3.0]);
    let lat = Float32Array::from(vec![3.0f32, 4.0, 5.0]);
    let mut lb = ListBuilder::new(BooleanBuilder::new());
    lb.values().append_value(true);
    lb.values().append_value(false);
    lb.append(true); // [true, false]
    lb.append(true); // [] empty
    lb.values().append_value(true);
    lb.append(false); // null list
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, true),
        Field::new("latitude", DataType::Float32, true),
        list_field("flags", DataType::Boolean),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(lon), Arc::new(lat), Arc::new(list)]).unwrap();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let names = vec!["longitude".into(), "latitude".into(), "flags".into()];
    let data = read_gfb_base_with_names(&encoded, Some(&names)).unwrap();

    let rb = gfb_to_record_batch(&data, 0, 0, GfbTemporalInput::None, 0, 1, None, None).unwrap();
    let idx = rb.schema().index_of("flags").unwrap();
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(col.len(), 3);
    let r0_arr = col.value(0);
    let r0 = r0_arr.as_any().downcast_ref::<BooleanArray>().unwrap();
    assert_eq!(r0.value(0), true);
    assert_eq!(r0.value(1), false);
    assert_eq!(col.value(1).len(), 0);
    assert!(col.is_null(2));
}

#[test]
fn gfb_arraymap_temporal_list_slices_by_epoch() {
    use std::collections::HashMap;
    use flex_format::gfb::GfbData;

    // Skeleton: one temporal list column "series", 2 entities per epoch.
    let data = GfbData::from_manifest_skeleton(
        &[("series".to_string(), "list_int32".to_string(), true)],
        None,
        false,
    );

    // 4 rows total (epoch0: rows 0,1 ; epoch1: rows 2,3)
    let mut lb = ListBuilder::new(Int32Builder::new());
    lb.values().append_slice(&[1]); lb.append(true);        // row0
    lb.values().append_slice(&[2, 2]); lb.append(true);     // row1
    lb.values().append_slice(&[3, 3, 3]); lb.append(true);  // row2
    lb.values().append_slice(&[4]); lb.append(true);        // row3
    let arr: Arc<dyn Array> = Arc::new(lb.finish());

    let mut map: HashMap<u32, Arc<dyn Array>> = HashMap::new();
    map.insert(flex_format::common::fnv1a_hash("series"), arr);

    // epoch 1, local_epoch 1, dc = 2 → rows 2,3
    let rb = gfb_to_record_batch(
        &data, 1, 1, GfbTemporalInput::ArrayMap { map: &map }, 0, 1, None, Some(2),
    ).unwrap();
    let idx = rb.schema().index_of("series").unwrap();
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(col.len(), 2);
    assert_eq!(col.value(0).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[3, 3, 3]);
    assert_eq!(col.value(1).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[4]);
}
