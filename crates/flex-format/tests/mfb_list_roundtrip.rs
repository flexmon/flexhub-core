//! MFB list/repeated-column roundtrip: encode via SHD3, read via the MFB
//! monolithic reader, project via mfb_to_record_batch, assert lists survive.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::mfb::{mfb_to_record_batch, read_mfb_base_with_names};

fn list_field(name: &str, elem: DataType) -> Field {
    Field::new(name, DataType::List(Arc::new(Field::new("item", elem, true))), true)
}

#[test]
fn mfb_static_int_list_roundtrips() {
    let ids = UInt32Array::from(vec![0u32, 1, 2]);
    let mut lb = ListBuilder::new(Int32Builder::new());
    lb.values().append_slice(&[10, 20]); lb.append(true); // [10,20]
    lb.append(true);                                       // [] empty
    lb.values().append_slice(&[30]); lb.append(false);    // null list
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("entity_id", DataType::UInt32, false),
        list_field("tags", DataType::Int32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(list)]).unwrap();

    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let names = vec!["entity_id".to_string(), "tags".to_string()];
    let data = read_mfb_base_with_names(&encoded, Some(&names)).unwrap();
    let rb = mfb_to_record_batch(&data, 0, 0, None, 0, 1, None, None).unwrap();

    let idx = rb.schema().index_of("tags").expect("tags column present in MFB output");
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(col.len(), 3);
    assert_eq!(col.value(0).as_any().downcast_ref::<Int32Array>().unwrap().values(), &[10, 20]);
    assert_eq!(col.value(1).len(), 0);
    assert!(col.is_null(2));
}

#[test]
fn mfb_static_string_list_roundtrips() {
    let ids = UInt32Array::from(vec![0u32, 1]);
    let mut lb = ListBuilder::new(StringBuilder::new());
    lb.values().append_value("a"); lb.values().append_null(); lb.append(true); // ["a", null]
    lb.values().append_value("b"); lb.append(true);                            // ["b"]
    let list = lb.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity_id", DataType::UInt32, false),
        list_field("labels", DataType::Utf8),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(list)]).unwrap();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let names = vec!["entity_id".into(), "labels".into()];
    let data = read_mfb_base_with_names(&encoded, Some(&names)).unwrap();
    let rb = mfb_to_record_batch(&data, 0, 0, None, 0, 1, None, None).unwrap();
    let idx = rb.schema().index_of("labels").unwrap();
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();
    let r0 = col.value(0);
    let r0 = r0.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(r0.value(0), "a");
    assert!(r0.is_null(1));
    assert_eq!(col.value(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "b");
}
