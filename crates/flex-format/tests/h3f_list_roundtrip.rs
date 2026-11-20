use std::sync::Arc;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::h3flex::{h3f_to_record_batch, read_h3f_base};

fn list_field(name: &str, elem: DataType) -> Field {
    Field::new(name, DataType::List(Arc::new(Field::new("item", elem, true))), true)
}

#[test]
fn h3f_static_int32_list_roundtrips() {
    let cells = UInt64Array::from(vec![100u64, 101, 102]);
    let mut lb = ListBuilder::new(Int32Builder::new());
    // Row 0: [10, 20]
    lb.values().append_slice(&[10, 20]);
    lb.append(true);
    // Row 1: empty list []
    lb.append(true);
    // Row 2: null list
    lb.append(false);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id", DataType::UInt64, false),
        list_field("tags", DataType::Int32),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let data = read_h3f_base(&encoded).unwrap();
    let rb = h3f_to_record_batch(&data, 0, 0, None, 0, 1, None).unwrap();

    let idx = rb.schema().index_of("tags").expect("tags present in H3F output");
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();

    // Verify row 0: [10, 20]
    let row0 = col.value(0);
    let row0_values = row0.as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(row0_values.values(), &[10, 20]);

    // Verify row 1: empty list
    assert_eq!(col.value(1).len(), 0);

    // Verify row 2: null list
    assert!(col.is_null(2));
}

#[test]
fn h3f_static_string_list_roundtrips() {
    let cells = UInt64Array::from(vec![200u64, 201]);
    let mut lb = ListBuilder::new(StringBuilder::new());
    // Row 0: ["hello", null, "world"]
    lb.values().append_value("hello");
    lb.values().append_null();
    lb.values().append_value("world");
    lb.append(true);
    // Row 1: null list
    lb.append(false);
    let list = lb.finish();

    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id", DataType::UInt64, false),
        list_field("names", DataType::Utf8),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(cells), Arc::new(list)]).unwrap();
    let encoded = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let data = read_h3f_base(&encoded).unwrap();
    let rb = h3f_to_record_batch(&data, 0, 0, None, 0, 1, None).unwrap();

    let idx = rb.schema().index_of("names").expect("names present in H3F output");
    let col = rb.column(idx).as_any().downcast_ref::<ListArray>().unwrap();

    // Verify row 0: ["hello", null, "world"]
    let row0 = col.value(0);
    let row0_values = row0.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(row0_values.len(), 3);
    assert_eq!(row0_values.value(0), "hello");
    assert!(row0_values.is_null(1));
    assert_eq!(row0_values.value(2), "world");

    // Verify row 1: null list
    assert!(col.is_null(1));
}
