//! End-to-end: List<Struct<..>> survives encode -> decode intact.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::base_reader::read_flex_base_shd3;
use flex_format::encode_shard_v3::encode_shard_v3;

fn build(rows: Vec<Vec<(f64, Option<&str>)>>) -> RecordBatch {
    let fields: Fields = vec![
        Field::new("sym_rate", DataType::Float64, true),
        Field::new("band", DataType::Utf8, true),
    ]
    .into();

    let mut syms = Vec::new();
    let mut bands: Vec<Option<String>> = Vec::new();
    let mut offsets = vec![0i32];
    for row in &rows {
        for (s, b) in row {
            syms.push(*s);
            bands.push(b.map(|x| x.to_string()));
        }
        offsets.push(syms.len() as i32);
    }

    let sym = Arc::new(Float64Array::from(syms)) as ArrayRef;
    let band = Arc::new(StringArray::from(bands)) as ArrayRef;
    let structs = StructArray::new(fields.clone(), vec![sym, band], None);

    let item = Arc::new(Field::new("item", DataType::Struct(fields), false));
    let list = ListArray::new(
        item.clone(),
        arrow::buffer::OffsetBuffer::new(offsets.into()),
        Arc::new(structs),
        None,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "metrics",
        DataType::List(item),
        true,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap()
}

fn roundtrip(batch: &RecordBatch) -> flex_format::base_reader::FlexBaseData {
    let bytes = encode_shard_v3(batch, 1, batch.num_rows() as u32).unwrap();
    read_flex_base_shd3(&bytes, None).unwrap()
}

#[test]
fn struct_list_roundtrips_with_values_intact() {
    let batch = build(vec![
        vec![(1.5, Some("a")), (2.5, Some("b"))],
        vec![],
        vec![(3.5, Some("c"))],
    ]);
    let decoded = roundtrip(&batch);

    let col = decoded
        .arrays
        .get("metrics")
        .expect("regrouped column missing");
    let list = col.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(list.len(), 3);

    // Member columns must be gone — regrouping replaces them.
    assert!(!decoded.arrays.contains_key("metrics.sym_rate"));

    let row0 = list.value(0);
    let s0 = row0.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(s0.len(), 2);
    assert_eq!(
        s0.column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .values(),
        &[1.5, 2.5]
    );
    let b0 = s0.column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(b0.value(0), "a");
    assert_eq!(b0.value(1), "b");

    assert_eq!(list.value(1).len(), 0, "empty list must stay empty");
    assert_eq!(list.value(2).len(), 1);
}

#[test]
fn member_names_and_order_are_preserved() {
    let batch = build(vec![vec![(1.0, Some("x"))]]);
    let decoded = roundtrip(&batch);

    let list = decoded
        .arrays
        .get("metrics")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    match list.data_type() {
        DataType::List(item) => match item.data_type() {
            DataType::Struct(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[0].name(), "sym_rate");
                assert_eq!(fields[1].name(), "band");
                assert_eq!(fields[0].data_type(), &DataType::Float64);
                assert_eq!(fields[1].data_type(), &DataType::Utf8);
            }
            other => panic!("expected Struct item, got {other:?}"),
        },
        other => panic!("expected List, got {other:?}"),
    }
}

#[test]
fn null_members_survive() {
    let batch = build(vec![vec![(1.0, None), (2.0, Some("q"))]]);
    let decoded = roundtrip(&batch);

    let list = decoded
        .arrays
        .get("metrics")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let row = list.value(0);
    let s = row.as_any().downcast_ref::<StructArray>().unwrap();
    let band = s.column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert!(band.is_null(0), "null member must survive the roundtrip");
    assert_eq!(band.value(1), "q");
}

/// The reader-side view of the group, complementing the header-level assertion
/// in `struct_shred_encode.rs`.
#[test]
fn reader_reports_the_group_and_its_fields() {
    let batch = build(vec![vec![(1.0, Some("x"))]]);
    let decoded = roundtrip(&batch);

    assert_eq!(decoded.struct_groups.len(), 1);
    assert_eq!(decoded.struct_groups[0].name, "metrics");
    assert_eq!(
        decoded.struct_groups[0].members,
        vec!["metrics.sym_rate".to_string(), "metrics.band".to_string()],
        "members must be in struct field order"
    );

    assert_eq!(decoded.struct_fields.len(), 1);
    assert_eq!(decoded.struct_fields[0].0, "metrics");
    assert_eq!(decoded.struct_fields[0].1.len(), 2);
}

#[test]
fn a_shard_with_no_structs_reports_no_groups() {
    let arr = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();
    let decoded = roundtrip(&batch);
    assert!(decoded.struct_groups.is_empty());
    assert!(decoded.struct_fields.is_empty());
}
