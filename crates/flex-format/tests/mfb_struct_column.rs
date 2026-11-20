//! A struct column read through the MFB reader appears once, as a logical
//! List<Struct>, in both the schema and the prebuilt arrays.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::mfb::{mfb_arrow_schema, read_mfb_base};

fn struct_shard() -> Vec<u8> {
    let fields: Fields = vec![
        Field::new("sym_rate", DataType::Float64, true),
        Field::new("band", DataType::Utf8, true),
    ]
    .into();
    let sym = Arc::new(Float64Array::from(vec![1.5, 2.5])) as ArrayRef;
    let band = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
    let structs = StructArray::new(fields.clone(), vec![sym, band], None);

    let item = Arc::new(Field::new("item", DataType::Struct(fields), false));
    let list = ListArray::new(
        item.clone(),
        arrow::buffer::OffsetBuffer::new(vec![0, 1, 2].into()),
        Arc::new(structs),
        None,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "metrics",
        DataType::List(item),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap();
    encode_shard_v3(&batch, 1, 2).unwrap().to_vec()
}

#[test]
fn struct_column_appears_once_in_the_mfb_schema() {
    let data = read_mfb_base(&struct_shard()).unwrap();

    let names: Vec<&str> = data.schema.iter().map(|c| c.name.as_str()).collect();
    assert!(
        names.contains(&"metrics"),
        "logical column missing: {names:?}"
    );
    assert!(
        !names.iter().any(|n| n.starts_with("metrics.")),
        "shredded members must not leak into the schema: {names:?}"
    );

    assert_eq!(data.struct_fields.get("metrics").unwrap().len(), 2);
}

#[test]
fn mfb_arrow_schema_resolves_the_struct_type() {
    let data = read_mfb_base(&struct_shard()).unwrap();
    let schema = mfb_arrow_schema(&data);

    let f = schema.field_with_name("metrics").unwrap();
    match f.data_type() {
        DataType::List(item) => match item.data_type() {
            DataType::Struct(fields) => {
                assert_eq!(fields[0].name(), "sym_rate");
                assert_eq!(fields[1].name(), "band");
            }
            other => panic!("expected Struct item, got {other:?}"),
        },
        other => panic!("expected List, got {other:?}"),
    }
}

#[test]
fn prebuilt_static_stays_aligned_with_the_schema() {
    let data = read_mfb_base(&struct_shard()).unwrap();
    // One logical column -> exactly one prebuilt array. Positional alignment
    // is what mfb_to_record_batch relies on.
    assert_eq!(data.prebuilt_static.len(), data.schema.len());
}

/// The sidecar must stay empty for shards that declare no groups, so nothing
/// about the pre-existing read path changes.
#[test]
fn a_plain_shard_has_no_struct_fields() {
    let arr = Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float64, true)]));
    let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();
    let bytes = encode_shard_v3(&batch, 1, 2).unwrap();

    let data = read_mfb_base(&bytes).unwrap();
    assert!(data.struct_fields.is_empty());
    assert_eq!(data.prebuilt_static.len(), data.schema.len());
}
