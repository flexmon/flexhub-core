//! The SHD3 encoder shreds List<Struct<..>> into one list column per member.
//!
//! These tests assert the *encoder's* output: the physical member columns and
//! the struct_groups entry in the header. Reassembly back into a StructArray is
//! the reader's job and is covered by the regroup tests.

use std::sync::Arc;

use arrow::array::*;
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::base_reader::read_flex_base_shd3;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::shard_v3_types::ShardV3Schema;

/// Parse the JSON header out of an SHD3 buffer.
///
/// `[magic 4B][json len 4B LE][json]` — spelled out here rather than reusing a
/// helper so the test pins the wire layout an old reader depends on.
fn header_of(bytes: &[u8]) -> ShardV3Schema {
    assert_eq!(&bytes[0..4], b"SHD3", "magic bytes must be unchanged");
    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    serde_json::from_slice(&bytes[8..8 + json_len]).unwrap()
}

/// `metrics`: List<Struct<sym_rate: f64, band: utf8>> with rows
/// [{1.5,"a"},{2.5,"b"}], [], [{3.5,"c"}].
fn struct_list_batch() -> RecordBatch {
    let fields: Fields = vec![
        Field::new("sym_rate", DataType::Float64, true),
        Field::new("band", DataType::Utf8, true),
    ]
    .into();

    let sym = Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5])) as ArrayRef;
    let band = Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef;
    let structs = StructArray::new(fields.clone(), vec![sym, band], None);

    // Offsets carve 3 struct elements into 3 rows: 2, 0, 1.
    let offsets = arrow::buffer::OffsetBuffer::new(vec![0, 2, 2, 3].into());
    let item = Arc::new(Field::new("item", DataType::Struct(fields), false));
    let list = ListArray::new(item.clone(), offsets, Arc::new(structs), None);

    let schema = Arc::new(Schema::new(vec![Field::new(
        "metrics",
        DataType::List(item),
        true,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap()
}

/// Re-emit an SHD3 buffer with `struct_groups` removed from the header,
/// reproducing exactly what a reader written before this feature sees: the
/// unknown JSON key is ignored, leaving N ordinary list columns.
///
/// Column offsets are sequential from `compressed_len`, so swapping the header
/// for a shorter one leaves the payload valid.
fn as_old_reader_sees_it(bytes: &[u8]) -> Vec<u8> {
    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let mut header: ShardV3Schema = serde_json::from_slice(&bytes[8..8 + json_len]).unwrap();
    header.struct_groups.clear();

    let new_json = serde_json::to_vec(&header).unwrap();
    let mut out = Vec::with_capacity(8 + new_json.len() + bytes.len() - 8 - json_len);
    out.extend_from_slice(b"SHD3");
    out.extend_from_slice(&(new_json.len() as u32).to_le_bytes());
    out.extend_from_slice(&new_json);
    out.extend_from_slice(&bytes[8 + json_len..]);
    out
}

#[test]
fn struct_list_shreds_into_member_columns() {
    let batch = struct_list_batch();
    let bytes = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let decoded = read_flex_base_shd3(&as_old_reader_sees_it(&bytes), None).unwrap();

    // Physically two ordinary list columns — this is exactly what an old
    // reader sees, and it must be real data, not nulls.
    let sym = decoded
        .arrays
        .get("metrics.sym_rate")
        .expect("member column missing");
    let sym = sym.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(sym.len(), 3);
    assert_eq!(
        sym.value(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .values(),
        &[1.5, 2.5]
    );
    assert_eq!(sym.value(1).len(), 0);
    assert_eq!(
        sym.value(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .values(),
        &[3.5]
    );

    assert!(decoded.arrays.contains_key("metrics.band"));
    // The logical column does not exist physically — an old reader has no way
    // to know the two members belong together, and that is the intended
    // degradation: flat but correct, never null.
    assert!(!decoded.arrays.contains_key("metrics"));
}

#[test]
fn struct_list_records_the_group_in_order() {
    let batch = struct_list_batch();
    let bytes = encode_shard_v3(&batch, 1, batch.num_rows() as u32).unwrap();
    let header = header_of(&bytes);

    assert_eq!(header.struct_groups.len(), 1);
    assert_eq!(header.struct_groups[0].name, "metrics");
    assert_eq!(
        header.struct_groups[0].members,
        vec!["metrics.sym_rate".to_string(), "metrics.band".to_string()],
        "members must be in struct field order"
    );

    // The header's column list carries the shredded names, not the logical one.
    let cols: Vec<&str> = header.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, vec!["metrics.sym_rate", "metrics.band"]);
}

#[test]
fn shard_without_structs_omits_struct_groups() {
    let arr = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
    let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();

    let bytes = encode_shard_v3(&batch, 1, 3).unwrap();
    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let json = std::str::from_utf8(&bytes[8..8 + json_len]).unwrap();

    assert!(
        !json.contains("struct_groups"),
        "a struct-free shard must be byte-identical to pre-change output, got: {json}"
    );
}

#[test]
fn struct_member_that_is_itself_nested_is_rejected() {
    let inner = Arc::new(Field::new("item", DataType::Int32, true));
    let fields: Fields = vec![Field::new("nested", DataType::List(inner.clone()), true)].into();

    let vals = Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
    let inner_list = Arc::new(ListArray::new(
        inner,
        arrow::buffer::OffsetBuffer::new(vec![0, 2].into()),
        vals,
        None,
    )) as ArrayRef;
    let structs = StructArray::new(fields.clone(), vec![inner_list], None);

    let item = Arc::new(Field::new("item", DataType::Struct(fields), false));
    let list = ListArray::new(
        item.clone(),
        arrow::buffer::OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(structs),
        None,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "m",
        DataType::List(item),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap();

    let err = encode_shard_v3(&batch, 1, 1).unwrap_err().to_string();
    assert!(err.contains("struct member"), "unhelpful error: {err}");
    assert!(err.contains("nested"), "error must name the member: {err}");
}

/// A dotted column name is legal and pre-dates struct shredding. Banning it
/// would break shards that encode fine today, so only a genuine collision with
/// a shredded member name is an error.
#[test]
fn dotted_column_name_without_structs_still_encodes() {
    let arr = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
    let schema = Arc::new(Schema::new(vec![Field::new("a.b", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();

    let bytes = encode_shard_v3(&batch, 1, 3).expect("dotted names must keep working");
    let decoded = read_flex_base_shd3(&bytes, None).unwrap();
    assert!(decoded.arrays.contains_key("a.b"));
}

#[test]
fn member_name_colliding_with_an_ordinary_column_is_rejected() {
    let fields: Fields = vec![Field::new("sym_rate", DataType::Float64, true)].into();
    let sym = Arc::new(Float64Array::from(vec![1.5])) as ArrayRef;
    let structs = StructArray::new(fields.clone(), vec![sym], None);
    let item = Arc::new(Field::new("item", DataType::Struct(fields), false));
    let list = ListArray::new(
        item.clone(),
        arrow::buffer::OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(structs),
        None,
    );

    // An ordinary column already occupying the name shredding would generate.
    let clash = Arc::new(Int32Array::from(vec![7])) as ArrayRef;

    let schema = Arc::new(Schema::new(vec![
        Field::new("metrics", DataType::List(item), true),
        Field::new("metrics.sym_rate", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(list), clash]).unwrap();

    let err = encode_shard_v3(&batch, 1, 1).unwrap_err().to_string();
    assert!(
        err.contains("duplicate physical column name"),
        "unhelpful error: {err}"
    );
}

#[test]
fn nullable_struct_element_is_rejected() {
    let fields: Fields = vec![Field::new("x", DataType::Float64, true)].into();
    let x = Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef;
    // A struct-level null buffer cannot survive shredding.
    let nulls = NullBuffer::from(vec![true, false]);
    let structs = StructArray::new(fields.clone(), vec![x], Some(nulls));

    let item = Arc::new(Field::new("item", DataType::Struct(fields), true));
    let list = ListArray::new(
        item.clone(),
        arrow::buffer::OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(structs),
        None,
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "m",
        DataType::List(item),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap();

    let err = encode_shard_v3(&batch, 1, 1).unwrap_err().to_string();
    assert!(
        err.contains("nullable struct element"),
        "unhelpful error: {err}"
    );
}
