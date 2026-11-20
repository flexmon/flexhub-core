//! The binding constraint: shards written before struct support must decode
//! unchanged, and shards written after it must stay readable by a reader that
//! knows nothing about struct_groups.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::shard_v3_types::{FlexDataType, ShardV3Schema};

fn parse_header(bytes: &[u8]) -> ShardV3Schema {
    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    serde_json::from_slice(&bytes[8..8 + json_len]).unwrap()
}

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

/// An old reader ignores struct_groups and reads the physical columns. It must
/// find two well-formed list columns of a type it already understands — never
/// an unrecognised type that would decode as NullArray.
#[test]
fn an_old_reader_sees_well_formed_list_columns() {
    let header = parse_header(&struct_shard());

    let names: Vec<&str> = header.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, vec!["metrics.sym_rate", "metrics.band"]);

    assert_eq!(header.columns[0].data_type, FlexDataType::ListFloat64);
    assert_eq!(header.columns[1].data_type, FlexDataType::ListString);
    assert!(
        !header
            .columns
            .iter()
            .any(|c| c.data_type == FlexDataType::Unknown),
        "no column may require a reader newer than the format's list support"
    );
}

/// A shard with no structs must be byte-identical to pre-change output.
#[test]
fn a_shard_without_structs_has_no_struct_groups_key() {
    let arr = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(schema, vec![arr]).unwrap();
    let bytes = encode_shard_v3(&batch, 1, 3).unwrap();

    let json_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let json = std::str::from_utf8(&bytes[8..8 + json_len]).unwrap();
    assert!(
        !json.contains("struct_groups"),
        "header changed for a non-struct shard: {json}"
    );
}

/// A header written before struct_groups existed still decodes.
#[test]
fn a_pre_change_header_still_parses() {
    let json = r#"{"epoch_count":1,"entity_count":2,"columns":[
        {"name":"n","data_type":"int32","nullable":true,
         "compressed_len":0,"decompressed_len":0}]}"#;
    let schema: ShardV3Schema = serde_json::from_str(json).unwrap();
    assert_eq!(schema.columns.len(), 1);
    assert!(schema.struct_groups.is_empty());
}

/// A manifest written before struct support must round-trip byte-identically:
/// the reader half of the same guarantee the encoder tests pin.
#[test]
fn a_pre_change_manifest_column_roundtrips_byte_identically() {
    use flex_format::schema::ManifestColumn;

    let json = r#"{"name":"octets","type":"int64","temporal":true}"#;
    let col: ManifestColumn = serde_json::from_str(json).unwrap();
    assert_eq!(serde_json::to_string(&col).unwrap(), json);
}
