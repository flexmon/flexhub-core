//! FlexType::ListStruct is an in-memory tag only: it must never reach the wire,
//! and it must not cost FlexType its Copy.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use flex_format::common::{
    arrow_data_type, flex_schema_to_arrow_fields, flex_schema_to_arrow_fields_with_structs,
    ColumnDef, FlexType,
};

#[test]
fn flex_type_is_still_copy() {
    fn assert_copy<T: Copy>() {}
    assert_copy::<FlexType>();
}

#[test]
fn list_struct_is_not_a_byte_sliceable_list() {
    // is_list means "fixed element width, safe to byte-slice". A struct is not.
    assert!(!FlexType::ListStruct.is_list());
    assert_eq!(FlexType::ListStruct.byte_size(), 0);
}

#[test]
fn list_struct_is_not_a_wire_type() {
    use flex_format::shard_v3_types::FlexDataType;
    // The wire enum must have no list_struct counterpart: it falls to the
    // #[serde(other)] Unknown arm, proving ListStruct is in-memory only.
    let dt: FlexDataType = serde_json::from_str("\"list_struct\"").unwrap();
    assert_eq!(dt, FlexDataType::Unknown);
}

#[test]
fn arrow_data_type_returns_a_loud_sentinel() {
    // Not a plausible-looking wrong type: Null makes RecordBatch::try_new fail
    // if a caller forgot to consult the struct_fields sidecar.
    assert_eq!(arrow_data_type(FlexType::ListStruct), DataType::Null);
}

#[test]
fn with_structs_resolves_the_real_type() {
    let schema = vec![ColumnDef {
        name: "metrics".into(),
        flex_type: FlexType::ListStruct,
        temporal: true,
    }];
    let fields: Fields = vec![Field::new("sym_rate", DataType::Float64, true)].into();
    let mut sidecar = HashMap::new();
    sidecar.insert("metrics".to_string(), fields.clone());

    let out = flex_schema_to_arrow_fields_with_structs(&schema, None, &[], &sidecar);
    let m = out.iter().find(|f| f.name() == "metrics").unwrap();
    assert_eq!(
        m.data_type(),
        &DataType::List(Arc::new(Field::new(
            "item",
            DataType::Struct(fields),
            false
        )))
    );
}

#[test]
fn plain_variant_behaves_exactly_as_before() {
    let schema = vec![ColumnDef {
        name: "n".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    }];
    let empty = HashMap::new();
    assert_eq!(
        flex_schema_to_arrow_fields(&schema, None, &[]),
        flex_schema_to_arrow_fields_with_structs(&schema, None, &[], &empty),
    );
}
