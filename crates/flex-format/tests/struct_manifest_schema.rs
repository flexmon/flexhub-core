//! A list_struct manifest column must become a real Arrow List<Struct> in the
//! provider schema, so DataFusion returns rows rather than nulls.

use arrow::datatypes::DataType;
use flex_format::schema::{
    manifest_column_to_arrow, FlexSchema, ManifestColumn, ManifestStructField,
};

fn metrics_column() -> ManifestColumn {
    ManifestColumn {
        name: "metrics".into(),
        col_type: "list_struct".into(),
        temporal: true,
        fields: Some(vec![
            ManifestStructField {
                name: "sym_rate".into(),
                col_type: "float64".into(),
            },
            ManifestStructField {
                name: "band".into(),
                col_type: "string".into(),
            },
        ]),
    }
}

#[test]
fn list_struct_manifest_column_becomes_an_arrow_struct_list() {
    match manifest_column_to_arrow(&metrics_column()) {
        DataType::List(item) => match item.data_type() {
            DataType::Struct(fields) => {
                assert_eq!(fields.len(), 2);
                assert_eq!(fields[0].name(), "sym_rate");
                assert_eq!(fields[0].data_type(), &DataType::Float64);
                assert_eq!(fields[1].name(), "band");
                // Utf8, not Dictionary: a member is stored as a list_string
                // column, whose elements are plain Utf8. A top-level "string"
                // column is a dictionary — resolving a member that way would
                // describe a shard that cannot exist.
                assert_eq!(fields[1].data_type(), &DataType::Utf8);
            }
            other => panic!("expected Struct item, got {other:?}"),
        },
        other => panic!("expected List, got {other:?}"),
    }
}

/// A pipeline declares `{ name: metrics, type: list_struct }` in
/// `temporal_columns` — a type string with no room for members — so the manifest
/// written at startup has `fields: null` until the first shard flush backfills
/// the members from the runtime schema. FlexDB builds its provider schema from
/// whatever manifest is on disk at catalog-load time, so hitting that window
/// must degrade, not panic: a panic there takes the query server down.
#[test]
fn list_struct_without_fields_does_not_panic() {
    let col = ManifestColumn {
        name: "metrics".into(),
        col_type: "list_struct".into(),
        temporal: true,
        fields: None,
    };
    match manifest_column_to_arrow(&col) {
        DataType::List(item) => match item.data_type() {
            DataType::Struct(fields) => assert!(fields.is_empty()),
            other => panic!("expected Struct item, got {other:?}"),
        },
        other => panic!("expected List, got {other:?}"),
    }
}

#[test]
fn ordinary_columns_are_unaffected() {
    let col = ManifestColumn {
        name: "octets".into(),
        col_type: "int64".into(),
        temporal: true,
        fields: None,
    };
    assert_eq!(
        manifest_column_to_arrow(&col),
        flex_format::schema::type_string_to_arrow("int64"),
    );
}

#[test]
fn to_arrow_schema_emits_a_struct_list() {
    // Guards the wiring, not just the converter: a list_struct column must
    // reach the provider schema as List<Struct>, since that schema is what
    // mfb_to_record_batch uses as override_schema.
    let schema = FlexSchema::from_manifest("mfb", &[metrics_column()], None, None, None);

    let arrow = schema.to_arrow_schema();
    let f = arrow.field_with_name("metrics").unwrap();
    assert!(
        matches!(f.data_type(), DataType::List(item) if matches!(item.data_type(), DataType::Struct(_))),
        "got {:?}",
        f.data_type()
    );
}
