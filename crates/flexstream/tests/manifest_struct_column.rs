//! The streaming manifest declares List<Struct> structurally, and refuses to
//! guess a type for an inner element it does not recognise.

use flex_format::schema::{ManifestColumn, ManifestStructField};

#[test]
fn manifest_column_without_fields_roundtrips_unchanged() {
    // Byte-identical to a manifest written before this change.
    let json = r#"{"name":"octets","type":"int64","temporal":true}"#;
    let col: ManifestColumn = serde_json::from_str(json).unwrap();
    assert!(col.fields.is_none());
    assert_eq!(serde_json::to_string(&col).unwrap(), json);
}

#[test]
fn struct_column_serializes_with_its_fields() {
    let col = ManifestColumn {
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
    };
    let json = serde_json::to_string(&col).unwrap();
    assert!(json.contains(r#""type":"list_struct""#), "got {json}");
    assert!(json.contains(r#""name":"sym_rate""#), "got {json}");

    let back: ManifestColumn = serde_json::from_str(&json).unwrap();
    assert_eq!(back.fields.unwrap().len(), 2);
}

/// The provider builds its Arrow schema from the manifest, and that schema is
/// handed to `mfb_to_record_batch` as `override_schema` — so it must match the
/// decoded array *exactly*, field names, nullability and all. A mismatch makes
/// `RecordBatch::try_new` fail at query time rather than at write time.
#[test]
fn manifest_struct_type_matches_the_decoded_shard() {
    use arrow::array::*;
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use arrow::record_batch::RecordBatch;
    use flexstream::sink::manifest::StreamingManifest;
    use std::sync::Arc;

    let members: Fields = vec![
        Field::new("sym_rate", DataType::Float64, true),
        Field::new("band", DataType::Utf8, true),
    ]
    .into();
    let sym = Arc::new(Float64Array::from(vec![1.5, 2.5])) as ArrayRef;
    let band = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
    let structs = StructArray::new(members.clone(), vec![sym, band], None);
    let item = Arc::new(Field::new("item", DataType::Struct(members), false));
    let list = ListArray::new(
        item.clone(),
        arrow::buffer::OffsetBuffer::new(vec![0, 1, 2].into()),
        Arc::new(structs),
        None,
    );
    let arrow_schema = Schema::new(vec![Field::new("metrics", DataType::List(item), true)]);
    let batch =
        RecordBatch::try_new(Arc::new(arrow_schema.clone()), vec![Arc::new(list)]).unwrap();

    // What the manifest writer records for this runtime schema. Deserialized
    // rather than built via from_config so the test needs no pipeline config;
    // populate_columns_from_schema is the production path either way.
    let grain = r#"{"epochInterval":60,"ttl":"1h","filePattern":"p-w{window_start}.shd3"}"#;
    let mut manifest: StreamingManifest = serde_json::from_str(&format!(
        r#"{{"format":"mfb-streaming","version":2,"pipeline":"p","table":"t",
             "live":{grain},"merged":{grain},
             "createdAt":"","updatedAt":""}}"#
    ))
    .unwrap();
    manifest.populate_columns_from_schema(&arrow_schema, &[]);

    // ...must resolve to the type the shard actually decodes to.
    let declared = flex_format::schema::manifest_column_to_arrow(&manifest.columns[0]);
    let bytes = flex_format::encode_shard_v3::encode_shard_v3(&batch, 1, 2).unwrap();
    let decoded = flex_format::mfb::read_mfb_base(&bytes).unwrap();
    let actual = decoded.prebuilt_static[0].data_type().clone();

    assert_eq!(
        declared, actual,
        "manifest-declared type disagrees with the decoded shard"
    );
}
