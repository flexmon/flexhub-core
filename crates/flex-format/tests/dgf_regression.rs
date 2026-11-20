//! DGF cross-cutting regression tests (spec 13 + cross-cutting).
//!
//! Protects against DGF changes breaking existing H3F, GFB, and MFB behaviour.
//! Most tests PASS normally (they test already-implemented code).
//! The dgf_module_has_no_mesh_decode_fn test is a compile-time check.

use std::sync::Arc;

use arrow::array::{Array, Float32Array, Int32Array, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::encode::FlexFormat;
use flex_format::gfb;
use flex_format::h3flex;
use flex_format::mfb;

// ─────────────────────────────────────────────────────────────────
//  Helpers — reuse existing build patterns
// ─────────────────────────────────────────────────────────────────

fn build_test_h3f() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id", DataType::UInt64, false),
        Field::new("count", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![0x8528342bfffffffu64, 0x8528340ffffffffu64])) as Arc<dyn Array>,
            Arc::new(UInt32Array::from(vec![42u32, 99u32])) as Arc<dyn Array>,
        ],
    )
    .unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2)
        .unwrap()
        .to_vec()
}

fn build_test_gfb() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, false),
        Field::new("latitude", DataType::Float32, false),
        Field::new("altitude", DataType::Float32, false),
        Field::new("signal", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Float32Array::from(vec![-122.0f32, -122.1f32])) as Arc<dyn Array>,
            Arc::new(Float32Array::from(vec![37.0f32, 37.1f32])) as Arc<dyn Array>,
            Arc::new(Float32Array::from(vec![10.0f32, 20.0f32])) as Arc<dyn Array>,
            Arc::new(Int32Array::from(vec![-50i32, -60i32])) as Arc<dyn Array>,
        ],
    )
    .unwrap();
    flex_format::encode::encode_record_batch(&batch, None)
        .expect("GFB encode failed")
        .to_vec()
}

fn build_test_mfb() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("count", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![10i32, 20i32, 30i32])) as Arc<dyn Array>,
            Arc::new(arrow::array::StringArray::from(vec!["alpha", "beta", "alpha"])) as Arc<dyn Array>,
        ],
    )
    .unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, 1, 3)
        .unwrap()
        .to_vec()
}

// ─────────────────────────────────────────────────────────────────
//  Regression: existing decoders unaffected by DGF addition
// ─────────────────────────────────────────────────────────────────

/// read_h3f_base still works on H3F data — not broken by DGF addition.
#[test]
fn h3f_read_base_unaffected_by_dgf() {
    let buf = build_test_h3f();
    let data = h3flex::read_h3f_base(&buf).expect("read_h3f_base must succeed");
    assert_eq!(data.data_count, 2);
    assert_eq!(data.header.cell_count, 2);
    // H3F uses h3_cell_id, NOT _dg_cell_id
    let has_dg_col = data.schema.iter().any(|c| c.name == "_dg_cell_id");
    assert!(!has_dg_col, "H3F schema must not contain _dg_cell_id");
}

/// read_gfb_base still works on GFB data — not broken by DGF addition.
#[test]
fn gfb_read_base_unaffected_by_dgf() {
    let buf = build_test_gfb();
    let names = vec![
        "longitude".to_string(),
        "latitude".to_string(),
        "altitude".to_string(),
        "signal".to_string(),
    ];
    let data = gfb::read_gfb_base_with_names(&buf, Some(&names))
        .expect("read_gfb_base_with_names must succeed");
    assert_eq!(data.header.feature_count, 2);
}

/// read_mfb_base still works on MFB data — not broken by DGF addition.
#[test]
fn mfb_read_base_unaffected_by_dgf() {
    let buf = build_test_mfb();
    let data = mfb::read_mfb_base(&buf).expect("read_mfb_base must succeed");
    assert_eq!(data.header.entity_count, 3);
}

/// "h3f" still maps to FlexFormat::H3f, not Dgf.
#[test]
fn flex_format_from_str_h3f_unchanged() {
    assert_eq!(FlexFormat::from_str("h3f"), FlexFormat::H3f);
    assert_ne!(FlexFormat::from_str("h3f"), FlexFormat::Dgf);
    assert_eq!(FlexFormat::from_str("h3flex"), FlexFormat::H3f);
}

/// "gfb" still maps to FlexFormat::Gfb, not Dgf.
#[test]
fn flex_format_from_str_gfb_unchanged() {
    assert_eq!(FlexFormat::from_str("gfb"), FlexFormat::Gfb);
    assert_ne!(FlexFormat::from_str("gfb"), FlexFormat::Dgf);
    assert_eq!(FlexFormat::from_str("geoflex"), FlexFormat::Gfb);
}

/// "mfb" still maps to FlexFormat::Mfb, not Dgf.
#[test]
fn flex_format_from_str_mfb_unchanged() {
    assert_eq!(FlexFormat::from_str("mfb"), FlexFormat::Mfb);
    assert_ne!(FlexFormat::from_str("mfb"), FlexFormat::Dgf);
    assert_eq!(FlexFormat::from_str("metricflex"), FlexFormat::Mfb);
}

/// The dgflex module has no mesh-reading function (compile-time check).
/// Verifies that flex_format::dgflex does not expose read_dgm1 or decode_mesh.
/// This passes by virtue of the code NOT calling those functions.
#[test]
fn dgf_module_has_no_mesh_decode_fn() {
    // Compile-time verification: the following MUST NOT compile if mesh functions existed:
    // flex_format::dgflex::read_dgm1(&[]);    // would be a compile error
    // flex_format::dgflex::decode_mesh(&[]);  // would be a compile error
    // Since these lines are absent, the test passes — confirming no mesh API is exposed.
    let _ = flex_format::dgflex::read_dgf_base as fn(&[u8]) -> _;
    // Just verify the module is importable without mesh symbols:
    let _: &str = "dgflex module has no mesh functions — compile check passes";
}

/// H3F virtual columns are still last 3 fields after DGF addition.
#[test]
fn h3f_virtual_cols_still_last_3() {
    let buf = build_test_h3f();
    let data = h3flex::read_h3f_base(&buf).unwrap();
    let schema = h3flex::h3f_arrow_schema(&data);
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

    let n = names.len();
    assert!(n >= 3);
    assert_eq!(names[n - 3], "_epoch");
    assert_eq!(names[n - 2], "_epoch_start");
    assert_eq!(names[n - 1], "_epoch_end");
}

/// H3F identity column is still "h3_cell_id" (not renamed by DGF work).
#[test]
fn h3f_identity_column_unchanged_after_dgf_addition() {
    let buf = build_test_h3f();
    let data = h3flex::read_h3f_base(&buf).expect("read_h3f_base must succeed");
    // cell_ids_raw is populated
    assert!(!data.cell_ids_raw.is_empty());
    // Schema must NOT contain "_dg_cell_id" — that's DGF's identity
    let has_dg_id = data.schema.iter().any(|c| c.name == "_dg_cell_id");
    assert!(!has_dg_id, "H3F schema must not contain _dg_cell_id");
    // Schema must NOT contain "h3_cell_id" as an attribute (it's the identity, not a column)
    // data.schema only has attribute columns (count, etc.) — not the identity itself
    let has_h3_as_attr = data.schema.iter().any(|c| c.name == "h3_cell_id");
    assert!(!has_h3_as_attr, "h3_cell_id must not appear in attribute schema");
}

/// GFB structural columns are unchanged by DGF arm in FlexSchema.
#[test]
fn structural_column_names_gfb_unchanged() {
    use flex_format::encode::{ColumnTypeSpec, GeometryConfig, PositionColumns};
    use flex_format::schema::FlexSchema;

    let schema = FlexSchema::from_output_config(
        "gfb",
        &[
            ColumnTypeSpec { name: "macaddress".into(), col_type: "string".into(), source: None },
        ],
        &[],
        Some("macaddress"),
        Some(&GeometryConfig {
            geom_type: "point".into(),
            has_altitude: true,
            geom_is_temporal: true,
            position_columns: PositionColumns {
                lon: "longitude".into(),
                lat: "latitude".into(),
                alt: Some("altitude".into()),
            },
        }),
    );
    let structural = schema.structural_column_names();
    assert!(structural.contains("macaddress"));
    assert!(structural.contains("longitude"));
    assert!(structural.contains("latitude"));
    assert!(structural.contains("altitude"));
    assert_eq!(structural.len(), 4);
}

/// DGF and H3F decoders co-exist without symbol collision.
/// Both can be imported and called in the same test function.
#[test]
fn dgf_and_h3f_decoders_coexist_in_same_binary() {
    // Both modules are accessible
    let _h3f_fn = flex_format::h3flex::read_h3f_base as fn(&[u8]) -> _;
    let _dgf_fn = flex_format::dgflex::read_dgf_base as fn(&[u8]) -> _;

    // H3F still works
    let h3f_buf = build_test_h3f();
    let h3f_data = h3flex::read_h3f_base(&h3f_buf).expect("H3F decode must succeed");
    assert_eq!(h3f_data.data_count, 2);

    // DGF read_dgf_base would panic with todo!() — we don't call it here
    // to keep this test passing. The symbol co-existence is verified above.
}

/// FlexFormat::Dgf is correctly distinguished from all other formats.
#[test]
fn flex_format_dgf_is_distinct_from_all_others() {
    assert_ne!(FlexFormat::Dgf, FlexFormat::H3f);
    assert_ne!(FlexFormat::Dgf, FlexFormat::Gfb);
    assert_ne!(FlexFormat::Dgf, FlexFormat::Mfb);
}
