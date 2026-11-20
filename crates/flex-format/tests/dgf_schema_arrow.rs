//! DGF Arrow schema and FlexFormat enum — TDD red-phase tests (spec 4).
//!
//! FlexFormat::Dgf, from_str, as_str, is_multi_epoch, extension — already implemented,
//! tests PASS normally.
//! dgf_arrow_schema(data) — todo!() stub, tests use #[should_panic].
//! FlexSchema::to_arrow_schema() DGF arm — already implemented, tests PASS normally.
//! structural_column_names() for DGF — already implemented, test PASSES.

use std::sync::Arc;

use arrow::array::{Array, Float32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

use flex_format::common::{ColumnData, ColumnDef, FlexType};
use flex_format::dgflex::{DgfData, DgfHeader, dgf_arrow_schema};
use flex_format::encode::{ColumnTypeSpec, FlexFormat};
use flex_format::schema::{FlexSchema, ManifestColumn};

// ─────────────────────────────────────────────────────────────────
//  Helper
// ─────────────────────────────────────────────────────────────────

fn make_empty_dgf_data() -> DgfData {
    DgfData {
        header: DgfHeader {
            version: 3,
            cell_count: 0,
            col_count: 0,
            flags: 0,
            epoch_count: 0,
            epoch_interval: 0,
            row_count: 0,
        },
        schema: vec![],
        dictionary: vec![],
        cell_ids_raw: vec![],
        cell_index: None,
        is_row_level: false,
        data_count: 0,
        static_columns: vec![],
        temporal_columns: vec![],
        prebuilt_cell_ids: Arc::new(UInt64Array::from(vec![] as Vec<u64>)),
        prebuilt_static: vec![],
    }
}

fn build_dgf_base(cell_ids: &[u64], extra_cols: Vec<(&str, Arc<dyn Array>)>) -> Vec<u8> {
    let mut fields = vec![Field::new("_dg_cell_id", DataType::UInt64, false)];
    let mut arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(UInt64Array::from(cell_ids.to_vec())),
    ];
    for (name, arr) in extra_cols {
        fields.push(Field::new(name, arr.data_type().clone(), true));
        arrays.push(arr);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

// ─────────────────────────────────────────────────────────────────
//  Section 4.2 — FlexFormat::Dgf (already implemented — tests PASS)
// ─────────────────────────────────────────────────────────────────

/// FlexFormat::Dgf variant can be constructed — compile-time check.
#[test]
fn flex_format_dgf_variant_exists() {
    let _fmt: FlexFormat = FlexFormat::Dgf;
    assert_eq!(FlexFormat::Dgf, FlexFormat::Dgf);
}

/// FlexFormat::from_str("dgf") returns FlexFormat::Dgf.
#[test]
fn flex_format_from_str_dgf() {
    assert_eq!(FlexFormat::from_str("dgf"), FlexFormat::Dgf);
}

/// FlexFormat::from_str("dgflex") returns FlexFormat::Dgf.
#[test]
fn flex_format_from_str_dgflex() {
    assert_eq!(FlexFormat::from_str("dgflex"), FlexFormat::Dgf);
}

/// FlexFormat::Dgf.as_str() returns "dgf".
#[test]
fn flex_format_as_str_dgf() {
    assert_eq!(FlexFormat::Dgf.as_str(), "dgf");
}

/// FlexFormat::Dgf.is_multi_epoch() returns true.
#[test]
fn flex_format_is_multi_epoch_dgf() {
    assert!(FlexFormat::Dgf.is_multi_epoch());
}

/// FlexFormat::Dgf.extension() returns the default shard format's, "shd4".
#[test]
fn flex_format_extension_dgf() {
    assert_eq!(FlexFormat::Dgf.extension(), "shd4");
}

/// "DGF" and "DgFlex" (uppercase variants) also parse to FlexFormat::Dgf.
#[test]
fn flex_format_from_str_dgf_case_insensitive() {
    assert_eq!(FlexFormat::from_str("DGF"), FlexFormat::Dgf);
    assert_eq!(FlexFormat::from_str("DgFlex"), FlexFormat::Dgf);
    assert_eq!(FlexFormat::from_str("DGFLEX"), FlexFormat::Dgf);
}

/// FlexFormat::Dgf is not equal to FlexFormat::H3f.
#[test]
fn flex_format_dgf_not_equal_to_h3f() {
    assert_ne!(FlexFormat::Dgf, FlexFormat::H3f);
}

// ─────────────────────────────────────────────────────────────────
//  Section 4.1 — dgf_arrow_schema (todo!() stub — tests FAIL in red phase)
// ─────────────────────────────────────────────────────────────────

/// dgf_arrow_schema returns a schema whose first field is "_dg_cell_id".
/// FAILS in red phase because dgf_arrow_schema panics via todo!().
#[test]
fn dgf_arrow_schema_returns_schema_with_dg_cell_id() {
    let data = make_empty_dgf_data();
    let schema = dgf_arrow_schema(&data);
    assert!(!schema.fields().is_empty(), "Schema must have at least one field");
}

/// dgf_arrow_schema first field must be "_dg_cell_id" UInt64 non-nullable.
/// FAILS in red phase because dgf_arrow_schema panics via todo!().
#[test]
fn dgf_arrow_schema_identity_col_first() {
    let data = make_empty_dgf_data();
    let schema = dgf_arrow_schema(&data);
    assert_eq!(schema.field(0).name(), "_dg_cell_id");
    assert_eq!(schema.field(0).data_type(), &DataType::UInt64);
    assert!(!schema.field(0).is_nullable());
}

/// dgf_arrow_schema last 3 fields must be _epoch/_epoch_start/_epoch_end.
/// FAILS in red phase because dgf_arrow_schema panics via todo!().
#[test]
fn dgf_arrow_schema_virtual_cols_last_3() {
    let mut data = make_empty_dgf_data();
    // Add 2 static + 3 temporal columns — total schema fields should be 1+2+3+3=9
    data.schema = vec![
        ColumnDef { name: "alpha".into(), flex_type: FlexType::Float32, temporal: false },
        ColumnDef { name: "beta".into(), flex_type: FlexType::Float32, temporal: false },
        ColumnDef { name: "c1".into(), flex_type: FlexType::Float32, temporal: true },
        ColumnDef { name: "c2".into(), flex_type: FlexType::Float32, temporal: true },
        ColumnDef { name: "c3".into(), flex_type: FlexType::Float32, temporal: true },
    ];
    let schema = dgf_arrow_schema(&data);
    let n = schema.fields().len();
    assert_eq!(n, 9);
    assert_eq!(schema.field(n - 3).name(), "_epoch");
    assert_eq!(schema.field(n - 2).name(), "_epoch_start");
    assert_eq!(schema.field(n - 1).name(), "_epoch_end");
}

// ─────────────────────────────────────────────────────────────────
//  Section 4.2 — FlexSchema DGF arm (already implemented — PASS)
// ─────────────────────────────────────────────────────────────────

/// structural_column_names() for DGF returns empty (already implemented).
#[test]
fn structural_column_names_empty_for_dgf() {
    let schema = FlexSchema::from_output_config("dgf", &[], &[], None, None);
    assert!(
        schema.structural_column_names().is_empty(),
        "DGF has no structural columns"
    );
}

/// FlexSchema::to_arrow_schema() DGF arm places _dg_cell_id first (already implemented).
#[test]
fn to_arrow_schema_dgf_arm_dg_cell_id_first() {
    let schema = FlexSchema::from_output_config(
        "dgf",
        &[ColumnTypeSpec { name: "region".into(), col_type: "string".into(), source: None }],
        &[ColumnTypeSpec { name: "bytes_in".into(), col_type: "float64".into(), source: None }],
        None,
        None,
    );
    let arrow = schema.to_arrow_schema();
    let names: Vec<&str> = arrow.fields().iter().map(|f| f.name().as_str()).collect();

    assert_eq!(names[0], "_dg_cell_id");
    assert_eq!(arrow.field(0).data_type(), &DataType::UInt64);
    assert!(!arrow.field(0).is_nullable());
    assert_eq!(names[1], "region");
    assert_eq!(names[2], "bytes_in");
    // Virtual epoch columns — always last 3
    let n = names.len();
    assert_eq!(names[n - 3], "_epoch");
    assert_eq!(names[n - 2], "_epoch_start");
    assert_eq!(names[n - 1], "_epoch_end");
}

/// DGF arm skips _dg_cell_id in static column list to prevent duplication.
#[test]
fn to_arrow_schema_dgf_skips_dg_cell_id_in_static_cols() {
    let schema = FlexSchema::from_output_config(
        "dgf",
        &[
            ColumnTypeSpec { name: "_dg_cell_id".into(), col_type: "uint64".into(), source: None },
            ColumnTypeSpec { name: "speed".into(), col_type: "float32".into(), source: None },
        ],
        &[],
        None,
        None,
    );
    let arrow = schema.to_arrow_schema();
    let names: Vec<&str> = arrow.fields().iter().map(|f| f.name().as_str()).collect();

    // _dg_cell_id should appear exactly once (at position 0)
    let count = names.iter().filter(|&&n| n == "_dg_cell_id").count();
    assert_eq!(count, 1, "_dg_cell_id must appear exactly once");
    assert_eq!(names[0], "_dg_cell_id");
}

/// FlexSchema::from_manifest with "dgf" sets format to FlexFormat::Dgf.
#[test]
fn flex_schema_dgf_from_manifest() {
    let cols = vec![ManifestColumn {
        name: "_dg_cell_id".into(),
        col_type: "uint64".into(),
        temporal: false,
        fields: None,
    }];
    let schema = FlexSchema::from_manifest("dgf", &cols, None, None, None);
    assert_eq!(schema.format, FlexFormat::Dgf);
}

/// FlexSchema DGF to_arrow_schema virtual epoch types are correct.
#[test]
fn dgf_flex_schema_virtual_epoch_col_types() {
    let schema = FlexSchema::from_output_config("dgf", &[], &[], None, None);
    let arrow = schema.to_arrow_schema();
    let n = arrow.fields().len();
    assert!(n >= 4); // _dg_cell_id + 3 virtual cols

    // _epoch: UInt32, non-nullable
    let epoch_field = arrow.field(n - 3);
    assert_eq!(epoch_field.name(), "_epoch");
    assert_eq!(epoch_field.data_type(), &DataType::UInt32);

    // _epoch_start: Timestamp(Second, UTC), non-nullable
    let start_field = arrow.field(n - 2);
    assert_eq!(start_field.name(), "_epoch_start");
    assert!(matches!(
        start_field.data_type(),
        DataType::Timestamp(TimeUnit::Second, Some(_))
    ));

    // _epoch_end: Timestamp(Second, UTC), non-nullable
    let end_field = arrow.field(n - 1);
    assert_eq!(end_field.name(), "_epoch_end");
    assert!(matches!(
        end_field.data_type(),
        DataType::Timestamp(TimeUnit::Second, Some(_))
    ));
}
