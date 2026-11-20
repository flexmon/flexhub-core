//! DGF manifest skeleton and temporal column injection — TDD red-phase (specs 7–8).
//!
//! All tests assert the DESIRED behavior after calling from_manifest_skeleton or
//! inject_temporal_columns (both todo!() stubs). Tests FAIL in the red phase
//! because the stubs panic before any assertion runs.

use std::sync::Arc;

use arrow::array::UInt64Array;

use flex_format::dgflex::{DgfData, DgfHeader};

// ─────────────────────────────────────────────────────────────────
//  Helper: sample manifest column list
// ─────────────────────────────────────────────────────────────────

fn sample_manifest_columns() -> Vec<(String, String, bool)> {
    vec![
        ("_dg_cell_id".to_string(), "uint64".to_string(), false),
        ("signal".to_string(), "float32".to_string(), true),
        ("region".to_string(), "string".to_string(), false),
    ]
}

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

// ─────────────────────────────────────────────────────────────────
//  Section 7 — from_manifest_skeleton
// ─────────────────────────────────────────────────────────────────

/// from_manifest_skeleton returns a zero-data DgfData skeleton.
#[test]
fn dgf_from_manifest_skeleton_returns_skeleton() {
    let cols = sample_manifest_columns();
    let data = DgfData::from_manifest_skeleton(&cols);
    assert_eq!(data.data_count, 0);
}

/// _dg_cell_id must NOT appear in schema.
#[test]
fn dgf_from_manifest_skeleton_skips_dg_cell_id() {
    let cols = sample_manifest_columns();
    let data = DgfData::from_manifest_skeleton(&cols);
    // _dg_cell_id must be excluded from the schema
    let has_cell_id = data.schema.iter().any(|c| c.name == "_dg_cell_id");
    assert!(!has_cell_id, "_dg_cell_id must not appear in schema");
    // Only "signal" and "region" should be in schema
    assert_eq!(data.schema.len(), 2);
}

/// All columns in manifest skeleton are marked temporal=true.
#[test]
fn dgf_from_manifest_skeleton_all_cols_temporal() {
    let cols = sample_manifest_columns();
    let data = DgfData::from_manifest_skeleton(&cols);
    for col_def in &data.schema {
        assert!(
            col_def.temporal,
            "All manifest skeleton columns must be marked temporal=true, found: {}",
            col_def.name
        );
    }
}

/// data_count == 0, all arrays empty.
#[test]
fn dgf_from_manifest_skeleton_data_count_zero() {
    let cols = sample_manifest_columns();
    let data = DgfData::from_manifest_skeleton(&cols);
    assert_eq!(data.data_count, 0);
    assert!(data.cell_ids_raw.is_empty());
    assert!(data.static_columns.is_empty());
    assert!(data.temporal_columns.is_empty());
}

/// Prebuilt arrays are empty in a zero-data skeleton.
#[test]
fn dgf_from_manifest_skeleton_prebuilt_empty() {
    let cols = sample_manifest_columns();
    let data = DgfData::from_manifest_skeleton(&cols);
    assert_eq!(data.prebuilt_cell_ids.len(), 0);
    assert!(data.prebuilt_static.is_empty());
}

/// Empty column list produces valid (empty) DgfData.
#[test]
fn dgf_from_manifest_skeleton_empty_columns() {
    let data = DgfData::from_manifest_skeleton(&[]);
    assert_eq!(data.data_count, 0);
    assert!(data.schema.is_empty());
}

/// Only _dg_cell_id in the list → empty schema.
#[test]
fn dgf_from_manifest_skeleton_only_cell_id_yields_empty_schema() {
    let cols = vec![("_dg_cell_id".to_string(), "uint64".to_string(), false)];
    let data = DgfData::from_manifest_skeleton(&cols);
    assert!(data.schema.is_empty());
}

// ─────────────────────────────────────────────────────────────────
//  Section 8 — inject_temporal_columns
// ─────────────────────────────────────────────────────────────────

/// inject_temporal_columns adds new columns to schema.
#[test]
fn dgf_inject_temporal_columns_adds_columns() {
    let mut data = make_empty_dgf_data();
    let cols = vec![("signal".to_string(), "float32".to_string(), true)];
    data.inject_temporal_columns(&cols);
    assert_eq!(data.schema.len(), 1);
    assert_eq!(data.schema[0].name, "signal");
}

/// _dg_cell_id must be excluded from injection.
#[test]
fn dgf_inject_temporal_columns_skips_dg_cell_id() {
    let mut data = make_empty_dgf_data();
    data.inject_temporal_columns(&[
        ("_dg_cell_id".to_string(), "uint64".to_string(), false),
        ("noise".to_string(), "float64".to_string(), true),
    ]);
    // schema contains "noise" but NOT "_dg_cell_id"
    let has_cell_id = data.schema.iter().any(|c| c.name == "_dg_cell_id");
    assert!(!has_cell_id);
    assert_eq!(data.schema.len(), 1);
    assert_eq!(data.schema[0].name, "noise");
}

/// Calling inject twice with same columns is idempotent (no duplicates).
#[test]
fn dgf_inject_temporal_columns_idempotent() {
    let mut data = make_empty_dgf_data();
    let cols = vec![
        ("alpha".to_string(), "float32".to_string(), true),
        ("beta".to_string(), "int32".to_string(), true),
    ];
    data.inject_temporal_columns(&cols);
    let len_after_first = data.schema.len();
    data.inject_temporal_columns(&cols);
    // No duplicates — length unchanged after second call
    assert_eq!(data.schema.len(), len_after_first);
}

/// New columns are added by inject; existing columns are not duplicated.
#[test]
fn dgf_inject_temporal_columns_adds_new_columns() {
    let mut data = make_empty_dgf_data();
    // Start with "alpha"
    data.inject_temporal_columns(&[("alpha".to_string(), "float32".to_string(), true)]);
    let len1 = data.schema.len();

    // Now inject "alpha" (already present) + "beta" (new)
    data.inject_temporal_columns(&[
        ("alpha".to_string(), "float32".to_string(), true),
        ("beta".to_string(), "int32".to_string(), true),
    ]);
    // "beta" was new — schema should now have len1 + 1
    assert_eq!(data.schema.len(), len1 + 1);
    assert!(data.schema.iter().any(|c| c.name == "beta"));
}

/// Empty injection list is a no-op — schema length unchanged.
#[test]
fn dgf_inject_temporal_columns_empty_list_is_noop() {
    let mut data = make_empty_dgf_data();
    data.inject_temporal_columns(&[("alpha".to_string(), "float32".to_string(), true)]);
    let len = data.schema.len();
    data.inject_temporal_columns(&[]);
    assert_eq!(data.schema.len(), len);
}
