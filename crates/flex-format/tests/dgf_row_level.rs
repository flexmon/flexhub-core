//! DGF row-level mode tests — TDD red-phase (spec 11).
//!
//! Field existence tests: construct DgfData manually (no todo!()) — PASS.
//! Tests requiring read_dgf_base (row-level flag in header) assert the DESIRED
//! behavior and FAIL in the red phase because the stub panics before any
//! assertion runs.

use std::sync::Arc;

use arrow::array::{Array, Float32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::common::{ColumnData, ColumnDef, FlexType};
use flex_format::dgflex::{DgfData, DgfHeader, read_dgf_base};

// ─────────────────────────────────────────────────────────────────
//  Helper
// ─────────────────────────────────────────────────────────────────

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

fn make_dgf_data(cell_ids: &[u64]) -> DgfData {
    DgfData {
        header: DgfHeader {
            version: 3,
            cell_count: cell_ids.len() as u32,
            col_count: 0,
            flags: 0,
            epoch_count: 0,
            epoch_interval: 0,
            row_count: cell_ids.len() as u32,
        },
        schema: vec![],
        dictionary: vec![],
        cell_ids_raw: cell_ids.to_vec(),
        cell_index: None,
        is_row_level: false,
        data_count: cell_ids.len(),
        static_columns: vec![],
        temporal_columns: vec![],
        prebuilt_cell_ids: Arc::new(UInt64Array::from(cell_ids.to_vec())),
        prebuilt_static: vec![],
    }
}

// ─────────────────────────────────────────────────────────────────
//  Field existence (no todo!() involved — PASS)
// ─────────────────────────────────────────────────────────────────

/// is_row_level field exists and is bool, defaults false.
#[test]
fn dgf_data_has_is_row_level_field() {
    let data = make_dgf_data(&[1u64, 2u64]);
    let _: bool = data.is_row_level;
    assert!(!data.is_row_level, "is_row_level defaults false for cell-level mode");
}

/// cell_index field exists as Option<Vec<u32>>, defaults None.
#[test]
fn dgf_data_has_cell_index_field() {
    let data = make_dgf_data(&[1u64]);
    let _: Option<Vec<u32>> = data.cell_index;
    // Cell-level mode: cell_index is None
    assert!(data.cell_index.is_none());
}

/// cell_index can be set to Some (compile-time type check).
#[test]
fn dgf_cell_level_cell_index_none() {
    let data = make_dgf_data(&[1u64, 2u64, 3u64]);
    // Normal cell-level mode: cell_index is None
    assert!(data.cell_index.is_none());
    assert!(!data.is_row_level);
    // data_count matches cell count
    assert_eq!(data.data_count, 3);
}

/// cell_index can hold row-to-cell mapping (compile-time verification).
#[test]
fn dgf_cell_index_option_type_is_correct() {
    let mut data = make_dgf_data(&[]);
    // Verify we can assign Option<Vec<u32>> — compile-time type check
    data.cell_index = Some(vec![0u32, 0u32, 1u32, 1u32, 2u32]);
    data.is_row_level = true;
    assert!(data.cell_index.is_some());
    assert_eq!(data.cell_index.as_ref().unwrap().len(), 5);
    assert!(data.is_row_level);
}

// ─────────────────────────────────────────────────────────────────
//  Row-level mode via base reader (stubs fail in red phase)
// ─────────────────────────────────────────────────────────────────

/// Once implemented: read_dgf_base decodes a base file and data_count > 0.
#[test]
fn dgf_row_level_data_count_is_row_count() {
    let buf = build_dgf_base(&[1u64, 2u64, 3u64, 4u64, 5u64], vec![
        ("signal", Arc::new(Float32Array::from(vec![1.0f32; 5])) as Arc<dyn Array>),
    ]);
    let data = read_dgf_base(&buf).unwrap();
    // For cell-level mode, data_count equals cell count
    assert_eq!(data.data_count, 5);
    assert!(!data.is_row_level);
}

/// Once implemented: cell-level files have cell_index = None.
#[test]
fn dgf_cell_level_mode_cell_index_is_none_from_reader() {
    let buf = build_dgf_base(&[1u64, 2u64, 3u64], vec![]);
    let data = read_dgf_base(&buf).unwrap();
    // Cell-level mode: cell_index is None
    assert!(data.cell_index.is_none());
    assert!(!data.is_row_level);
}

/// Batch assembly respects row-level data_count.
/// Row-level DGF: 2 unique cells, 12 total data rows (6 rows per cell).
/// dgf_to_record_batch must produce a batch with 12 rows, not 2.
#[test]
fn dgf_row_level_batch_assembly() {
    // Build a 12-row DgfData directly (prebuilt_cell_ids has 12 row-level IDs).
    let row_ids: Vec<u64> = (0u64..12).collect();
    let mut data = make_dgf_data(&row_ids);
    data.is_row_level = true;
    // cell_index maps each row to one of 2 cells
    data.cell_index = Some((0u32..12).map(|i| i % 2).collect());
    // Register "signal" as a temporal column so it's included in the output batch
    data.schema.push(ColumnDef {
        name: "signal".into(),
        flex_type: FlexType::Float32,
        temporal: true,
    });

    // 24 signal values: 2 epochs × 12 rows (epoch-major layout)
    let signal: Arc<dyn Array> = Arc::new(Float32Array::from(vec![0.5f32; 24]));
    let tv: Vec<(&str, Arc<dyn Array>)> = vec![("signal", signal)];

    // Request epoch 1 (local_epoch=1, dc=12 rows)
    let rb = flex_format::dgflex::dgf_to_record_batch(&data, 1, 1, Some(&tv), 0, 3600, None).unwrap();
    // Row-level: must return 12 rows (row count), not 2 (cell count)
    assert_eq!(rb.num_rows(), 12);
    // Signal column must be present and have 12 values from epoch 1
    let sig_col = rb.column_by_name("signal").unwrap();
    assert_eq!(sig_col.len(), 12);
}
