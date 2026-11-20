//! DGF base file reading — TDD red-phase tests (specs 1–3).
//!
//! Tests assert the DESIRED behavior after calling todo!() stubs.
//! In the red phase every test that calls a stub FAILS because the stub panics
//! before any assertion runs. Tests that only exercise already-implemented logic
//! (struct construction, FlexFormat variants) continue to PASS.

use std::sync::Arc;

use arrow::array::{Array, Float32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::common::{ColumnData, ColumnDef, FlexType};
use flex_format::dgflex::{DgfData, DgfHeader, read_dgf_base, read_dgf_base_projected};

// ─────────────────────────────────────────────────────────────────
//  Shared test helpers (defined in every file that needs them)
// ─────────────────────────────────────────────────────────────────

/// Builds a DGF base file as SHD3 bytes using the existing encoder.
/// cell_ids: the _dg_cell_id values
/// extra_cols: (name, Arc<dyn Array>) additional columns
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

/// Builds a DGF temporal shard. cell_ids are repeated for each epoch (epoch-major layout).
/// temporal_cols should have epoch_count × cell_ids.len() rows.
fn build_dgf_shard(
    cell_ids: &[u64],
    temporal_cols: Vec<(&str, Arc<dyn Array>)>,
    epoch_count: usize,
) -> Vec<u8> {
    // Repeat cell_ids for each epoch to match temporal array lengths
    let repeated_ids: Vec<u64> = std::iter::repeat(cell_ids)
        .take(epoch_count.max(1))
        .flatten()
        .copied()
        .collect();
    let mut fields = vec![Field::new("_dg_cell_id", DataType::UInt64, false)];
    let mut arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(UInt64Array::from(repeated_ids)),
    ];
    for (name, arr) in temporal_cols {
        fields.push(Field::new(name, arr.data_type().clone(), true));
        arrays.push(arr);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap();
    flex_format::encode_shard_v3::encode_shard_v3(&batch, epoch_count as u32, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

/// Construct an empty DgfData manually (no todo!() involved).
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
//  Section 1 — Module Structure
// ─────────────────────────────────────────────────────────────────

/// Verifies the dgflex module is publicly accessible from an external crate.
/// Empty bytes should return Err (invalid format), not panic.
#[test]
fn dgf_module_is_accessible() {
    let result = flex_format::dgflex::read_dgf_base(&[]);
    assert!(result.is_err(), "read_dgf_base with empty bytes should return Err");
}

// ─────────────────────────────────────────────────────────────────
//  Section 2 — Core Data Structures (compile-time verification)
// ─────────────────────────────────────────────────────────────────

/// Verify DgfHeader has all 7 required fields with correct types.
#[test]
fn dgf_header_fields_exist() {
    let h = DgfHeader {
        version: 3,
        cell_count: 10,
        col_count: 2,
        flags: 0,
        epoch_count: 5,
        epoch_interval: 3600,
        row_count: 10,
    };
    // Compile-time type checks via binding:
    let _: u16 = h.version;
    let _: u32 = h.cell_count;
    let _: u16 = h.col_count;
    let _: u16 = h.flags;
    let _: u16 = h.epoch_count;
    let _: u32 = h.epoch_interval;
    let _: u32 = h.row_count;
    assert_eq!(h.version, 3);
    assert_eq!(h.cell_count, 10);
    assert_eq!(h.col_count, 2);
}

/// Verify DgfData has all 11 required fields with correct types.
#[test]
fn dgf_data_fields_exist() {
    let data = make_empty_dgf_data();
    // Type-check each field at compile time:
    let _: &DgfHeader = &data.header;
    let _: &Vec<ColumnDef> = &data.schema;
    let _: &Vec<String> = &data.dictionary;
    let _: &Vec<u64> = &data.cell_ids_raw;
    let _: &Option<Vec<u32>> = &data.cell_index;
    let _: bool = data.is_row_level;
    let _: usize = data.data_count;
    let _: &Vec<(String, ColumnData)> = &data.static_columns;
    let _: &Vec<(String, ColumnData)> = &data.temporal_columns;
    let _: Arc<UInt64Array> = data.prebuilt_cell_ids.clone();
    let _: &Vec<Arc<dyn Array>> = &data.prebuilt_static;
}

/// Verify cell_ids_raw is Vec<u64> and can hold DG cell values.
#[test]
fn cell_ids_raw_field_is_vec_u64() {
    let mut data = make_empty_dgf_data();
    data.cell_ids_raw = vec![1u64, 42u64, u64::MAX];
    let _: &Vec<u64> = &data.cell_ids_raw;
    assert_eq!(data.cell_ids_raw.len(), 3);
    assert_eq!(data.cell_ids_raw[0], 1u64);
    assert_eq!(data.cell_ids_raw[1], 42u64);
    assert_eq!(data.cell_ids_raw[2], u64::MAX);
}

/// Verify prebuilt_cell_ids is Arc<UInt64Array>.
#[test]
fn prebuilt_cell_ids_field_is_arc_uint64array() {
    let arr = Arc::new(UInt64Array::from(vec![10u64, 20u64, 30u64]));
    let mut data = make_empty_dgf_data();
    data.prebuilt_cell_ids = arr.clone();
    // Arc clone shares the allocation — verify it's still UInt64
    let cloned = data.prebuilt_cell_ids.clone();
    assert_eq!(cloned.data_type(), &DataType::UInt64);
    assert_eq!(cloned.len(), 3);
    assert_eq!(cloned.value(0), 10u64);
}

/// Verify prebuilt_static is Vec<Arc<dyn Array>>.
#[test]
fn prebuilt_static_field_is_vec_arc_array() {
    let col: Arc<dyn Array> = Arc::new(Float32Array::from(vec![1.0f32, 2.0f32]));
    let mut data = make_empty_dgf_data();
    data.prebuilt_static = vec![col];
    assert_eq!(data.prebuilt_static.len(), 1);
    assert_eq!(data.prebuilt_static[0].len(), 2);
    assert_eq!(data.prebuilt_static[0].data_type(), &DataType::Float32);
}

/// is_row_level defaults to false for a manually constructed DgfData.
#[test]
fn is_row_level_defaults_false() {
    let data = make_empty_dgf_data();
    assert!(!data.is_row_level, "is_row_level should default to false");
}

// ─────────────────────────────────────────────────────────────────
//  Section 3 — Base File Reading (stubs fail in red phase)
// ─────────────────────────────────────────────────────────────────

/// read_dgf_base decodes a valid SHD3 buffer and returns correct metadata.
#[test]
fn read_dgf_base_returns_decoded_data() {
    let buf = build_dgf_base(&[1u64, 2u64, 3u64], vec![]);
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
    assert_eq!(data.prebuilt_cell_ids.len(), 3);
    assert!(!data.is_row_level);
}

/// read_dgf_base_projected decodes base file with column projection.
#[test]
fn read_dgf_base_projected_returns_decoded_data() {
    let buf = build_dgf_base(&[1u64, 2u64], vec![]);
    let proj = vec!["signal".to_string()];
    let data = read_dgf_base_projected(&buf, &proj).unwrap();
    assert_eq!(data.data_count, 2);
    assert_eq!(data.prebuilt_cell_ids.len(), 2);
}

/// Invalid magic should be rejected with Err, not a panic.
#[test]
fn read_dgf_base_invalid_magic_returns_error() {
    let buf = vec![0xDEu8, 0xAD, 0xBE, 0xEF, 0, 0, 0, 0, 0, 0, 0, 0];
    let result = read_dgf_base(&buf);
    assert!(result.is_err(), "Invalid magic bytes should return Err");
}

/// data_count must reflect cell count.
#[test]
fn data_count_reflects_cell_count() {
    let buf = build_dgf_base(&[10u64, 20u64, 30u64], vec![]);
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
}

/// build_dgf_base produces SHD3 magic; read_dgf_base accepts it.
#[test]
fn read_dgf_base_accepts_shd3_magic() {
    let buf = build_dgf_base(&[1u64, 2u64, 3u64], vec![]);
    assert_eq!(&buf[0..4], b"SHD3", "Encoder must produce SHD3 magic");
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 3);
}

/// Gzip-compressed SHD3 should be transparently decompressed.
#[test]
fn read_dgf_base_accepts_gzipped_input() {
    use std::io::Write;
    let raw = build_dgf_base(&[1u64, 2u64], vec![
        ("val", Arc::new(Float32Array::from(vec![0.1f32, 0.2f32])) as Arc<dyn Array>),
    ]);
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&raw).unwrap();
    let compressed = encoder.finish().unwrap();
    // Verify it is gzip-encoded
    assert_eq!(compressed[0], 0x1f);
    assert_eq!(compressed[1], 0x8b);
    // Should decompress transparently
    let data = read_dgf_base(&compressed).unwrap();
    assert_eq!(data.data_count, 2);
}

/// Empty projection must still populate cell_ids; schema cols are empty.
#[test]
fn dg_cell_id_force_included_in_projection() {
    let buf = build_dgf_base(&[5u64, 6u64], vec![
        ("alpha", Arc::new(Float32Array::from(vec![1.0f32, 2.0f32])) as Arc<dyn Array>),
    ]);
    // Empty projection — _dg_cell_id must be force-included
    let data = read_dgf_base_projected(&buf, &[]).unwrap();
    assert_eq!(data.cell_ids_raw.len(), 2);
    assert_eq!(data.schema.len(), 0);
}

/// _dg_cell_id must not appear in the attribute schema.
#[test]
fn dg_cell_id_excluded_from_attribute_columns() {
    let buf = build_dgf_base(&[1u64, 2u64], vec![
        ("metric", Arc::new(Float32Array::from(vec![0.1f32, 0.2f32])) as Arc<dyn Array>),
    ]);
    let data = read_dgf_base(&buf).unwrap();
    let has_cell_id = data.schema.iter().any(|col| col.name == "_dg_cell_id");
    assert!(!has_cell_id, "_dg_cell_id must not appear in schema");
    assert_eq!(data.schema.len(), 1);
}

/// Absent projected column should be null-filled (not an error).
#[test]
fn missing_column_null_fill() {
    let buf = build_dgf_base(&[1u64], vec![
        ("alpha", Arc::new(Float32Array::from(vec![1.0f32])) as Arc<dyn Array>),
    ]);
    let proj = vec!["alpha".to_string(), "missing_col".to_string()];
    let data = read_dgf_base_projected(&buf, &proj).unwrap();
    // "alpha" present; "missing_col" null-filled — both in prebuilt_static
    assert_eq!(data.data_count, 1);
    assert_eq!(data.prebuilt_static.len(), 2);
    assert!(data.prebuilt_static[1].is_null(0));
}

/// prebuilt_static.len() should match schema.len().
#[test]
fn static_prebuilt_arrays_match_column_count() {
    let buf = build_dgf_base(&[1u64, 2u64], vec![
        ("a", Arc::new(Float32Array::from(vec![1.0f32, 2.0f32])) as Arc<dyn Array>),
        ("b", Arc::new(Float32Array::from(vec![3.0f32, 4.0f32])) as Arc<dyn Array>),
    ]);
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.prebuilt_static.len(), data.schema.len());
    assert_eq!(data.prebuilt_static.len(), 2);
}

/// Verify that the helper build_dgf_shard produces valid SHD3 output.
/// This does NOT call any todo!() stubs — only the already-implemented encoder.
#[test]
fn build_dgf_shard_produces_shd3() {
    let buf = build_dgf_shard(
        &[1u64, 2u64],
        vec![("signal", Arc::new(Float32Array::from(vec![1.0f32, 2.0f32, 3.0f32, 4.0f32])) as Arc<dyn Array>)],
        2,
    );
    assert_eq!(&buf[0..4], b"SHD3");
}
