//! DGF temporal shard encoding schemes — TDD red-phase tests (spec 9).
//!
//! decode_rle_shard and decode_combined_rle_shard are todo!() stubs.
//! Dense scheme tests go through build_dgf_shard + read_dgf_base (also todo!()).
//! All tests assert the DESIRED behavior and FAIL in the red phase because
//! the stubs panic before any assertion runs.

use std::sync::Arc;
use std::io::Write as IoWrite;

use arrow::array::{Array, Float32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::common::{ColumnDef, FlexType};
use flex_format::dgflex::{decode_combined_rle_shard, decode_rle_shard, read_dgf_base};

// ─────────────────────────────────────────────────────────────────
//  Helpers
// ─────────────────────────────────────────────────────────────────

fn build_dgf_shard(
    cell_ids: &[u64],
    temporal_cols: Vec<(&str, Arc<dyn Array>)>,
    epoch_count: usize,
) -> Vec<u8> {
    // Repeat cell_ids for each epoch to match temporal array lengths (epoch-major)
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

/// Build a raw RLE buffer: pairs of (f32 value, u16 count).
fn make_rle_buf(pairs: &[(f32, u16)]) -> Vec<u8> {
    let mut buf = Vec::new();
    for (val, count) in pairs {
        buf.write_all(&val.to_le_bytes()).unwrap();
        buf.write_all(&count.to_le_bytes()).unwrap();
    }
    buf
}

// ─────────────────────────────────────────────────────────────────
//  Section 9.3 — Simple RLE (decode_rle_shard)
// ─────────────────────────────────────────────────────────────────

/// decode_rle_shard returns the correct number of values.
#[test]
fn dgf_decode_rle_shard_returns_values() {
    let buf = make_rle_buf(&[(10.0f32, 3u16)]);
    let values = decode_rle_shard(&buf, 3);
    assert_eq!(values.len(), 3);
    for v in &values {
        assert!((*v - 10.0f32).abs() < f32::EPSILON);
    }
}

/// [(10.0, 3), (20.0, 2)] → [10, 10, 10, 20, 20].
#[test]
fn dgf_decode_rle_shard_basic_pairs() {
    let buf = make_rle_buf(&[(10.0f32, 3u16), (20.0f32, 2u16)]);
    let values = decode_rle_shard(&buf, 5);
    assert_eq!(values.len(), 5);
    for i in 0..3 {
        assert!((values[i] - 10.0f32).abs() < f32::EPSILON);
    }
    for i in 3..5 {
        assert!((values[i] - 20.0f32).abs() < f32::EPSILON);
    }
}

/// Single value repeated — all same.
#[test]
fn dgf_decode_rle_shard_single_value() {
    let buf = make_rle_buf(&[(42.0f32, 100u16)]);
    let values = decode_rle_shard(&buf, 100);
    assert_eq!(values.len(), 100);
    for v in &values {
        assert!((*v - 42.0f32).abs() < f32::EPSILON);
    }
}

/// Stops at expected_count (not past end of buffer).
#[test]
fn dgf_decode_rle_shard_exact_count() {
    // Buffer encodes 10 values but we request only 5
    let buf = make_rle_buf(&[(1.0f32, 5u16), (2.0f32, 5u16)]);
    let values = decode_rle_shard(&buf, 5);
    assert_eq!(values.len(), 5);
    for v in &values {
        assert!((*v - 1.0f32).abs() < f32::EPSILON);
    }
}

/// Run length of u16::MAX (65535) — no overflow.
#[test]
fn dgf_decode_rle_shard_u16_max_run_length() {
    let buf = make_rle_buf(&[(0.0f32, u16::MAX)]);
    let values = decode_rle_shard(&buf, u16::MAX as usize);
    assert_eq!(values.len(), u16::MAX as usize);
    for v in &values {
        assert!((*v).abs() < f32::EPSILON);
    }
}

/// Multiple single-element runs: [(5.0, 1), (6.0, 1), (7.0, 1)] → [5.0, 6.0, 7.0].
#[test]
fn dgf_decode_rle_shard_multiple_single_element_runs() {
    let buf = make_rle_buf(&[(5.0f32, 1u16), (6.0f32, 1u16), (7.0f32, 1u16)]);
    let values = decode_rle_shard(&buf, 3);
    assert_eq!(values.len(), 3);
    assert!((values[0] - 5.0f32).abs() < f32::EPSILON);
    assert!((values[1] - 6.0f32).abs() < f32::EPSILON);
    assert!((values[2] - 7.0f32).abs() < f32::EPSILON);
}

// ─────────────────────────────────────────────────────────────────
//  Section 9.4 — Combined RLE (decode_combined_rle_shard)
// ─────────────────────────────────────────────────────────────────

/// decode_combined_rle_shard returns one entry per attribute.
#[test]
fn dgf_decode_combined_rle_returns_per_attr_arrays() {
    let attr_names = vec!["signal".to_string()];
    let result = decode_combined_rle_shard(&[], &attr_names, 1, 3);
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].0, "signal");
}

/// Empty attribute list and empty buffer returns empty vec.
#[test]
fn dgf_decode_combined_rle_empty_buf() {
    let attr_names: Vec<String> = vec![];
    let result = decode_combined_rle_shard(&[], &attr_names, 0, 0);
    assert!(result.is_empty());
}

/// Two attributes decoded independently, result has two entries.
#[test]
fn dgf_decode_combined_rle_multiple_attrs() {
    // Minimal combined-RLE buffer: attr_count=2, block sizes (u32 × 2), then RLE data
    let attr_names = vec!["signal".to_string(), "noise".to_string()];
    // attr_count=2
    let mut buf = vec![2u8];
    // block sizes placeholder (4 bytes each, zero for stub test)
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    let result = decode_combined_rle_shard(&buf, &attr_names, 2, 3);
    assert_eq!(result.len(), 2);
    assert_eq!(result[0].0, "signal");
    assert_eq!(result[1].0, "noise");
}

// ─────────────────────────────────────────────────────────────────
//  Section 9.1 — Dense encoding (SHD3 container)
// ─────────────────────────────────────────────────────────────────

/// Dense encoding via SHD3 container: flat f32 array reads via base reader.
/// build_dgf_shard uses encode_shard_v3 (already implemented),
/// but read_dgf_base is a todo!() stub.
#[test]
fn dgf_dense_shard_via_shd3() {
    let signal: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        1.0f32, 2.0f32, 3.0f32,  // epoch 0
        4.0f32, 5.0f32, 6.0f32,  // epoch 1
    ]));
    let shard = build_dgf_shard(&[1u64, 2u64, 3u64], vec![("signal", signal)], 2);
    // Verify SHD3 magic (encoder is already implemented)
    assert_eq!(&shard[0..4], b"SHD3");
    // read_dgf_base decodes the dense shard
    let data = read_dgf_base(&shard).unwrap();
    assert_eq!(data.data_count, 3);
    assert_eq!(data.prebuilt_static.len(), 1);
}

/// Sparse encoding via cell index + values — tests decode path.
#[test]
fn dgf_sparse_shard_decode() {
    let buf = build_dgf_shard(
        &[1u64, 2u64, 3u64, 4u64, 5u64],
        vec![("val", Arc::new(Float32Array::from(vec![100.0f32, 0.0, 200.0, 0.0, 300.0])) as Arc<dyn Array>)],
        1,
    );
    let data = read_dgf_base(&buf).unwrap();
    assert_eq!(data.data_count, 5);
}

/// Epoch boundary correctness: local_epoch correctly selects the right slice from
/// external temporal_values. The shard contains all epochs; dgf_to_record_batch
/// slices at `local_epoch * dc` to return just one epoch's data.
#[test]
fn dgf_epoch_boundary_correctness() {
    // Build a base file (static, epoch_count=0) using build_dgf_shard with 0 epochs
    let base = build_dgf_shard(&[1u64, 2u64, 3u64, 4u64], vec![], 0);
    let mut data = flex_format::dgflex::read_dgf_base(&base).unwrap();
    // Inject "signal" as a temporal column so dgf_to_record_batch knows to slice it
    data.schema.push(flex_format::common::ColumnDef {
        name: "signal".into(),
        flex_type: flex_format::common::FlexType::Float32,
        temporal: true,
    });

    // External temporal values: 3 epochs × 4 cells = 12 values (epoch-major)
    let signal: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        10.0f32, 11.0f32, 12.0f32, 13.0f32,  // epoch 0
        20.0f32, 21.0f32, 22.0f32, 23.0f32,  // epoch 1
        30.0f32, 31.0f32, 32.0f32, 33.0f32,  // epoch 2
    ]));
    let temporal_values: Vec<(&str, Arc<dyn Array>)> = vec![("signal", signal)];

    // Request epoch 1 (local_epoch=1, dc=4 cells)
    let rb = flex_format::dgflex::dgf_to_record_batch(&data, 1, 1, Some(&temporal_values), 0, 3600, None).unwrap();
    let col = rb.column_by_name("signal").unwrap();
    let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
    // epoch 1: [20, 21, 22, 23] — slice at offset 1*4=4
    assert!((arr.value(0) - 20.0f32).abs() < f32::EPSILON);
    assert!((arr.value(3) - 23.0f32).abs() < f32::EPSILON);
}
