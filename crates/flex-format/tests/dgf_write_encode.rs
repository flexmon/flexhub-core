//! DGF write/encode tests — TDD red-phase (spec 10).
//!
//! encode_shard_v3 and encode_shard_v3_with_bloom are already implemented,
//! so tests that only call those functions PASS normally.
//! Tests that also call read_dgf_base (todo!()) use #[should_panic].

use std::sync::Arc;

use arrow::array::{Array, Float32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::encode_shard_v3::{encode_shard_v3, encode_shard_v3_with_bloom};

// ─────────────────────────────────────────────────────────────────
//  Helpers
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
    encode_shard_v3(&batch, 0, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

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
    encode_shard_v3(&batch, epoch_count as u32, cell_ids.len() as u32)
        .unwrap()
        .to_vec()
}

// ─────────────────────────────────────────────────────────────────
//  Section 10 — Encoding (already-implemented encoder)
// ─────────────────────────────────────────────────────────────────

/// encode_shard_v3 produces valid SHD3 output for DGF data.
/// This test PASSES because encode_shard_v3 is already implemented.
#[test]
fn dgf_encode_shard_v3_produces_valid_shd3() {
    let buf = build_dgf_base(
        &[1u64, 2u64, 3u64],
        vec![
            ("value", Arc::new(Float32Array::from(vec![1.0f32, 2.0f32, 3.0f32])) as Arc<dyn Array>),
        ],
    );
    // SHD3 magic bytes
    assert_eq!(&buf[0..4], b"SHD3", "Encoder must produce SHD3 magic");
    // Must be non-trivially sized
    assert!(buf.len() > 8);
}

/// Encoded shard JSON header contains "_dg_cell_id".
/// This test PASSES because encode_shard_v3 is already implemented.
#[test]
fn dgf_encode_shard_v3_with_dg_cell_id() {
    let buf = build_dgf_shard(&[10u64, 20u64], vec![], 1);
    assert_eq!(&buf[0..4], b"SHD3");
    // Read JSON length from bytes 4–7
    let json_len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    let json_str = std::str::from_utf8(&buf[8..8 + json_len])
        .expect("SHD3 JSON header must be valid UTF-8");
    assert!(
        json_str.contains("_dg_cell_id"),
        "SHD3 JSON schema must contain '_dg_cell_id', got: {}",
        json_str
    );
}

/// encode_shard_v3_with_bloom works for DGF batches.
/// This test PASSES because encode_shard_v3_with_bloom is already implemented.
#[test]
fn dgf_bloom_filter_embedding() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        Field::new("signal", DataType::Float32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![1u64, 2u64])) as Arc<dyn Array>,
            Arc::new(Float32Array::from(vec![1.0f32, 2.0f32])) as Arc<dyn Array>,
        ],
    )
    .unwrap();

    let bloom_bytes = &[0u8; 100]; // dummy bloom filter bytes
    let result = encode_shard_v3_with_bloom(&batch, 0, 2, bloom_bytes, 0.01);
    assert!(result.is_ok(), "encode_shard_v3_with_bloom must succeed for DGF batch");
    let buf = result.unwrap();
    assert_eq!(&buf[0..4], b"SHD3", "Result must be SHD3 format");
}

/// encode_shard_v3 is format-agnostic — DGF needs no special encoder.
/// This test PASSES (no DGF-specific encoder needed).
#[test]
fn dgf_no_format_specific_encoder_needed() {
    // Build a batch with _dg_cell_id and multiple column types
    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        Field::new("float_col", DataType::Float32, true),
        Field::new("int_col", DataType::Int32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![1u64, 2u64, 3u64])) as Arc<dyn Array>,
            Arc::new(Float32Array::from(vec![1.0f32, 2.0f32, 3.0f32])) as Arc<dyn Array>,
            Arc::new(arrow::array::Int32Array::from(vec![10i32, 20i32, 30i32])) as Arc<dyn Array>,
        ],
    )
    .unwrap();

    let result = encode_shard_v3(&batch, 0, 3);
    assert!(result.is_ok(), "encode_shard_v3 must work for DGF batches");
    let buf = result.unwrap();
    assert_eq!(&buf[0..4], b"SHD3");
}

/// Multi-epoch DGF shard: epoch_count > 1 is accepted by encoder.
/// Tests the transposer pattern for DGF — PASSES (encoder is implemented).
#[test]
fn dgf_multi_epoch_shard_encodes_correctly() {
    // 3 cells × 2 epochs = 6 rows
    let signal: Arc<dyn Array> = Arc::new(Float32Array::from(vec![
        1.0f32, 2.0f32, 3.0f32,  // epoch 0
        4.0f32, 5.0f32, 6.0f32,  // epoch 1
    ]));
    let buf = build_dgf_shard(&[10u64, 20u64, 30u64], vec![("signal", signal)], 2);
    assert_eq!(&buf[0..4], b"SHD3");

    // Verify JSON header encodes epoch_count and entity_count
    let json_len = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    let json_str = std::str::from_utf8(&buf[8..8 + json_len]).unwrap();
    // Should include epoch_count and entity_count fields
    assert!(json_str.contains("epoch_count") || json_str.contains("epochs"),
        "SHD3 header should contain epoch info: {}", json_str);
}

/// SHD3 shard for DGF can be decoded back to a RecordBatch using the MFB decoder
/// (which is the shared SHD3 reader). Tests encode → decode round-trip.
/// Both encode_shard_v3 and decode_mfb_to_batch are already implemented.
#[test]
fn dgf_shd3_encode_decode_roundtrip_via_mfb_reader() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        Field::new("score", DataType::Float32, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![100u64, 200u64])) as Arc<dyn Array>,
            Arc::new(Float32Array::from(vec![9.5f32, 8.0f32])) as Arc<dyn Array>,
        ],
    )
    .unwrap();

    let encoded = encode_shard_v3(&batch, 0, 2).unwrap();
    // decode_mfb_to_batch is the shared SHD3 reader — format-agnostic
    let decoded = flex_format::encode::decode_mfb_to_batch(&encoded).unwrap();

    assert_eq!(decoded.num_rows(), 2);
    assert_eq!(decoded.num_columns(), 2);
}
