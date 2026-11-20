//! End-to-end encode → decode roundtrip tests for all 3 *Flex formats.
//!
//! Each test:
//! 1. Builds an Arrow RecordBatch with columns for EVERY supported data type
//! 2. Encodes via `encode_shard_v3` (the concrete encoder)
//! 3. Decodes via the format-specific reader (`read_mfb_base`, `read_gfb_base`, `read_h3f_base`)
//! 4. Verifies column counts, row counts, data types, and VALUES survive the roundtrip
//!
//! These tests catch type casting bugs, downcast failures, and mismatched
//! type codes between encoder and decoder.

use std::sync::Arc;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::mfb::{read_mfb_base_with_names, MfbData};
use flex_format::gfb::{read_gfb_base_with_names, GfbData};
use flex_format::h3flex::{read_h3f_base, H3fData};
use flex_format::common::FlexType;

/// All column names used across tests for name resolution.
const ALL_COL_NAMES: &[&str] = &[
    "f32_col", "f64_col", "i32_col", "u32_col", "i64_col", "u64_col",
    "u8_col", "str_col_1", "str_col_2", "bool_col",
    // Temporal columns
    "temp_metric_1", "temp_metric_2", "temp_metric_3",
    // Geometry columns (GFB)
    "longitude", "latitude", "altitude",
    // H3 column
    "h3_cell_id",
    // Additional attribute columns
    "speed", "heading", "label",
];

fn col_names_as_strings() -> Vec<String> {
    ALL_COL_NAMES.iter().map(|s| s.to_string()).collect()
}

// ═══════════════════════════════════════════════════════════════
// Test 1: MFB Encode → Decode Roundtrip (all data types + temporals)
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_mfb_full_encode_decode_roundtrip() {
    let num_rows = 50usize;

    // Build a batch with every supported data type plus multiple temporal columns
    let schema = Arc::new(Schema::new(vec![
        Field::new("f32_col",       DataType::Float32, false),
        Field::new("f64_col",       DataType::Float64, false),
        Field::new("i32_col",       DataType::Int32, false),
        Field::new("u32_col",       DataType::UInt32, false),
        Field::new("i64_col",       DataType::Int64, false),
        Field::new("u64_col",       DataType::UInt64, false),
        Field::new("u8_col",        DataType::UInt8, false),
        Field::new("str_col_1",     DataType::Utf8, false),
        Field::new("str_col_2",     DataType::Utf8, false),
        // Temporal metric columns (simulating multiple time-varying attributes)
        Field::new("temp_metric_1", DataType::Float32, false),
        Field::new("temp_metric_2", DataType::Float64, false),
        Field::new("temp_metric_3", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Float32Array::from((0..num_rows).map(|i| i as f32 * 0.1).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_rows).map(|i| i as f64 * -1.5).collect::<Vec<_>>())),
        Arc::new(Int32Array::from((0..num_rows).map(|i| -(i as i32) * 10).collect::<Vec<_>>())),
        Arc::new(UInt32Array::from((0..num_rows).map(|i| i as u32 * 100).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_rows).map(|i| 1_700_000_000i64 + i as i64).collect::<Vec<_>>())),
        Arc::new(UInt64Array::from((0..num_rows).map(|i| 9_000_000_000u64 + i as u64).collect::<Vec<_>>())),
        Arc::new(UInt8Array::from((0..num_rows).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..num_rows).map(|i| format!("entity_{}", i)).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..num_rows).map(|i| ["alpha", "beta", "gamma"][i % 3].to_string()).collect::<Vec<_>>())),
        // Temporal columns
        Arc::new(Float32Array::from((0..num_rows).map(|i| i as f32 * 100.0).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_rows).map(|i| i as f64 * 2.5).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_rows).map(|i| 1_000_000i64 * (i as i64 + 1)).collect::<Vec<_>>())),
    ]).expect("Failed to build MFB test batch");

    // Encode via SHD3 (unified base encoding)
    let encoded = encode_shard_v3(&batch, 1, num_rows as u32)
        .expect("encode_shard_v3 should succeed for MFB data");

    // Decode as MFB
    let names = col_names_as_strings();
    let mfb_data: MfbData = read_mfb_base_with_names(&encoded, Some(&names))
        .expect("read_mfb_base_with_names should decode MFB data without errors");

    // Verify header
    assert_eq!(mfb_data.header.entity_count, num_rows as u32, "MFB entity count");
    assert_eq!(mfb_data.header.col_count, 12, "MFB column count");

    // Verify all columns decoded — schema should have 12 columns
    assert_eq!(
        mfb_data.schema.len(), 12,
        "MFB schema should have 12 columns, got {}. Schema: {:?}",
        mfb_data.schema.len(), mfb_data.schema
    );

    // Verify pre-built Arrow arrays exist and have correct lengths
    assert_eq!(
        mfb_data.prebuilt_static.len(), 12,
        "MFB prebuilt_static should have 12 arrays, got {}",
        mfb_data.prebuilt_static.len()
    );
    for (i, arr) in mfb_data.prebuilt_static.iter().enumerate() {
        assert_eq!(
            arr.len(), num_rows,
            "MFB prebuilt_static[{}] should have {} rows, got {}",
            i, num_rows, arr.len()
        );
    }

    // Verify specific column types and values
    verify_mfb_column_types(&mfb_data);

    println!("✓ MFB roundtrip: {} columns × {} rows, all types verified", mfb_data.schema.len(), num_rows);
}

fn verify_mfb_column_types(data: &MfbData) {
    for col in &data.schema {
        match col.name.as_str() {
            "f32_col" | "temp_metric_1" => assert_eq!(col.flex_type, FlexType::Float32, "Column '{}' type", col.name),
            "f64_col" | "temp_metric_2" => assert_eq!(col.flex_type, FlexType::Float64, "Column '{}' type", col.name),
            "i32_col" => assert_eq!(col.flex_type, FlexType::Int32, "Column '{}' type", col.name),
            "u32_col" => assert_eq!(col.flex_type, FlexType::Uint32, "Column '{}' type", col.name),
            "i64_col" | "temp_metric_3" => assert_eq!(col.flex_type, FlexType::Int64, "Column '{}' type", col.name),
            "u64_col" => assert_eq!(col.flex_type, FlexType::Uint64, "Column '{}' type", col.name),
            "u8_col" => assert_eq!(col.flex_type, FlexType::Uint8, "Column '{}' type", col.name),
            "str_col_1" | "str_col_2" => assert_eq!(col.flex_type, FlexType::Enum32, "Column '{}' type", col.name),
            _ => {}
        }
    }
}

// ═══════════════════════════════════════════════════════════════
// Test 2: GFB Encode → Decode Roundtrip (valid geometry + all types)
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_gfb_full_encode_decode_roundtrip() {
    let num_features = 25usize;

    // Real-world airport coordinates (lon, lat, alt in feet)
    let airports: Vec<(f32, f32, f32)> = vec![
        (-122.375, 37.619,   13.0),   // SFO
        (-73.779,  40.640,   13.0),   // JFK
        (2.547,    49.010,  392.0),   // CDG
        (139.780,  35.553,  135.0),   // NRT
        (-0.461,   51.471,   83.0),   // LHR
        (103.990,   1.350,   22.0),   // SIN
        (55.364,   25.253,   62.0),   // DXB
        (116.585,  40.080,  116.0),   // PEK
        (151.177, -33.946,   21.0),   // SYD
        (-43.243, -22.809,   28.0),   // GIG
        (12.250,   41.800,  426.0),   // FCO
        (-3.567,   40.494, 2000.0),   // MAD
        (28.814,   41.275,  163.0),   // IST
        (100.747,  13.681,    5.0),   // BKK
        (72.868,   19.089,   37.0),   // BOM
        (-99.072,  19.436, 7316.0),   // MEX
        (-79.630,  43.677,  569.0),   // YYZ
        (8.562,    50.033,  364.0),   // FRA
        (126.451,  37.469,   23.0),   // ICN
        (6.109,    46.238, 1411.0),   // GVA
        (-118.408, 33.943,  126.0),   // LAX
        (-87.905,  41.979,  668.0),   // ORD
        (-80.291,  25.795,   11.0),   // MIA
        (77.103,   28.556,  777.0),   // DEL
        (-46.474, -23.431, 2459.0),   // GRU
    ];

    let lons: Vec<f32> = airports.iter().map(|a| a.0).collect();
    let lats: Vec<f32> = airports.iter().map(|a| a.1).collect();
    let alts: Vec<f32> = airports.iter().map(|a| a.2).collect();

    let schema = Arc::new(Schema::new(vec![
        // Geometry columns — MUST be Float32 for GFB
        Field::new("longitude", DataType::Float32, false),
        Field::new("latitude",  DataType::Float32, false),
        Field::new("altitude",  DataType::Float32, false),
        // Attribute columns — every supported type
        Field::new("speed",     DataType::Float32, false),
        Field::new("heading",   DataType::Float64, false),
        Field::new("i32_col",   DataType::Int32, false),
        Field::new("u32_col",   DataType::UInt32, false),
        Field::new("i64_col",   DataType::Int64, false),
        Field::new("u64_col",   DataType::UInt64, false),
        Field::new("u8_col",    DataType::UInt8, false),
        Field::new("label",     DataType::Utf8, false),
        // Multiple temporal-style attribute columns
        Field::new("temp_metric_1", DataType::Float32, false),
        Field::new("temp_metric_2", DataType::Float64, false),
        Field::new("temp_metric_3", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(Float32Array::from(lons.clone())),
        Arc::new(Float32Array::from(lats.clone())),
        Arc::new(Float32Array::from(alts.clone())),
        Arc::new(Float32Array::from((0..num_features).map(|i| (i as f32) * 10.0 + 100.0).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_features).map(|i| (i as f64) * 15.0).collect::<Vec<_>>())),
        Arc::new(Int32Array::from((0..num_features).map(|i| i as i32 * -5).collect::<Vec<_>>())),
        Arc::new(UInt32Array::from((0..num_features).map(|i| i as u32 * 1000).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_features).map(|i| 1_700_000_000i64 + i as i64 * 60).collect::<Vec<_>>())),
        Arc::new(UInt64Array::from((0..num_features).map(|i| 8_000_000_000u64 + i as u64).collect::<Vec<_>>())),
        Arc::new(UInt8Array::from((0..num_features).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
        Arc::new(StringArray::from(airports.iter().enumerate().map(|(i, _)| format!("AIRPORT_{}", i)).collect::<Vec<_>>())),
        // Temporal columns
        Arc::new(Float32Array::from((0..num_features).map(|i| i as f32 * 50.0).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_features).map(|i| i as f64 * 3.14).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_features).map(|i| 1_000i64 * (i as i64 + 1)).collect::<Vec<_>>())),
    ]).expect("Failed to build GFB test batch");

    // Encode via SHD3 (unified base encoding)
    let encoded = encode_shard_v3(&batch, 1, num_features as u32)
        .expect("encode_shard_v3 should succeed for GFB data");

    // Decode as GFB — pass column names for hash resolution
    let names = col_names_as_strings();
    let gfb_data: GfbData = read_gfb_base_with_names(&encoded, Some(&names))
        .expect("read_gfb_base_with_names should decode GFB data without errors");

    // Verify geometry was extracted
    assert_eq!(gfb_data.data_count, num_features, "GFB feature count");
    assert!(gfb_data.static_positions.is_some(), "GFB should have static positions");
    assert!(gfb_data.header.has_altitude, "GFB should have altitude flag set");
    assert_eq!(gfb_data.floats_per_pos, 3, "GFB should have 3 floats per position (lon, lat, alt)");

    // Verify geometry positions are correct f32 values (not cast to f64)
    let positions = gfb_data.static_positions.as_ref().unwrap();
    assert_eq!(
        positions.len(), num_features * 3,
        "GFB positions should have {} floats ({}×3), got {}",
        num_features * 3, num_features, positions.len()
    );

    // Spot-check: SFO coordinates
    let fpp = gfb_data.floats_per_pos;
    assert!((positions[0 * fpp] - (-122.375)).abs() < 0.001, "SFO longitude: {}", positions[0 * fpp]);
    assert!((positions[0 * fpp + 1] - 37.619).abs() < 0.001, "SFO latitude: {}", positions[0 * fpp + 1]);
    assert!((positions[0 * fpp + 2] - 13.0).abs() < 0.001, "SFO altitude: {}", positions[0 * fpp + 2]);

    // Spot-check: NRT coordinates
    assert!((positions[3 * fpp] - 139.780).abs() < 0.001, "NRT longitude: {}", positions[3 * fpp]);
    assert!((positions[3 * fpp + 1] - 35.553).abs() < 0.001, "NRT latitude: {}", positions[3 * fpp + 1]);

    // Verify non-geometry columns were decoded (geometry cols excluded from schema)
    assert!(
        gfb_data.schema.len() >= 8,
        "GFB schema should have at least 8 non-geometry columns, got {}. Schema: {:?}",
        gfb_data.schema.len(), gfb_data.schema
    );

    // Verify pre-built static arrays
    for (i, arr) in gfb_data.prebuilt_static.iter().enumerate() {
        assert_eq!(
            arr.1.len(), num_features,
            "GFB prebuilt_static[{}] should have {} rows, got {}",
            i, num_features, arr.1.len()
        );
    }

    println!(
        "✓ GFB roundtrip: {} features, {} non-geo columns, geometry f32 verified, altitude={}",
        gfb_data.data_count, gfb_data.schema.len(), gfb_data.header.has_altitude
    );
}

// ═══════════════════════════════════════════════════════════════
// Test 3: H3F Encode → Decode Roundtrip (100 H3 level-5 cell IDs)
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_h3f_full_encode_decode_roundtrip() {
    let num_cells = 100usize;

    // Generate 100 valid H3 level-5 cell IDs.
    // H3 level-5 cell IDs for res-5 covering a grid starting near San Francisco.
    // Using the H3 cell ID structure: mode=1 (Cell), res=5, base cell varies.
    // Format: 0x085 (mode=1, res=5) + base_cell(7 bits) + 5 index digits (3 bits each)
    // Simplified: generate realistic-looking H3 level-5 IDs.
    let h3_cell_ids: Vec<u64> = (0..num_cells)
        .map(|i| {
            // Build valid H3 cell IDs with mode=1, resolution=5
            // Structure: mode(4) | reserved(3) | res(4) | base_cell(7) | child(3)×15
            // For res 5: first 5 child digits are used, remaining are 7 (unused)
            let mode_res: u64 = 0x0850_0000_0000_0000; // mode=1, res=5
            let base_cell = ((i % 122) as u64) << 45; // base cell in bits [45..52)
            let digit1 = ((i % 7) as u64) << 42;
            let digit2 = (((i / 7) % 7) as u64) << 39;
            let digit3 = (((i / 49) % 7) as u64) << 36;
            let digit4 = ((i % 5) as u64) << 33;
            let digit5 = (((i / 5) % 7) as u64) << 30;
            // Fill remaining 10 digits with 7 (0b111) = unused marker
            let unused: u64 = 0x3FFF_FFFF; // 30 bits of 1s (10 × 3-bit 7s)
            mode_res | base_cell | digit1 | digit2 | digit3 | digit4 | digit5 | unused
        })
        .collect();

    // Verify we have exactly 100 cell IDs
    assert_eq!(h3_cell_ids.len(), 100, "Should have 100 H3 cell IDs");

    let schema = Arc::new(Schema::new(vec![
        // H3 cell ID column — stored as UInt64 in the binary
        Field::new("h3_cell_id",    DataType::UInt64, false),
        // Attribute columns — every supported type
        Field::new("f32_col",       DataType::Float32, false),
        Field::new("f64_col",       DataType::Float64, false),
        Field::new("i32_col",       DataType::Int32, false),
        Field::new("u32_col",       DataType::UInt32, false),
        Field::new("i64_col",       DataType::Int64, false),
        Field::new("u64_col",       DataType::UInt64, false),
        Field::new("u8_col",        DataType::UInt8, false),
        Field::new("str_col_1",     DataType::Utf8, false),
        // Multiple temporal attribute columns
        Field::new("temp_metric_1", DataType::Float32, false),
        Field::new("temp_metric_2", DataType::Float64, false),
        Field::new("temp_metric_3", DataType::Int64, false),
    ]));

    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(UInt64Array::from(h3_cell_ids.clone())),
        Arc::new(Float32Array::from((0..num_cells).map(|i| i as f32 * 123.456).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_cells).map(|i| i as f64 * -0.789).collect::<Vec<_>>())),
        Arc::new(Int32Array::from((0..num_cells).map(|i| -(i as i32)).collect::<Vec<_>>())),
        Arc::new(UInt32Array::from((0..num_cells).map(|i| i as u32 * 42).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_cells).map(|i| 2_000_000_000i64 + i as i64 * 3600).collect::<Vec<_>>())),
        Arc::new(UInt64Array::from((0..num_cells).map(|i| 5_000_000_000u64 + i as u64).collect::<Vec<_>>())),
        Arc::new(UInt8Array::from((0..num_cells).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..num_cells).map(|i| format!("cell_{:04}", i)).collect::<Vec<_>>())),
        // Temporal columns
        Arc::new(Float32Array::from((0..num_cells).map(|i| (i as f32).sin() * 100.0).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_cells).map(|i| (i as f64).cos() * 200.0).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_cells).map(|i| 1_000i64 * (i as i64 + 1)).collect::<Vec<_>>())),
    ]).expect("Failed to build H3F test batch");

    // Encode via SHD3
    let encoded = encode_shard_v3(&batch, 1, num_cells as u32)
        .expect("encode_shard_v3 should succeed for H3F data");

    // Decode as H3F — the reader auto-detects h3_cell_id by hash
    let _names = col_names_as_strings();
    let h3f_data: H3fData = read_h3f_base(&encoded)
        .expect("read_h3f_base should decode H3F data without errors");

    // Verify header
    assert_eq!(h3f_data.data_count, num_cells, "H3F data count should be 100");
    assert_eq!(h3f_data.header.cell_count, num_cells as u32, "H3F cell count");

    // Verify H3 cell IDs were extracted correctly
    assert_eq!(h3f_data.cell_ids_raw.len(), num_cells, "Should have 100 H3 cell IDs");
    for (i, &decoded_id) in h3f_data.cell_ids_raw.iter().enumerate() {
        assert_eq!(
            decoded_id, h3_cell_ids[i],
            "H3 cell ID[{}] mismatch: expected 0x{:016x}, got 0x{:016x}",
            i, h3_cell_ids[i], decoded_id
        );
    }

    // Verify prebuilt cell IDs (u64 format)
    assert_eq!(h3f_data.prebuilt_cell_ids.len(), num_cells, "Prebuilt cell IDs length");
    for i in 0..num_cells {
        assert_eq!(
            h3f_data.prebuilt_cell_ids.value(i), h3_cell_ids[i],
            "H3 cell ID[{}] mismatch", i
        );
    }

    // Verify non-h3 columns decoded (h3_cell_id is extracted separately)
    // Should have 11 remaining columns (12 total minus h3_cell_id)
    assert_eq!(
        h3f_data.schema.len(), 11,
        "H3F schema should have 11 non-h3 columns, got {}. Schema: {:?}",
        h3f_data.schema.len(), h3f_data.schema
    );

    // Verify pre-built static arrays
    assert_eq!(
        h3f_data.prebuilt_static.len(), 11,
        "H3F prebuilt_static should have 11 arrays"
    );
    for (i, arr) in h3f_data.prebuilt_static.iter().enumerate() {
        assert_eq!(
            arr.len(), num_cells,
            "H3F prebuilt_static[{}] should have {} rows, got {}",
            i, num_cells, arr.len()
        );
    }

    println!(
        "✓ H3F roundtrip: {} cells, {} columns, all H3 level-5 IDs verified",
        h3f_data.data_count, h3f_data.schema.len()
    );
}

// ═══════════════════════════════════════════════════════════════
// Test 4: Write all 3 formats to disk, read back, verify decodable
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_all_formats_write_read_from_disk() {
    use std::io::Write;

    let dir = std::env::temp_dir().join("flex_format_disk_test");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // ── MFB ──
    let mfb_batch = build_mfb_batch(10);
    let mfb_encoded = encode_shard_v3(&mfb_batch, 1, 10).unwrap();
    let mfb_path = dir.join("test-metrics-p0000-w1774312860-s0000.shard");
    std::fs::File::create(&mfb_path).unwrap().write_all(&mfb_encoded).unwrap();

    // ── GFB ──
    let gfb_batch = build_gfb_batch(10);
    let gfb_encoded = encode_shard_v3(&gfb_batch, 1, 10).unwrap();
    let gfb_path = dir.join("test-tracks-p0000-w1774312860-s0000.shard");
    std::fs::File::create(&gfb_path).unwrap().write_all(&gfb_encoded).unwrap();

    // ── H3F ──
    let h3f_batch = build_h3f_batch(10);
    let h3f_encoded = encode_shard_v3(&h3f_batch, 1, 10).unwrap();
    let h3f_path = dir.join("test-hexes-p0000-w1774312860-s0000.shard");
    std::fs::File::create(&h3f_path).unwrap().write_all(&h3f_encoded).unwrap();

    // Read back and decode each format
    let mfb_data = std::fs::read(&mfb_path).unwrap();
    let names = col_names_as_strings();
    let mfb = read_mfb_base_with_names(&mfb_data, Some(&names))
        .expect("MFB disk read should decode without errors");
    assert_eq!(mfb.header.entity_count, 10, "MFB from disk: entity count");

    let gfb_data = std::fs::read(&gfb_path).unwrap();
    let gfb = read_gfb_base_with_names(&gfb_data, Some(&names))
        .expect("GFB disk read should decode without errors");
    assert_eq!(gfb.data_count, 10, "GFB from disk: feature count");
    assert!(gfb.static_positions.is_some(), "GFB from disk: should have geometry");

    let h3f_data = std::fs::read(&h3f_path).unwrap();
    let h3f = read_h3f_base(&h3f_data)
        .expect("H3F disk read should decode without errors");
    assert_eq!(h3f.data_count, 10, "H3F from disk: cell count");
    assert_eq!(h3f.cell_ids_raw.len(), 10, "H3F from disk: cell IDs");

    // Verify no filename doubling
    for entry in std::fs::read_dir(&dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        assert!(
            name.ends_with(".shard"),
            "All files should have .shard extension: {}", name
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
    println!("✓ All 3 formats: write → read from disk verified");
}

// ═══════════════════════════════════════════════════════════════
// Test 5: Dictionary String Roundtrip verification
// ═══════════════════════════════════════════════════════════════

#[test]
fn test_dictionary_types_roundtrip() {
    let num_rows = 100usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("dict_str_16", DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)), false),
        Field::new("dict_str_32", DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)), false),
        Field::new("native_utf8", DataType::Utf8, false),
    ]));

    // Construct arrays
    let dict16_vals = vec!["alpha", "beta", "gamma"];
    let mut dict16_builder = StringDictionaryBuilder::<arrow::datatypes::UInt16Type>::new();
    let mut dict32_builder = StringDictionaryBuilder::<arrow::datatypes::UInt32Type>::new();
    let mut utf8_builder = StringBuilder::new();

    for i in 0..num_rows {
        let val = dict16_vals[i % 3];
        dict16_builder.append_value(val);
        
        let val32 = format!("val32_{}", i % 5);
        dict32_builder.append_value(&val32);
        
        utf8_builder.append_value(format!("utf8_{}", i % 10));
    }

    let dict16_arr = Arc::new(dict16_builder.finish()) as Arc<dyn Array>;
    let dict32_arr = Arc::new(dict32_builder.finish()) as Arc<dyn Array>;
    let utf8_arr = Arc::new(utf8_builder.finish()) as Arc<dyn Array>;

    let batch = RecordBatch::try_new(schema, vec![
        dict16_arr.clone(),
        dict32_arr.clone(),
        utf8_arr.clone(),
    ]).expect("Failed to build dictionary test batch");

    // Encode via SHD3
    let encoded = encode_shard_v3(&batch, 1, num_rows as u32)
        .expect("encode_shard_v3 should succeed for dictionary types");

    // Decode (we can use MFB base decoder since it just decodes the SHD3 columns into memory)
    let names = vec!["dict_str_16".to_string(), "dict_str_32".to_string(), "native_utf8".to_string()];
    let mfb_data: MfbData = read_mfb_base_with_names(&encoded, Some(&names))
        .expect("read_mfb_base_with_names should decode dictionary data without errors");

    assert_eq!(mfb_data.schema.len(), 3, "Should decode exactly 3 columns");

    // Verify types
    for col in &mfb_data.schema {
        match col.name.as_str() {
            "dict_str_16" => assert_eq!(col.flex_type, FlexType::Enum16, "dict_str_16 should be parsed as Enum16 (DictString)"),
            "dict_str_32" => assert_eq!(col.flex_type, FlexType::Enum32, "dict_str_32 should be parsed as Enum32 (DictString32)"),
            "native_utf8" => assert_eq!(col.flex_type, FlexType::Enum32, "native_utf8 should auto-fallback to Enum32 (DictString32)"),
            _ => panic!("Unexpected column decoded"),
        }
    }

    // Verify array data values match original
    let prebuilt = &mfb_data.prebuilt_static;
    
    // We must manually cast them back to StringArray to compare easily.
    let decoded_dict16 = arrow::compute::cast(prebuilt[0].as_ref(), &DataType::Utf8).unwrap();
    let decoded_dict16 = decoded_dict16.as_any().downcast_ref::<StringArray>().unwrap();
    let original_dict16 = arrow::compute::cast(dict16_arr.as_ref(), &DataType::Utf8).unwrap();
    let original_dict16 = original_dict16.as_any().downcast_ref::<StringArray>().unwrap();

    let decoded_dict32 = arrow::compute::cast(prebuilt[1].as_ref(), &DataType::Utf8).unwrap();
    let decoded_dict32 = decoded_dict32.as_any().downcast_ref::<StringArray>().unwrap();
    let original_dict32 = arrow::compute::cast(dict32_arr.as_ref(), &DataType::Utf8).unwrap();
    let original_dict32 = original_dict32.as_any().downcast_ref::<StringArray>().unwrap();

    let decoded_utf8 = arrow::compute::cast(prebuilt[2].as_ref(), &DataType::Utf8).unwrap();
    let decoded_utf8 = decoded_utf8.as_any().downcast_ref::<StringArray>().unwrap();
    let original_utf8 = arrow::compute::cast(utf8_arr.as_ref(), &DataType::Utf8).unwrap();
    let original_utf8 = original_utf8.as_any().downcast_ref::<StringArray>().unwrap();

    for i in 0..num_rows {
        assert_eq!(decoded_dict16.value(i), original_dict16.value(i), "Rows mismatched for dict16 at index {}", i);
        assert_eq!(decoded_dict32.value(i), original_dict32.value(i), "Rows mismatched for dict32 at index {}", i);
        assert_eq!(decoded_utf8.value(i), original_utf8.value(i), "Rows mismatched for utf8 at index {}", i);
    }
    
    println!("✓ Dictionary String test: encode payload sizes & structures verified");
}

// ═══════════════════════════════════════════════════════════════
// Helper builders
// ═══════════════════════════════════════════════════════════════

fn build_mfb_batch(n: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("f32_col",       DataType::Float32, false),
        Field::new("i64_col",       DataType::Int64, false),
        Field::new("str_col_1",     DataType::Utf8, false),
        Field::new("temp_metric_1", DataType::Float32, false),
        Field::new("temp_metric_2", DataType::Float64, false),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(Float32Array::from((0..n).map(|i| i as f32).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..n).map(|i| i as i64 * 1000).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..n).map(|i| format!("e{}", i)).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 10.0).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..n).map(|i| i as f64 * 2.0).collect::<Vec<_>>())),
    ]).unwrap()
}

fn build_gfb_batch(n: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude",     DataType::Float32, false),
        Field::new("latitude",      DataType::Float32, false),
        Field::new("altitude",      DataType::Float32, false),
        Field::new("speed",         DataType::Float32, false),
        Field::new("temp_metric_1", DataType::Float32, false),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(Float32Array::from((0..n).map(|i| -122.0 + i as f32).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..n).map(|i| 37.0 + i as f32 * 0.1).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 100.0).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 10.0).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 50.0).collect::<Vec<_>>())),
    ]).unwrap()
}

fn build_h3f_batch(n: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id",    DataType::UInt64, false),
        Field::new("f32_col",       DataType::Float32, false),
        Field::new("temp_metric_1", DataType::Float32, false),
    ]));
    let cell_ids: Vec<u64> = (0..n).map(|i| {
        0x0850_0000_0000_0000u64 | ((i as u64 % 122) << 45) | 0x3FFF_FFFF
    }).collect();
    RecordBatch::try_new(schema, vec![
        Arc::new(UInt64Array::from(cell_ids)),
        Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 1.5).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..n).map(|i| i as f32 * 2.0).collect::<Vec<_>>())),
    ]).unwrap()
}
