//! Generate local test data for H3Flex (H3F) format.
//!
//! Creates SHD2/SHD3 `.shard` files under `flexdb/test-data/`
//! with matching manifest.json files. FlexDB loads these via `catalogs/catalog-local.yaml`.
//!
//! Run: cargo test --test gen_h3f_test_data -- --nocapture

use std::sync::Arc;
use std::io::Write;
use std::path::PathBuf;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::encode_shard_v3::encode_shard_v3;

fn test_data_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-data")
}

// ═══════════════════════════════════════════════════════════════
// H3F test data — 100 H3 level-5 cells + all types + temporals
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_h3f_test_data() {
    let dir = test_data_root().join("test-hexes");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_cells = 100usize;

    let h3_cell_ids: Vec<u64> = (0..num_cells)
        .map(|i| {
            let mode_res: u64 = 0x0850_0000_0000_0000;
            let base_cell = ((i % 122) as u64) << 45;
            let digit1 = ((i % 7) as u64) << 42;
            let digit2 = (((i / 7) % 7) as u64) << 39;
            let digit3 = (((i / 49) % 7) as u64) << 36;
            let digit4 = ((i % 5) as u64) << 33;
            let digit5 = (((i / 5) % 7) as u64) << 30;
            let unused: u64 = 0x3FFF_FFFF;
            mode_res | base_cell | digit1 | digit2 | digit3 | digit4 | digit5 | unused
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id",     DataType::UInt64, false),
        Field::new("f32_value",      DataType::Float32, false),
        Field::new("f64_value",      DataType::Float64, false),
        Field::new("i32_value",      DataType::Int32, false),
        Field::new("u32_value",      DataType::UInt32, false),
        Field::new("i64_value",      DataType::Int64, false),
        Field::new("u64_value",      DataType::UInt64, false),
        Field::new("u8_value",       DataType::UInt8, false),
        Field::new("category",       DataType::Utf8, false),
        Field::new("demand",         DataType::Float32, false),
        Field::new("revenue",        DataType::Float64, false),
        Field::new("connection_count", DataType::Int64, false),
    ]));

    let timestamps = [1774312800i64, 1774312860, 1774312920];
    for (win_idx, &ts) in timestamps.iter().enumerate() {
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(UInt64Array::from(h3_cell_ids.clone())),
            Arc::new(Float32Array::from((0..num_cells).map(|i| i as f32 * 123.456 + win_idx as f32).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_cells).map(|i| i as f64 * -0.789 + win_idx as f64).collect::<Vec<_>>())),
            Arc::new(Int32Array::from((0..num_cells).map(|i| -(i as i32) - win_idx as i32).collect::<Vec<_>>())),
            Arc::new(UInt32Array::from((0..num_cells).map(|i| i as u32 * 42 + win_idx as u32).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_cells).map(|i| 2_000_000_000i64 + i as i64 * 3600).collect::<Vec<_>>())),
            Arc::new(UInt64Array::from((0..num_cells).map(|i| 5_000_000_000u64 + i as u64).collect::<Vec<_>>())),
            Arc::new(UInt8Array::from((0..num_cells).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
            Arc::new(StringArray::from((0..num_cells).map(|i| ["residential", "commercial", "industrial", "mixed"][i % 4].to_string()).collect::<Vec<_>>())),
            Arc::new(Float32Array::from((0..num_cells).map(|i| (i as f32).sin().abs() * 1000.0 + win_idx as f32 * 100.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_cells).map(|i| (i as f64).cos().abs() * 50000.0 + win_idx as f64 * 1000.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_cells).map(|i| (i as i64 + 1) * (win_idx as i64 + 1) * 10).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_cells as u32).unwrap();
        let fname = format!("test_hexes-w{}.shard", ts);
        let path = dir.join(&fname);
        std::fs::File::create(&path).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes)", fname, encoded.len());
    }

    let manifest = serde_json::json!({
        "format": "h3flex",
        "version": 2,
        "cellCount": num_cells,
        "epochCount": 1,
        "epochInterval": 60,
        "startTimestamp": 1774312800,
        "base": "test_hexes-w1774312800.shard",
        "columns": [
            { "name": "h3_cell_id", "type": "uint64", "temporal": false },
            { "name": "f32_value", "type": "float32", "temporal": false },
            { "name": "f64_value", "type": "float64", "temporal": false },
            { "name": "i32_value", "type": "int32", "temporal": false },
            { "name": "u32_value", "type": "uint32", "temporal": false },
            { "name": "i64_value", "type": "int64", "temporal": false },
            { "name": "u64_value", "type": "uint64", "temporal": false },
            { "name": "u8_value", "type": "uint8", "temporal": false },
            { "name": "category", "type": "string", "temporal": false },
            { "name": "demand", "type": "float32", "temporal": false },
            { "name": "revenue", "type": "float64", "temporal": false },
            { "name": "connection_count", "type": "int64", "temporal": false }
        ]
    });
    std::fs::write(
        dir.join("test_hexes.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ H3F: {} cells × {} windows + manifest → {}", num_cells, timestamps.len(), dir.display());
}

// ═══════════════════════════════════════════════════════════════
// H3F Sharded test data — 100 cells, separated static/temporal
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_sharded_h3f_test_data() {
    let dir = test_data_root().join("test-hexes-sharded");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_cells = 100usize;

    let h3_cell_ids: Vec<u64> = (0..num_cells)
        .map(|i| {
            let mode_res: u64 = 0x0850_0000_0000_0000;
            let base_cell = ((i % 122) as u64) << 45;
            let digit1 = ((i % 7) as u64) << 42;
            let digit2 = (((i / 7) % 7) as u64) << 39;
            let digit3 = (((i / 49) % 7) as u64) << 36;
            let digit4 = ((i % 5) as u64) << 33;
            let digit5 = (((i / 5) % 7) as u64) << 30;
            let unused: u64 = 0x3FFF_FFFF;
            mode_res | base_cell | digit1 | digit2 | digit3 | digit4 | digit5 | unused
        })
        .collect();

    // ── Write base file (static columns only) ──
    let static_schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id",     DataType::UInt64, false),
        Field::new("category",       DataType::Utf8, false),
    ]));

    let base_batch = RecordBatch::try_new(static_schema.clone(), vec![
        Arc::new(UInt64Array::from(h3_cell_ids.clone())),
        Arc::new(StringArray::from((0..num_cells).map(|i| ["residential", "commercial", "industrial", "mixed"][i % 4].to_string()).collect::<Vec<_>>())),
    ]).unwrap();

    // Base file is just an SHD3 chunk with epochCount=0
    let base_encoded = encode_shard_v3(&base_batch, 0, num_cells as u32).unwrap();
    let base_fname = "test_hexes_sharded-base.shard";
    std::fs::File::create(dir.join(base_fname)).unwrap().write_all(&base_encoded).unwrap();
    println!("  wrote {} ({} bytes) — static base", base_fname, base_encoded.len());

    // ── Write temporal shard files (temporal columns only) ──
    let temporal_schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id",     DataType::UInt64, false),
        Field::new("demand",         DataType::Float32, false),
        Field::new("revenue",        DataType::Float64, false),
    ]));

    let timestamps = [1774312800i64, 1774312860, 1774312920];
    for (win_idx, &ts) in timestamps.iter().enumerate() {
        let batch = RecordBatch::try_new(temporal_schema.clone(), vec![
            Arc::new(UInt64Array::from(h3_cell_ids.clone())),
            Arc::new(Float32Array::from((0..num_cells).map(|i| (i as f32).sin().abs() * 1000.0 + win_idx as f32 * 100.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_cells).map(|i| (i as f64).cos().abs() * 50000.0 + win_idx as f64 * 1000.0).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_cells as u32).unwrap();
        let fname = format!("test_hexes_sharded-w{}.shard", ts);
        let path = dir.join(&fname);
        std::fs::File::create(&path).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes) — temporal shard", fname, encoded.len());
    }

    // ── Write manifest with temporal attributes ──
    let shard_entries: Vec<serde_json::Value> = timestamps.iter().enumerate().map(|(i, &ts)| {
        serde_json::json!({
            "file": format!("test_hexes_sharded-w{}.shard", ts),
            "epochs": [i, i],
            "epochCount": 1
        })
    }).collect();

    let manifest = serde_json::json!({
        "format": "h3flex-sharded",
        "shardFormat": "v3",
        "version": 3,
        "cellCount": num_cells,
        "epochCount": 3,
        "epochInterval": 60,
        "startTimestamp": 1774312800,
        "base": base_fname,
        "columns": [
            { "name": "category", "type": "string", "temporal": false },
            { "name": "demand", "type": "float32", "temporal": true },
            { "name": "revenue", "type": "float64", "temporal": true }
        ],
        "temporalAttributes": [
            { "name": "demand", "shards": shard_entries },
            { "name": "revenue", "shards": shard_entries }
        ]
    });
    std::fs::write(
        dir.join("test_hexes_sharded.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ H3F Sharded: {} cells × {} windows + manifest → {}", num_cells, timestamps.len(), dir.display());
}
