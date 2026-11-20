//! Generate local test data for MetricFlex (MFB) format.
//!
//! Creates SHD2 `.shard` files under `flexdb/test-data/`
//! with matching manifest.json files. FlexDB loads these via `catalogs/catalog-local.yaml`.
//!
//! Run: cargo test --test gen_mfb_test_data -- --nocapture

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
// MFB test data — all supported types + multiple temporals
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_mfb_test_data() {
    let dir = test_data_root().join("test-metrics");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_rows = 50usize;

    // Static columns (base file only)
    let static_schema = Arc::new(Schema::new(vec![
        Field::new("entity_name",   DataType::Utf8, false),
        Field::new("f32_value",     DataType::Float32, false),
        Field::new("f64_value",     DataType::Float64, false),
        Field::new("i32_value",     DataType::Int32, false),
        Field::new("u32_value",     DataType::UInt32, false),
        Field::new("i64_value",     DataType::Int64, false),
        Field::new("u64_value",     DataType::UInt64, false),
        Field::new("u8_value",      DataType::UInt8, false),
        Field::new("category",      DataType::Utf8, false),
    ]));

    // Temporal columns (shard files — includes static cols too, loader extracts by hash)
    let full_schema = Arc::new(Schema::new(vec![
        Field::new("entity_name",   DataType::Utf8, false),
        Field::new("f32_value",     DataType::Float32, false),
        Field::new("f64_value",     DataType::Float64, false),
        Field::new("i32_value",     DataType::Int32, false),
        Field::new("u32_value",     DataType::UInt32, false),
        Field::new("i64_value",     DataType::Int64, false),
        Field::new("u64_value",     DataType::UInt64, false),
        Field::new("u8_value",      DataType::UInt8, false),
        Field::new("category",      DataType::Utf8, false),
        Field::new("bytes_in",      DataType::Float32, false),
        Field::new("bytes_out",     DataType::Float64, false),
        Field::new("latency_ms",    DataType::Int64, false),
    ]));

    // ── Write base file (static columns only) ──
    let base_batch = RecordBatch::try_new(static_schema.clone(), vec![
        Arc::new(StringArray::from((0..num_rows).map(|i| format!("device_{:03}", i)).collect::<Vec<_>>())),
        Arc::new(Float32Array::from((0..num_rows).map(|i| i as f32 * 0.1).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..num_rows).map(|i| i as f64 * -1.5).collect::<Vec<_>>())),
        Arc::new(Int32Array::from((0..num_rows).map(|i| -(i as i32) * 10).collect::<Vec<_>>())),
        Arc::new(UInt32Array::from((0..num_rows).map(|i| i as u32 * 100).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..num_rows).map(|i| 1_700_000_000i64 + i as i64).collect::<Vec<_>>())),
        Arc::new(UInt64Array::from((0..num_rows).map(|i| 9_000_000_000u64 + i as u64).collect::<Vec<_>>())),
        Arc::new(UInt8Array::from((0..num_rows).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..num_rows).map(|i| ["critical", "warning", "info"][i % 3].to_string()).collect::<Vec<_>>())),
    ]).unwrap();
    let base_encoded = encode_shard_v3(&base_batch, 1, num_rows as u32).unwrap();
    let base_fname = "test_metrics-base.shard";
    std::fs::File::create(dir.join(base_fname)).unwrap().write_all(&base_encoded).unwrap();
    println!("  wrote {} ({} bytes) — static base", base_fname, base_encoded.len());

    // ── Write temporal shard files (all columns — loader extracts temporal by hash) ──
    let timestamps = [1774312800i64, 1774312860, 1774312920];
    for (win_idx, &ts) in timestamps.iter().enumerate() {
        let batch = RecordBatch::try_new(full_schema.clone(), vec![
            Arc::new(StringArray::from((0..num_rows).map(|i| format!("device_{:03}", i)).collect::<Vec<_>>())),
            Arc::new(Float32Array::from((0..num_rows).map(|i| (i as f32 + win_idx as f32) * 0.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_rows).map(|i| (i as f64 + win_idx as f64) * -1.5).collect::<Vec<_>>())),
            Arc::new(Int32Array::from((0..num_rows).map(|i| -(i as i32) * 10 - (win_idx as i32)).collect::<Vec<_>>())),
            Arc::new(UInt32Array::from((0..num_rows).map(|i| i as u32 * 100 + win_idx as u32).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_rows).map(|i| 1_700_000_000i64 + i as i64 + (win_idx as i64 * 60)).collect::<Vec<_>>())),
            Arc::new(UInt64Array::from((0..num_rows).map(|i| 9_000_000_000u64 + i as u64).collect::<Vec<_>>())),
            Arc::new(UInt8Array::from((0..num_rows).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
            Arc::new(StringArray::from((0..num_rows).map(|i| ["critical", "warning", "info"][i % 3].to_string()).collect::<Vec<_>>())),
            // Temporal columns — vary per epoch
            Arc::new(Float32Array::from((0..num_rows).map(|i| (i as f32 + win_idx as f32 * 10.0 + 10.0) * 1.5).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_rows).map(|i| (i as f64 + win_idx as f64 * 50.0) * 512.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_rows).map(|i| (i as i64 + 1) * (win_idx as i64 + 1)).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_rows as u32).unwrap();
        let fname = format!("test_metrics-w{}.shard", ts);
        std::fs::File::create(dir.join(&fname)).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes) — temporal shard", fname, encoded.len());
    }

    // ── Write manifest with temporal attributes ──
    let shard_entries: Vec<serde_json::Value> = timestamps.iter().enumerate().map(|(i, &ts)| {
        serde_json::json!({
            "file": format!("test_metrics-w{}.shard", ts),
            "epochs": [i, i],
            "epochCount": 1
        })
    }).collect();

    let manifest = serde_json::json!({
        "format": "mfb",
        "version": 2,
        "entityCount": num_rows,
        "epochCount": 3,
        "epochInterval": 60,
        "startTimestamp": 1774312800,
        "base": base_fname,
        "columns": [
            { "name": "entity_name", "type": "string", "temporal": false },
            { "name": "f32_value", "type": "float32", "temporal": false },
            { "name": "f64_value", "type": "float64", "temporal": false },
            { "name": "i32_value", "type": "int32", "temporal": false },
            { "name": "u32_value", "type": "uint32", "temporal": false },
            { "name": "i64_value", "type": "int64", "temporal": false },
            { "name": "u64_value", "type": "uint64", "temporal": false },
            { "name": "u8_value", "type": "uint8", "temporal": false },
            { "name": "category", "type": "string", "temporal": false },
            { "name": "bytes_in", "type": "float32", "temporal": true },
            { "name": "bytes_out", "type": "float64", "temporal": true },
            { "name": "latency_ms", "type": "int64", "temporal": true }
        ],
        "temporalAttributes": [
            { "name": "bytes_in", "shards": shard_entries },
            { "name": "bytes_out", "shards": shard_entries },
            { "name": "latency_ms", "shards": shard_entries }
        ]
    });
    std::fs::write(
        dir.join("test_metrics.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ MFB: {} rows × {} epochs + base + manifest → {}", num_rows, timestamps.len(), dir.display());
}

// ═══════════════════════════════════════════════════════════════
// MFB Sharded test data — separated static/temporal
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_sharded_mfb_test_data() {
    let dir = test_data_root().join("test-metrics-sharded");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_rows = 50usize;

    // ── Write base file (static columns only) ──
    let static_schema = Arc::new(Schema::new(vec![
        Field::new("entity_name", DataType::Utf8, false),
        Field::new("category",    DataType::Utf8, false),
    ]));

    let base_batch = RecordBatch::try_new(static_schema.clone(), vec![
        Arc::new(StringArray::from((0..num_rows).map(|i| format!("device_{:03}", i)).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..num_rows).map(|i| ["critical", "warning", "info"][i % 3].to_string()).collect::<Vec<_>>())),
    ]).unwrap();

    // Base file is an SHD3 chunk with epochCount=0
    let base_encoded = encode_shard_v3(&base_batch, 0, num_rows as u32).unwrap();
    let base_fname = "test_metrics_sharded-base.shard";
    std::fs::File::create(dir.join(base_fname)).unwrap().write_all(&base_encoded).unwrap();
    println!("  wrote {} ({} bytes) — static base", base_fname, base_encoded.len());

    // ── Write temporal shard files (temporal columns only) ──
    let temporal_schema = Arc::new(Schema::new(vec![
        Field::new("entity_name",   DataType::Utf8, false),
        Field::new("bytes_in",      DataType::Float32, false),
        Field::new("latency_ms",    DataType::Int64, false),
    ]));

    let timestamps = [1774312800i64, 1774312860, 1774312920];
    for (win_idx, &ts) in timestamps.iter().enumerate() {
        let batch = RecordBatch::try_new(temporal_schema.clone(), vec![
            Arc::new(StringArray::from((0..num_rows).map(|i| format!("device_{:03}", i)).collect::<Vec<_>>())),
            Arc::new(Float32Array::from((0..num_rows).map(|i| (i as f32).sin().abs() * 1000.0 + win_idx as f32 * 100.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_rows).map(|i| (i as i64 + 1) * (win_idx as i64 + 1) * 10).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_rows as u32).unwrap();
        let fname = format!("test_metrics_sharded-w{}.shard", ts);
        let path = dir.join(&fname);
        std::fs::File::create(&path).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes) — temporal shard", fname, encoded.len());
    }

    // ── Write manifest with temporal attributes ──
    let shard_entries: Vec<serde_json::Value> = timestamps.iter().enumerate().map(|(i, &ts)| {
        serde_json::json!({
            "file": format!("test_metrics_sharded-w{}.shard", ts),
            "epochs": [i, i],
            "epochCount": 1
        })
    }).collect();

    let manifest = serde_json::json!({
        "format": "mfb",
        "shardFormat": "v3",
        "version": 3,
        "entityCount": num_rows,
        "epochCount": 3,
        "epochInterval": 60,
        "startTimestamp": 1774312800,
        "base": base_fname,
        "columns": [
            { "name": "entity_name", "type": "string", "temporal": false },
            { "name": "category", "type": "string", "temporal": false },
            { "name": "bytes_in", "type": "float32", "temporal": true },
            { "name": "latency_ms", "type": "int64", "temporal": true }
        ],
        "temporalAttributes": [
            { "name": "bytes_in", "shards": shard_entries },
            { "name": "latency_ms", "shards": shard_entries }
        ]
    });
    std::fs::write(
        dir.join("test_metrics_sharded.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ MFB Sharded: {} rows × {} windows + manifest → {}", num_rows, timestamps.len(), dir.display());
}
