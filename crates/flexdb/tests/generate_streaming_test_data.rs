//! Generate local STREAMING test data for all 3 *Flex formats.
//!
//! Creates SHD2 `.shard` files with `w{TIMESTAMP}` naming under
//! `flexdb/test-data/streaming-*/` with matching streaming
//! manifests. FlexDB loads these via `catalogs/catalog-streaming-local.yaml`.
//!
//! Each streaming dataset has 10 shard files (10 × 60s epochs = 10 minutes).
//! File discovery at query time uses the `w{TIMESTAMP}` pattern in filenames.
//!
//! Run: cargo test --test generate_streaming_test_data -- --nocapture
//! Then: cargo run --release --bin flexdb -- --catalog catalogs/catalog-streaming-local.yaml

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

const NUM_EPOCHS: usize = 30;
const EPOCH_INTERVAL: u64 = 60;

fn get_start_ts() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    now - (now % EPOCH_INTERVAL) - (NUM_EPOCHS as u64 * EPOCH_INTERVAL)
}

// ═══════════════════════════════════════════════════════════════
// MFB streaming — 30 entities × 10 epochs (1 entity per shard row)
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_streaming_mfb_test_data() {
    let dir = test_data_root().join("streaming-metrics");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_entities = 30usize;

    let schema = Arc::new(Schema::new(vec![
        Field::new("device_name",  DataType::Utf8, false),
        Field::new("category",     DataType::Utf8, false),
        Field::new("throughput",   DataType::Float32, false),
        Field::new("latency_ms",   DataType::Int64, false),
    ]));

    let start_ts = get_start_ts();

    // Write one shard file per epoch window
    for epoch in 0..NUM_EPOCHS {
        let ts = start_ts + epoch as u64 * EPOCH_INTERVAL;

        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(StringArray::from(
                (0..num_entities).map(|i| format!("device_{:03}", i)).collect::<Vec<_>>()
            )),
            Arc::new(StringArray::from(
                (0..num_entities).map(|i| ["mobile", "desktop", "tablet"][i % 3].to_string()).collect::<Vec<_>>()
            )),
            Arc::new(Float32Array::from(
                (0..num_entities).map(|i| (i as f32 + epoch as f32 * 10.0 + 10.0) * 1.5).collect::<Vec<_>>()
            )),
            Arc::new(Int64Array::from(
                (0..num_entities).map(|i| (i as i64 + 1) * (epoch as i64 + 1) * 3).collect::<Vec<_>>()
            )),
        ]).unwrap();

        // epoch_count=1 per shard (each file is a single epoch window)
        let encoded = encode_shard_v3(&batch, 1, num_entities as u32).unwrap();
        let fname = format!("streaming_metrics-w{}.shard", ts);
        std::fs::File::create(dir.join(&fname)).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes)", fname, encoded.len());
    }

    // Write streaming manifest
    let manifest = serde_json::json!({
        "format": "mfb-streaming",
        "version": 2,
        "entityCount": 0,
        "epochCount": 0,
        "epochInterval": 0,
        "startTimestamp": start_ts,
        "columns": [
            { "name": "device_name", "type": "string", "temporal": false },
            { "name": "category", "type": "string", "temporal": false },
            { "name": "throughput", "type": "float32", "temporal": true },
            { "name": "latency_ms", "type": "int64", "temporal": true }
        ],
        "live": {
            "epochInterval": EPOCH_INTERVAL,
            "ttl": "1h",
            "filePattern": "streaming_metrics-w{epoch}.shard"
        }
    });
    std::fs::write(
        dir.join("streaming_metrics.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ Streaming MFB: {} entities × {} epochs → {}", num_entities, NUM_EPOCHS, dir.display());
}

// ═══════════════════════════════════════════════════════════════
// GFB streaming — 20 features × 10 epochs (3D geometry tracks)
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_streaming_gfb_test_data() {
    let dir = test_data_root().join("streaming-tracks");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_features = 20usize;

    // Representative airport coordinates for track geometry
    let airports: Vec<(&str, f32, f32, f32)> = vec![
        ("SFO", -122.375, 37.619,   13.0),
        ("JFK",  -73.779, 40.640,   13.0),
        ("CDG",    2.547, 49.010,  392.0),
        ("NRT",  139.780, 35.553,  135.0),
        ("LHR",   -0.461, 51.471,   83.0),
        ("SIN",  103.990,  1.350,   22.0),
        ("DXB",   55.364, 25.253,   62.0),
        ("PEK",  116.585, 40.080,  116.0),
        ("SYD",  151.177, -33.946,  21.0),
        ("GIG",  -43.243, -22.809,  28.0),
        ("FCO",   12.250, 41.800,  426.0),
        ("MAD",   -3.567, 40.494, 2000.0),
        ("IST",   28.814, 41.275,  163.0),
        ("BKK",  100.747, 13.681,    5.0),
        ("BOM",   72.868, 19.089,   37.0),
        ("MEX",  -99.072, 19.436, 7316.0),
        ("YYZ",  -79.630, 43.677,  569.0),
        ("FRA",    8.562, 50.033,  364.0),
        ("ICN",  126.451, 37.469,   23.0),
        ("GVA",    6.109, 46.238, 1411.0),
    ];

    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude",  DataType::Float32, false),
        Field::new("latitude",   DataType::Float32, false),
        Field::new("altitude",   DataType::Float32, false),
        Field::new("speed",      DataType::Float32, false),
        Field::new("heading",    DataType::Float64, false),
        Field::new("label",      DataType::Utf8, false),
    ]));

    let start_ts = get_start_ts();

    for epoch in 0..NUM_EPOCHS {
        let ts = start_ts + epoch as u64 * EPOCH_INTERVAL;

        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Float32Array::from(airports.iter().map(|a| a.1 + epoch as f32 * 0.01).collect::<Vec<_>>())),
            Arc::new(Float32Array::from(airports.iter().map(|a| a.2 + epoch as f32 * 0.005).collect::<Vec<_>>())),
            Arc::new(Float32Array::from(airports.iter().map(|a| a.3 + epoch as f32 * 50.0).collect::<Vec<_>>())),
            Arc::new(Float32Array::from((0..num_features).map(|i| (i as f32 + epoch as f32 * 5.0) * 10.0 + 100.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_features).map(|i| ((i + epoch * 15) as f64 * 18.0) % 360.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(airports.iter().map(|a| a.0.to_string()).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_features as u32).unwrap();
        let fname = format!("streaming_tracks-w{}.shard", ts);
        std::fs::File::create(dir.join(&fname)).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes)", fname, encoded.len());
    }

    // Write streaming manifest
    let manifest = serde_json::json!({
        "format": "gfb-streaming",
        "version": 2,
        "featureCount": 0,
        "epochCount": 0,
        "epochInterval": 0,
        "startTimestamp": start_ts,
        "columns": [
            { "name": "longitude", "type": "float32", "temporal": false },
            { "name": "latitude", "type": "float32", "temporal": false },
            { "name": "altitude", "type": "float32", "temporal": false },
            { "name": "speed", "type": "float32", "temporal": true },
            { "name": "heading", "type": "float64", "temporal": true },
            { "name": "label", "type": "string", "temporal": false }
        ],
        "live": {
            "epochInterval": EPOCH_INTERVAL,
            "ttl": "1h",
            "filePattern": "streaming_tracks-w{epoch}.shard"
        }
    });
    std::fs::write(
        dir.join("streaming_tracks.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ Streaming GFB: {} features × {} epochs → {}", num_features, NUM_EPOCHS, dir.display());
}

// ═══════════════════════════════════════════════════════════════
// H3F streaming — 50 H3 cells × 10 epochs
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_streaming_h3f_test_data() {
    let dir = test_data_root().join("streaming-hexes");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_cells = 50usize;

    // Generate valid-ish H3 level-5 cell IDs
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
        Field::new("h3_cell_id", DataType::UInt64, false),
        Field::new("category",   DataType::Utf8, false),
        Field::new("demand",     DataType::Float32, false),
        Field::new("revenue",    DataType::Float64, false),
    ]));

    let start_ts = get_start_ts();

    for epoch in 0..NUM_EPOCHS {
        let ts = start_ts + epoch as u64 * EPOCH_INTERVAL;

        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(UInt64Array::from(h3_cell_ids.clone())),
            Arc::new(StringArray::from(
                (0..num_cells).map(|i| ["residential", "commercial", "industrial", "mixed"][i % 4].to_string()).collect::<Vec<_>>()
            )),
            Arc::new(Float32Array::from(
                (0..num_cells).map(|i| (i as f32).sin().abs() * 1000.0 + epoch as f32 * 100.0).collect::<Vec<_>>()
            )),
            Arc::new(Float64Array::from(
                (0..num_cells).map(|i| (i as f64).cos().abs() * 50000.0 + epoch as f64 * 1000.0).collect::<Vec<_>>()
            )),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_cells as u32).unwrap();
        let fname = format!("streaming_hexes-w{}.shard", ts);
        std::fs::File::create(dir.join(&fname)).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes)", fname, encoded.len());
    }

    // Write streaming manifest
    let manifest = serde_json::json!({
        "format": "h3flex-streaming",
        "version": 2,
        "cellCount": 0,
        "epochCount": 0,
        "epochInterval": 0,
        "startTimestamp": start_ts,
        "columns": [
            { "name": "h3_cell_id", "type": "uint64", "temporal": false },
            { "name": "category", "type": "string", "temporal": false },
            { "name": "demand", "type": "float32", "temporal": true },
            { "name": "revenue", "type": "float64", "temporal": true }
        ],
        "live": {
            "epochInterval": EPOCH_INTERVAL,
            "ttl": "1h",
            "filePattern": "streaming_hexes-w{epoch}.shard"
        }
    });
    std::fs::write(
        dir.join("streaming_hexes.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ Streaming H3F: {} cells × {} epochs → {}", num_cells, NUM_EPOCHS, dir.display());
}
