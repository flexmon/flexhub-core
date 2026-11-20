//! Generate local test data for GeoFlex (GFB) format.
//!
//! Creates SHD2/SHD3 `.shard` files under `flexdb/test-data/`
//! with matching manifest.json files. FlexDB loads these via `catalogs/catalog-local.yaml`.
//!
//! Run: cargo test --test gen_gfb_test_data -- --nocapture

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
// GFB test data — valid 3D geometry + all types + temporals
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_gfb_test_data() {
    let dir = test_data_root().join("test-tracks");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_features = 25usize;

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
        ("LAX", -118.408, 33.943,  126.0),
        ("ORD",  -87.905, 41.979,  668.0),
        ("MIA",  -80.291, 25.795,   11.0),
        ("DEL",   77.103, 28.556,  777.0),
        ("GRU",  -46.474, -23.431, 2459.0),
    ];

    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude",  DataType::Float32, false),
        Field::new("latitude",   DataType::Float32, false),
        Field::new("altitude",   DataType::Float32, false),
        Field::new("speed",      DataType::Float32, false),
        Field::new("heading",    DataType::Float64, false),
        Field::new("i32_col",    DataType::Int32, false),
        Field::new("u32_col",    DataType::UInt32, false),
        Field::new("i64_col",    DataType::Int64, false),
        Field::new("u64_col",    DataType::UInt64, false),
        Field::new("u8_col",     DataType::UInt8, false),
        Field::new("label",      DataType::Utf8, false),
        Field::new("ground_speed",   DataType::Float32, false),
        Field::new("fuel_flow",      DataType::Float64, false),
        Field::new("flight_seconds", DataType::Int64, false),
    ]));

    let timestamps = [1774312800i64, 1774312860, 1774312920];
    for (win_idx, &ts) in timestamps.iter().enumerate() {
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Float32Array::from(airports.iter().map(|a| a.1).collect::<Vec<_>>())),
            Arc::new(Float32Array::from(airports.iter().map(|a| a.2).collect::<Vec<_>>())),
            Arc::new(Float32Array::from(airports.iter().map(|a| a.3 + (win_idx as f32 * 100.0)).collect::<Vec<_>>())),
            Arc::new(Float32Array::from((0..num_features).map(|i| (i as f32 + win_idx as f32) * 10.0 + 100.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_features).map(|i| (i as f64 + win_idx as f64) * 15.0).collect::<Vec<_>>())),
            Arc::new(Int32Array::from((0..num_features).map(|i| i as i32 * -5).collect::<Vec<_>>())),
            Arc::new(UInt32Array::from((0..num_features).map(|i| i as u32 * 1000).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_features).map(|i| 1_700_000_000i64 + i as i64 * 60).collect::<Vec<_>>())),
            Arc::new(UInt64Array::from((0..num_features).map(|i| 8_000_000_000u64 + i as u64).collect::<Vec<_>>())),
            Arc::new(UInt8Array::from((0..num_features).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
            Arc::new(StringArray::from(airports.iter().map(|a| a.0.to_string()).collect::<Vec<_>>())),
            // Temporal
            Arc::new(Float32Array::from((0..num_features).map(|i| (i as f32 + win_idx as f32 * 20.0) * 5.0).collect::<Vec<_>>())),
            Arc::new(Float64Array::from((0..num_features).map(|i| (i as f64 + win_idx as f64) * 3.14).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_features).map(|i| (i as i64 + 1) * 3600 * (win_idx as i64 + 1)).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_features as u32).unwrap();
        let fname = format!("test_tracks-w{}.shard", ts);
        let path = dir.join(&fname);
        std::fs::File::create(&path).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes)", fname, encoded.len());
    }

    let manifest = serde_json::json!({
        "format": "gfb",
        "version": 2,
        "featureCount": num_features,
        "epochCount": 1,
        "epochInterval": 60,
        "startTimestamp": 1774312800,
        "base": "test_tracks-w1774312800.shard",
        "columns": [
            { "name": "longitude", "type": "float32", "temporal": false },
            { "name": "latitude", "type": "float32", "temporal": false },
            { "name": "altitude", "type": "float32", "temporal": false },
            { "name": "speed", "type": "float32", "temporal": false },
            { "name": "heading", "type": "float64", "temporal": false },
            { "name": "i32_col", "type": "int32", "temporal": false },
            { "name": "u32_col", "type": "uint32", "temporal": false },
            { "name": "i64_col", "type": "int64", "temporal": false },
            { "name": "u64_col", "type": "uint64", "temporal": false },
            { "name": "u8_col", "type": "uint8", "temporal": false },
            { "name": "label", "type": "string", "temporal": false },
            { "name": "ground_speed", "type": "float32", "temporal": false },
            { "name": "fuel_flow", "type": "float64", "temporal": false },
            { "name": "flight_seconds", "type": "int64", "temporal": false }
        ]
    });
    std::fs::write(
        dir.join("test_tracks.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ GFB: {} features × {} windows + manifest → {}", num_features, timestamps.len(), dir.display());
}

// ═══════════════════════════════════════════════════════════════
// GFB Sharded test data — separated static/temporal
// ═══════════════════════════════════════════════════════════════

#[test]
fn generate_sharded_gfb_test_data() {
    let dir = test_data_root().join("test-tracks-sharded");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let num_features = 25usize;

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
        ("LAX", -118.408, 33.943,  126.0),
        ("ORD",  -87.905, 41.979,  668.0),
        ("MIA",  -80.291, 25.795,   11.0),
        ("DEL",   77.103, 28.556,  777.0),
        ("GRU",  -46.474, -23.431, 2459.0),
    ];

    // ── Write base file (static columns only) ──
    let static_schema = Arc::new(Schema::new(vec![
        Field::new("longitude",  DataType::Float32, false),
        Field::new("latitude",   DataType::Float32, false),
        Field::new("altitude",   DataType::Float32, false),
        Field::new("label",      DataType::Utf8, false),
    ]));

    let base_batch = RecordBatch::try_new(static_schema.clone(), vec![
        Arc::new(Float32Array::from(airports.iter().map(|a| a.1).collect::<Vec<_>>())),
        Arc::new(Float32Array::from(airports.iter().map(|a| a.2).collect::<Vec<_>>())),
        Arc::new(Float32Array::from(airports.iter().map(|a| a.3).collect::<Vec<_>>())),
        Arc::new(StringArray::from(airports.iter().map(|a| a.0.to_string()).collect::<Vec<_>>())),
    ]).unwrap();

    let base_encoded = encode_shard_v3(&base_batch, 0, num_features as u32).unwrap();
    let base_fname = "test_tracks_sharded-base.shard";
    std::fs::File::create(dir.join(base_fname)).unwrap().write_all(&base_encoded).unwrap();
    println!("  wrote {} ({} bytes) — static base", base_fname, base_encoded.len());

    // ── Write temporal shard files (temporal columns only) ──
    let temporal_schema = Arc::new(Schema::new(vec![
        Field::new("longitude",      DataType::Float32, false), // Primary alignment identifier for missing tracking structures
        Field::new("ground_speed",   DataType::Float32, false),
        Field::new("flight_seconds", DataType::Int64, false),
    ]));

    let timestamps = [1774312800i64, 1774312860, 1774312920];
    for (win_idx, &ts) in timestamps.iter().enumerate() {
        let batch = RecordBatch::try_new(temporal_schema.clone(), vec![
            Arc::new(Float32Array::from(airports.iter().map(|a| a.1).collect::<Vec<_>>())),
            Arc::new(Float32Array::from((0..num_features).map(|i| (i as f32 + win_idx as f32 * 20.0) * 5.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from((0..num_features).map(|i| (i as i64 + 1) * 3600 * (win_idx as i64 + 1)).collect::<Vec<_>>())),
        ]).unwrap();

        let encoded = encode_shard_v3(&batch, 1, num_features as u32).unwrap();
        let fname = format!("test_tracks_sharded-w{}.shard", ts);
        let path = dir.join(&fname);
        std::fs::File::create(&path).unwrap().write_all(&encoded).unwrap();
        println!("  wrote {} ({} bytes) — temporal shard", fname, encoded.len());
    }

    // ── Write manifest with temporal attributes ──
    let shard_entries: Vec<serde_json::Value> = timestamps.iter().enumerate().map(|(i, &ts)| {
        serde_json::json!({
            "file": format!("test_tracks_sharded-w{}.shard", ts),
            "epochs": [i, i],
            "epochCount": 1
        })
    }).collect();

    let manifest = serde_json::json!({
        "format": "gfb",
        "shardFormat": "v3",
        "version": 3,
        "featureCount": num_features,
        "epochCount": 3,
        "epochInterval": 60,
        "startTimestamp": 1774312800,
        "base": base_fname,
        "columns": [
            { "name": "longitude", "type": "float32", "temporal": false },
            { "name": "latitude", "type": "float32", "temporal": false },
            { "name": "altitude", "type": "float32", "temporal": false },
            { "name": "label", "type": "string", "temporal": false },
            { "name": "ground_speed", "type": "float32", "temporal": true },
            { "name": "flight_seconds", "type": "int64", "temporal": true }
        ],
        "temporalAttributes": [
            { "name": "ground_speed", "shards": shard_entries },
            { "name": "flight_seconds", "shards": shard_entries }
        ]
    });
    std::fs::write(
        dir.join("test_tracks_sharded.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    ).unwrap();

    println!("✓ GFB Sharded: {} features × {} windows + manifest → {}", num_features, timestamps.len(), dir.display());
}
