use std::fs::{File, create_dir_all};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde_json::json;

use flex_format::shard::{encode_shard, ShardVersion};

const OUTPUT_DIR: &str = "../../public/data/test-formats";
const EPOCH_COUNT: u32 = 60;
const EPOCH_INTERVAL: u32 = 60;
const START_TS: i64 = 1711152000; // 2024-03-23T00:00:00Z

fn main() -> Result<()> {
    create_dir_all(OUTPUT_DIR)?;
    
    generate_gfb()?;
    generate_h3f()?;
    generate_mfb()?;
    
    println!("Successfully generated test formats in {}", OUTPUT_DIR);
    Ok(())
}

fn gzip_write(path: &Path, data: &[u8]) -> Result<()> {
    let file = File::create(path)?;
    let mut encoder = GzEncoder::new(file, Compression::default());
    encoder.write_all(data)?;
    encoder.finish()?;
    Ok(())
}

fn write_file(path: &Path, data: &[u8]) -> Result<()> {
    let mut file = File::create(path)?;
    file.write_all(data)?;
    Ok(())
}

fn generate_gfb() -> Result<()> {
    let name = "test_gfb";
    let entity_count = 10;
    
    // --- Base: mac_address (entity key), provider (dict), status (dict) ---
    let macs = StringArray::from(vec![
        "00:11:22:33:44:01", "00:11:22:33:44:02", "00:11:22:33:44:03", "00:11:22:33:44:04", "00:11:22:33:44:05",
        "00:11:22:33:44:06", "00:11:22:33:44:07", "00:11:22:33:44:08", "00:11:22:33:44:09", "00:11:22:33:44:0A",
    ]);
    let providers = StringArray::from(vec!["Verizon", "AT&T", "Verizon", "T-Mobile", "AT&T", "Verizon", "Sprint", "T-Mobile", "Verizon", "AT&T"]);
    let status = StringArray::from(vec!["Active", "Active", "Idle", "Active", "Off", "Active", "Active", "Idle", "Active", "Active"]);
    
    let base_schema = Arc::new(Schema::new(vec![
        Field::new("mac_address", DataType::Utf8, false),
        Field::new("provider", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
    ]));
    
    let base_batch = RecordBatch::try_new(base_schema, vec![
        Arc::new(macs), Arc::new(providers), Arc::new(status)
    ])?;
    
    let base_bytes = encode_shard(&base_batch, 0, entity_count, ShardVersion::default())?;
    gzip_write(&Path::new(OUTPUT_DIR).join(format!("{}_base.gfb.gz", name)), &base_bytes)?;
    
    // --- Shard: longitude, latitude, altitude, speed, heading ---
    let total_rows = (EPOCH_COUNT * entity_count) as usize;
    let lons = Float32Array::from((0..total_rows).map(|i| -122.4194 + (i as f32 * 0.001)).collect::<Vec<_>>());
    let lats = Float32Array::from((0..total_rows).map(|i| 37.7749 + (i as f32 * 0.001)).collect::<Vec<_>>());
    let alts = Float32Array::from((0..total_rows).map(|i| 100.0 + (i as f32 * 0.5)).collect::<Vec<_>>());
    let speed = Float32Array::from((0..total_rows).map(|i| 25.0 + (i as f32 % 5.0)).collect::<Vec<_>>());
    let heading = Float32Array::from((0..total_rows).map(|i| (i as f32 * 10.0) % 360.0).collect::<Vec<_>>());
    
    let shard_schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, false),
        Field::new("latitude", DataType::Float32, false),
        Field::new("altitude", DataType::Float32, false),
        Field::new("speed", DataType::Float32, false),
        Field::new("heading", DataType::Float32, false),
    ]));
    
    let shard_batch = RecordBatch::try_new(shard_schema, vec![
        Arc::new(lons), Arc::new(lats), Arc::new(alts), Arc::new(speed), Arc::new(heading)
    ])?;
    
    let shard_bytes = encode_shard(&shard_batch, EPOCH_COUNT, entity_count, ShardVersion::default())?;
    write_file(&Path::new(OUTPUT_DIR).join(format!("{}_e0000-e0059.shard", name)), &shard_bytes)?;
    
    // --- Manifest ---
    let manifest = json!({
        "format": "gfb-sharded",
        "version": 2,
        "base": format!("{}_base.gfb.gz", name),
        "featureCount": entity_count,
        "epochCount": EPOCH_COUNT,
        "epochInterval": EPOCH_INTERVAL,
        "startTimestamp": START_TS,
        "columns": [
            { "name": "mac_address", "type": "dict_string", "temporal": false },
            { "name": "provider", "type": "dict_string", "temporal": false },
            { "name": "status", "type": "dict_string", "temporal": false },
            { "name": "longitude", "type": "float32", "temporal": true },
            { "name": "latitude", "type": "float32", "temporal": true },
            { "name": "altitude", "type": "float32", "temporal": true },
            { "name": "speed", "type": "float32", "temporal": true },
            { "name": "heading", "type": "float32", "temporal": true }
        ],
        "shards": [
            { "epochs": [0, 59], "file": format!("{}_e0000-e0059.shard", name), "epochCount": EPOCH_COUNT }
        ]
    });
    write_file(&Path::new(OUTPUT_DIR).join(format!("{}.manifest.json", name)), manifest.to_string().as_bytes())?;
    
    Ok(())
}

fn generate_h3f() -> Result<()> {
    let name = "test_h3f";
    let cell_count = 100;
    
    // --- Base: h3_cell_id (U64 in SHD2), region (dict), tier (dict), category (dict) ---
    let h3_ids: Vec<u64> = (0..cell_count).map(|i| 0x85283473fffffffu64 + i as u64).collect();
    let h3_array = UInt64Array::from(h3_ids);
    let regions = StringArray::from((0..cell_count).map(|i| if i < 50 { "North" } else { "South" }).collect::<Vec<_>>());
    let tiers = StringArray::from((0..cell_count).map(|i| if i % 3 == 0 { "Gold" } else { "Silver" }).collect::<Vec<_>>());
    let categories = StringArray::from((0..cell_count).map(|i| if i % 2 == 0 { "A" } else { "B" }).collect::<Vec<_>>());
    
    let base_schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id", DataType::UInt64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("tier", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
    ]));
    
    let base_batch = RecordBatch::try_new(base_schema, vec![
        Arc::new(h3_array), Arc::new(regions), Arc::new(tiers), Arc::new(categories)
    ])?;
    
    let base_bytes = encode_shard(&base_batch, 0, cell_count, ShardVersion::default())?;
    gzip_write(&Path::new(OUTPUT_DIR).join(format!("{}_base.h3f.gz", name)), &base_bytes)?;
    
    // --- Shard: load, latency ---
    let total_rows = (EPOCH_COUNT * cell_count) as usize;
    let load = Float32Array::from((0..total_rows).map(|i| 0.1 + (i as f32 * 0.01) % 1.0).collect::<Vec<_>>());
    let latency = Float32Array::from((0..total_rows).map(|i| 10.0 + (i as f32 % 100.0)).collect::<Vec<_>>());
    
    let shard_schema = Arc::new(Schema::new(vec![
        Field::new("load", DataType::Float32, false),
        Field::new("latency", DataType::Float32, false),
    ]));
    
    let shard_batch = RecordBatch::try_new(shard_schema, vec![
        Arc::new(load), Arc::new(latency)
    ])?;
    
    let shard_bytes = encode_shard(&shard_batch, EPOCH_COUNT, cell_count, ShardVersion::default())?;
    write_file(&Path::new(OUTPUT_DIR).join(format!("{}_e0000-e0059.shard", name)), &shard_bytes)?;
    
    // --- Manifest ---
    let manifest = json!({
        "format": "h3flex-sharded",
        "version": 3,
        "base": format!("{}_base.h3f.gz", name),
        "cellCount": cell_count,
        "epochCount": EPOCH_COUNT,
        "epochInterval": EPOCH_INTERVAL,
        "startTimestamp": START_TS,
        "columns": [
            { "name": "h3_cell_id", "type": "uint64", "temporal": false },
            { "name": "region", "type": "dict_string", "temporal": false },
            { "name": "tier", "type": "dict_string", "temporal": false },
            { "name": "category", "type": "dict_string", "temporal": false },
            { "name": "load", "type": "float32", "temporal": true },
            { "name": "latency", "type": "float32", "temporal": true }
        ],
        "shards": [
            { "epochs": [0, 59], "file": format!("{}_e0000-e0059.shard", name), "epochCount": EPOCH_COUNT }
        ]
    });
    write_file(&Path::new(OUTPUT_DIR).join(format!("{}.manifest.json", name)), manifest.to_string().as_bytes())?;
    
    Ok(())
}

fn generate_mfb() -> Result<()> {
    let name = "test_mfb";
    let entity_count = 50;
    
    // --- Base: entity_id (U32), device_type (dict), os_version (dict), user_tier (dict) ---
    let ids = UInt32Array::from((0..entity_count).collect::<Vec<_>>());
    let device_types = StringArray::from((0..entity_count).map(|i| if i % 2 == 0 { "Mobile" } else { "Desktop" }).collect::<Vec<_>>());
    let os_versions = StringArray::from((0..entity_count).map(|i| if i % 2 == 0 { "iOS 17" } else { "Windows 11" }).collect::<Vec<_>>());
    let user_tiers = StringArray::from((0..entity_count).map(|i| if i % 3 == 0 { "Premium" } else { "Free" }).collect::<Vec<_>>());
    
    let base_schema = Arc::new(Schema::new(vec![
        Field::new("entity_id", DataType::UInt32, false),
        Field::new("device_type", DataType::Utf8, false),
        Field::new("os_version", DataType::Utf8, false),
        Field::new("user_tier", DataType::Utf8, false),
    ]));
    
    let base_batch = RecordBatch::try_new(base_schema, vec![
        Arc::new(ids), Arc::new(device_types), Arc::new(os_versions), Arc::new(user_tiers)
    ])?;
    
    let base_bytes = encode_shard(&base_batch, 0, entity_count, ShardVersion::default())?;
    gzip_write(&Path::new(OUTPUT_DIR).join(format!("{}_base.mfb.gz", name)), &base_bytes)?;
    
    // --- Shard: throughput, rtt ---
    let total_rows = (EPOCH_COUNT * entity_count) as usize;
    let throughput = Float32Array::from((0..total_rows).map(|i| 5.0 + (i as f32 * 0.1) % 10.0).collect::<Vec<_>>());
    let rtt = Float32Array::from((0..total_rows).map(|i| 20.0 + (i as f32 % 50.0)).collect::<Vec<_>>());
    
    let shard_schema = Arc::new(Schema::new(vec![
        Field::new("throughput", DataType::Float32, false),
        Field::new("rtt", DataType::Float32, false),
    ]));
    
    let shard_batch = RecordBatch::try_new(shard_schema, vec![
        Arc::new(throughput), Arc::new(rtt)
    ])?;
    
    let shard_bytes = encode_shard(&shard_batch, EPOCH_COUNT, entity_count, ShardVersion::default())?;
    write_file(&Path::new(OUTPUT_DIR).join(format!("{}_e0000-e0059.shard", name)), &shard_bytes)?;
    
    // --- Manifest ---
    let manifest = json!({
        "format": "mfb-v2-sharded",
        "version": 2,
        "base": format!("{}_base.mfb.gz", name),
        "entityCount": entity_count,
        "epochCount": EPOCH_COUNT,
        "epochInterval": EPOCH_INTERVAL,
        "startTimestamp": START_TS,
        "columns": [
            { "name": "entity_id", "type": "uint32", "temporal": false },
            { "name": "device_type", "type": "dict_string", "temporal": false },
            { "name": "os_version", "type": "dict_string", "temporal": false },
            { "name": "user_tier", "type": "dict_string", "temporal": false },
            { "name": "throughput", "type": "float32", "temporal": true },
            { "name": "rtt", "type": "float32", "temporal": true }
        ],
        "shards": [
            { "epochs": [0, 59], "file": format!("{}_e0000-e0059.shard", name), "epochCount": EPOCH_COUNT }
        ]
    });
    write_file(&Path::new(OUTPUT_DIR).join(format!("{}.manifest.json", name)), manifest.to_string().as_bytes())?;
    
    Ok(())
}
