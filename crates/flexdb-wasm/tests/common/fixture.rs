//! Synthetic MFB dataset shared by the native tests and the browser smoke test
//! (`examples/write_fixture.rs`). `revenue_usd = entity + 1000 × epoch`, so every
//! value identifies its row.

#![allow(dead_code)]

use std::sync::Arc;

use arrow::array::{Float32Array, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema};
use flex_format::encode_shard_v3::encode_shard_v3;
use flex_format::shard_v4::{encode_shard_v4, EncodeOptionsV4};

pub const N: u32 = 1000; // entities
pub const E: u32 = 6; // epochs in the shard
pub const START: u64 = 1_791_504_000; // 2026-10-09T00:00:00Z
pub const INTERVAL: u64 = 60;
pub const AIRLINES: [&str; 4] = ["Delta", "United", "American", "Alaska"];

pub fn manifest() -> String {
    serde_json::json!({
        "format": "mfb-v3-sharded",
        "startTimestamp": START,
        "epochInterval": INTERVAL,
        "entityCount": N,
        "epochCount": E,
        "base": "base.shd3",
        "shards": [{ "epochs": [0, E - 1], "file": "shard-0.shd3", "epochCount": E }],
        "columns": [
            { "name": "tail_id", "type": "uint32", "temporal": false },
            { "name": "airline", "type": "enum32", "temporal": false },
            { "name": "revenue_usd", "type": "float32", "temporal": true },
        ],
    })
    .to_string()
}

pub fn base_file() -> Vec<u8> {
    encode_shard_v3(&base_batch(), 0, N).unwrap().to_vec()
}

pub fn shard_file() -> Vec<u8> {
    encode_shard_v3(&shard_batch(), E, N).unwrap().to_vec()
}

/// The same base and shard as SHD4.
pub fn base_file_v4() -> Vec<u8> {
    encode_shard_v4(&base_batch(), 0, N, &EncodeOptionsV4::default()).unwrap().to_vec()
}

pub fn shard_file_v4() -> Vec<u8> {
    encode_shard_v4(&shard_batch(), E, N, &EncodeOptionsV4::default()).unwrap().to_vec()
}

fn base_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tail_id", DataType::UInt32, false),
        Field::new("airline", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt32Array::from_iter_values((0..N).map(|i| 10_000 + i))),
            Arc::new(StringArray::from_iter_values((0..N).map(|i| AIRLINES[(i % 4) as usize]))),
        ],
    )
    .unwrap();
    batch
}

fn shard_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("revenue_usd", DataType::Float32, false)]));
    let values = (0..E).flat_map(|e| (0..N).map(move |i| (i + 1000 * e) as f32));
    RecordBatch::try_new(schema, vec![Arc::new(Float32Array::from_iter_values(values))]).unwrap()
}

// ── Streaming (gfb-streaming): no base file, every shard self-contained ──────────

/// A streaming manifest like FlexStream's: a `live` block, no `startTimestamp`, an
/// entity key, and a static column that each shard nevertheless carries itself.
pub fn stream_manifest() -> String {
    serde_json::json!({
        "format": "gfb-streaming",
        "live": { "epochInterval": INTERVAL, "filePattern": "srm-w{window_start}.shd3", "shardEpochs": 1 },
        "geometryType": 1,
        "hasAltitude": true,
        "entityKey": { "name": "modem_mac", "type": "string" },
        "columns": [
            { "name": "airline", "type": "string", "temporal": false },
            { "name": "speed_mbps", "type": "f64", "temporal": true },
        ],
    })
    .to_string()
}

/// One window's self-contained file: `n` entities × `epochs`, airlines drawn from
/// `airlines` (so each file has its own dictionary), every 5th airline null.
/// `speed_mbps = window × 1000 + epoch × 100 + entity`; positions are written as
/// f64, as FlexStream does (the table reads them as f32).
pub fn stream_file(window: u64, n: u32, epochs: u32, airlines: &[&str]) -> Vec<u8> {
    let rows = (n * epochs) as usize;
    let entity = |r: usize| r as u32 % n;
    let schema = Arc::new(Schema::new(vec![
        Field::new("modem_mac", DataType::Utf8, false),
        Field::new("airline", DataType::Utf8, true),
        Field::new("longitude", DataType::Float64, false),
        Field::new("latitude", DataType::Float64, false),
        Field::new("altitude", DataType::Float64, false),
        Field::new("speed_mbps", DataType::Float64, false),
    ]));
    let speed = (0..rows).map(|r| (window * 1000 + (r as u32 / n) as u64 * 100 + entity(r) as u64) as f64);
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values((0..rows).map(|r| format!("mac-{:04}", entity(r))))),
            // No airlines given: the column is all null (an empty dictionary).
            Arc::new(StringArray::from_iter((0..rows).map(|r| {
                (entity(r) % 5 != 4 && !airlines.is_empty()).then(|| airlines[entity(r) as usize % airlines.len().max(1)])
            }))),
            Arc::new(arrow::array::Float64Array::from_iter_values((0..rows).map(|r| -120.0 + entity(r) as f64 * 0.5))),
            Arc::new(arrow::array::Float64Array::from_iter_values((0..rows).map(|r| 30.0 + (r as u32 / n) as f64))),
            Arc::new(arrow::array::Float64Array::from_iter_values((0..rows).map(|_| 10_000.0))),
            Arc::new(arrow::array::Float64Array::from_iter_values(speed)),
        ],
    )
    .unwrap();
    encode_shard_v3(&batch, epochs, n).unwrap().to_vec()
}

// ── Sharded GFB: a base (static columns) plus shards of positions + metrics ──────

pub const GFB_N: u32 = 50; // entities
pub const GFB_E: u32 = 4; // epochs per shard

/// Two shards of `GFB_E` epochs. `demand = shard × 10_000 + epoch × 100 + entity`;
/// longitude = −100 + entity, latitude = epoch (global), altitude = 1000 × shard.
pub fn gfb_manifest() -> String {
    serde_json::json!({
        "format": "gfb-sharded",
        "shardFormat": "v3",
        "base": "gfb-base.shd3",
        "featureCount": GFB_N,
        "epochCount": 2 * GFB_E,
        "epochInterval": INTERVAL,
        "startTimestamp": START,
        "columns": [
            { "name": "airline", "type": "enum32", "temporal": false },
            { "name": "demand_mbps", "type": "float32", "temporal": true },
        ],
        "temporalAttributes": ["demand_mbps"],
        "shards": [
            { "epochs": [0, GFB_E - 1], "file": "gfb-s0.shd3", "epochCount": GFB_E },
            { "epochs": [GFB_E, 2 * GFB_E - 1], "file": "gfb-s1.shd3", "epochCount": GFB_E },
        ],
    })
    .to_string()
}

pub fn gfb_base_file() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("airline", DataType::Utf8, false)]));
    let airlines = StringArray::from_iter_values((0..GFB_N).map(|i| AIRLINES[(i % 4) as usize]));
    encode_shard_v3(&RecordBatch::try_new(schema, vec![Arc::new(airlines)]).unwrap(), 0, GFB_N).unwrap().to_vec()
}

pub fn gfb_shard_file(shard: u32) -> Vec<u8> {
    let rows = (GFB_N * GFB_E) as usize;
    let (epoch, entity) = (|r: usize| r as u32 / GFB_N, |r: usize| r as u32 % GFB_N);
    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, false),
        Field::new("latitude", DataType::Float32, false),
        Field::new("altitude", DataType::Float32, false),
        Field::new("demand_mbps", DataType::Float32, false),
    ]));
    let col = |f: &dyn Fn(usize) -> f32| Arc::new(Float32Array::from_iter_values((0..rows).map(f))) as arrow::array::ArrayRef;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            col(&|r| -100.0 + entity(r) as f32),
            col(&|r| (shard * GFB_E + epoch(r)) as f32),
            col(&|_| 1000.0 * shard as f32),
            col(&|r| (shard * 10_000 + epoch(r) * 100 + entity(r)) as f32),
        ],
    )
    .unwrap();
    encode_shard_v3(&batch, GFB_E, GFB_N).unwrap().to_vec()
}

// ── Multi-epoch streaming, every format: SHD4 windows of `MULTI_E` epochs ────────

pub const MULTI_E: u32 = 6; // epochs per file (`live.shardEpochs`)
pub const MULTI_INTERVAL: u64 = 10; // seconds per epoch (`live.epochInterval`)
/// Index of the first window (`window_start / shardInterval`): a streaming manifest's
/// epochs are absolute (start 0), so window `w`'s first epoch is `w × MULTI_E` and
/// `_epoch_start = START + (epoch − first epoch of window 0) × MULTI_INTERVAL`.
pub const MULTI_W0: u64 = START / (MULTI_INTERVAL * MULTI_E as u64);
pub const MULTI_FORMATS: [&str; 4] = ["gfb", "h3f", "dgf", "mfb"];
/// Each window's entities in file order: the order differs between the files, and
/// entities 2 and 4 leave and 5 joins in the second (so it has its own entity count).
pub const MULTI_ENTITIES: [&[u32]; 2] = [&[0, 1, 2, 3, 4], &[5, 3, 1, 0]];
/// The one missing sample (a null `value`): window, entity, epoch within the file.
pub const MULTI_MISSING: (usize, u32, u32) = (1, 3, 2);
pub const REGIONS: [&str; 3] = ["north", "south", "east"];
/// Identity of entity `k`: H3F `h3_cell_id = H3_BASE + k`, DGF `_dg_cell_id = DGF_BASE + k`.
pub const H3_BASE: u64 = 0x0852_8340_0000_0000;
pub const DGF_BASE: u64 = 1000;

/// Global epoch of window `w`'s first epoch (the `firstEpoch` it is loaded at).
pub fn multi_first_epoch(window: usize) -> u64 {
    (MULTI_W0 + window as u64) * MULTI_E as u64
}

/// `value` of entity `k` at epoch `rel` (counted from window 0's first epoch).
pub fn multi_value(k: u32, rel: u32) -> f64 {
    (k * 100 + rel) as f64
}

/// SQL predicate selecting entity `k` by the format's identity column (never by row).
pub fn multi_key_sql(format: &str, k: u32) -> String {
    match format {
        "h3f" => format!("h3_cell_id = {}", H3_BASE + k as u64),
        "dgf" => format!("_dg_cell_id = {}", DGF_BASE + k as u64),
        _ => format!("tail = 'ent-{k}'"),
    }
}

/// A FlexStream-style streaming manifest for `format` (gfb, h3f, dgf, mfb).
pub fn multi_manifest(format: &str) -> String {
    let mut m = serde_json::json!({
        "format": format!("{format}-streaming"),
        "live": {
            "epochInterval": MULTI_INTERVAL,
            "shardEpochs": MULTI_E,
            "shardInterval": MULTI_INTERVAL * MULTI_E as u64,
            "filePattern": format!("multi-{format}-w{{window_start}}.shd4"),
        },
        "columns": [
            { "name": "region", "type": "string", "temporal": false },
            { "name": "value", "type": "float64", "temporal": true },
        ],
    });
    if format == "gfb" || format == "mfb" {
        m["entityKey"] = serde_json::json!({ "name": "tail", "type": "string" });
    }
    if format == "gfb" {
        m["geometryType"] = 1.into();
        m["hasAltitude"] = true.into();
    }
    m.to_string()
}

/// Window `window`'s file: `MULTI_E` epochs × its entities, epoch-major. The identity
/// and static columns repeat every epoch; GFB positions move (latitude = epoch).
pub fn multi_file(format: &str, window: usize) -> Vec<u8> {
    let ents = MULTI_ENTITIES[window];
    let n = ents.len();
    let rows = n * MULTI_E as usize;
    let entity = |r: usize| ents[r % n];
    let local = |r: usize| (r / n) as u32;
    let rel = |r: usize| window as u32 * MULTI_E + local(r);
    let missing = |r: usize| (window, entity(r), local(r)) == MULTI_MISSING;
    let mut fields = Vec::new();
    let mut columns: Vec<arrow::array::ArrayRef> = Vec::new();
    match format {
        "h3f" => {
            fields.push(Field::new("h3_cell_id", DataType::UInt64, false));
            columns.push(Arc::new(arrow::array::UInt64Array::from_iter_values((0..rows).map(|r| H3_BASE + entity(r) as u64))));
        }
        "dgf" => {
            fields.push(Field::new("_dg_cell_id", DataType::UInt64, false));
            columns.push(Arc::new(arrow::array::UInt64Array::from_iter_values((0..rows).map(|r| DGF_BASE + entity(r) as u64))));
        }
        _ => {
            fields.push(Field::new("tail", DataType::Utf8, false));
            columns.push(Arc::new(StringArray::from_iter_values((0..rows).map(|r| format!("ent-{}", entity(r))))));
        }
    }
    if format == "gfb" {
        let f64s = |f: &dyn Fn(usize) -> f64| Arc::new(arrow::array::Float64Array::from_iter_values((0..rows).map(f)));
        for (name, col) in [
            ("longitude", f64s(&|r| -100.0 + entity(r) as f64)),
            ("latitude", f64s(&|r| rel(r) as f64)),
            ("altitude", f64s(&|_| 10_000.0)),
        ] {
            fields.push(Field::new(name, DataType::Float64, false));
            columns.push(col);
        }
    }
    fields.push(Field::new("region", DataType::Utf8, false));
    columns.push(Arc::new(StringArray::from_iter_values((0..rows).map(|r| REGIONS[entity(r) as usize % 3]))));
    fields.push(Field::new("value", DataType::Float64, true));
    columns.push(Arc::new(arrow::array::Float64Array::from_iter(
        (0..rows).map(|r| (!missing(r)).then(|| multi_value(entity(r), rel(r)))),
    )));
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    encode_shard_v4(&batch, MULTI_E, n as u32, &EncodeOptionsV4::default()).unwrap().to_vec()
}
