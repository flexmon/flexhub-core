//! Generate local test data for DGFlex (DGF) format.
//!
//! Creates SHD3 `.shard` files under `flexdb/test-data/test-dgf-cells/`
//! with a matching `test_dgf_cells.manifest.json`.
//! The E2E tests load these fixtures via `catalogs/catalog-dgf-test.yaml`.
//!
//! Run: cargo test --test gen_dgf_test_data -- --nocapture

use std::sync::Arc;
use std::io::Write;
use std::path::PathBuf;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flex_format::encode_shard_v3::encode_shard_v3;

const NUM_CELLS: usize = 200;
const EPOCH_COUNT: u32 = 60;
const EPOCH_INTERVAL: u32 = 60; // 1-minute epochs
const START_TS: u64 = 1_774_312_800; // 2026-05-22 epoch base (matches H3F test data)

fn test_data_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-data")
        .join("test-dgf-cells")
}

/// Generate DGF test fixture files:
/// - One base shard: `_dg_cell_id` (UInt64) + `region` (Utf8) + `cell_uid` (UInt32)
/// - 60 per-epoch shard files: 5 float32 temporal columns
///   (demand_mbps, capacity_mbps, served_pct, unmet_mbps, population)
///
/// Each shard covers 1 epoch × 200 cells, named `test_dgf-w{timestamp}.shard`.
#[test]
fn generate_dgf_test_data() {
    let dir = test_data_dir();
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // ── Base file: _dg_cell_id + region + cell_uid ──
    let dg_ids: Vec<u64> = (0..NUM_CELLS).map(|i| 300_000_u64 + i as u64).collect();
    let regions = ["north", "south", "east", "west"];
    let region_vals: Vec<String> = (0..NUM_CELLS)
        .map(|i| regions[i % 4].to_string())
        .collect();
    let cell_uids: Vec<u32> = (0..NUM_CELLS as u32).map(|i| 10_000 + i).collect();

    let base_schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        Field::new("region",      DataType::Utf8,   false),
        Field::new("cell_uid",    DataType::UInt32, false),
    ]));
    let base_batch = RecordBatch::try_new(base_schema, vec![
        Arc::new(UInt64Array::from(dg_ids)),
        Arc::new(StringArray::from(region_vals)),
        Arc::new(UInt32Array::from(cell_uids)),
    ]).unwrap();

    let base_encoded = encode_shard_v3(&base_batch, 0, NUM_CELLS as u32).unwrap();
    let base_fname = "test_dgf_cells_base.shard";
    std::fs::File::create(dir.join(base_fname))
        .unwrap()
        .write_all(&base_encoded)
        .unwrap();
    println!("  wrote {} ({} bytes) — base", base_fname, base_encoded.len());

    // ── Per-epoch shard files (1 epoch each, 5 temporal columns) ──
    let temporal_schema = Arc::new(Schema::new(vec![
        Field::new("demand_mbps",   DataType::Float32, false),
        Field::new("capacity_mbps", DataType::Float32, false),
        Field::new("served_pct",    DataType::Float32, false),
        Field::new("unmet_mbps",    DataType::Float32, false),
        Field::new("population",    DataType::Float32, false),
    ]));

    for epoch in 0..EPOCH_COUNT {
        let ts = START_TS + epoch as u64 * EPOCH_INTERVAL as u64;

        let demand:   Vec<f32> = (0..NUM_CELLS).map(|i| 10.0 + i as f32 * 0.1 + epoch as f32 * 0.01).collect();
        let capacity: Vec<f32> = (0..NUM_CELLS).map(|i| 100.0 + i as f32 * 0.5 + epoch as f32 * 0.05).collect();
        let served:   Vec<f32> = (0..NUM_CELLS).map(|i| 80.0 + (i as f32 % 20.0) + epoch as f32 * 0.1).collect();
        let unmet:    Vec<f32> = (0..NUM_CELLS).map(|i| 2.0 + i as f32 * 0.01 + epoch as f32 * 0.001).collect();
        let pop:      Vec<f32> = (0..NUM_CELLS).map(|i| 1000.0 + i as f32 * 5.0).collect();

        let shard_batch = RecordBatch::try_new(temporal_schema.clone(), vec![
            Arc::new(Float32Array::from(demand)),
            Arc::new(Float32Array::from(capacity)),
            Arc::new(Float32Array::from(served)),
            Arc::new(Float32Array::from(unmet)),
            Arc::new(Float32Array::from(pop)),
        ]).unwrap();

        // epoch_count=1 → this shard covers exactly 1 epoch
        let encoded = encode_shard_v3(&shard_batch, 1, NUM_CELLS as u32).unwrap();
        let fname = format!("test_dgf-w{}.shard", ts);
        std::fs::File::create(dir.join(&fname))
            .unwrap()
            .write_all(&encoded)
            .unwrap();

        if epoch == 0 || epoch == EPOCH_COUNT - 1 {
            println!("  wrote {} ({} bytes) — epoch {}", fname, encoded.len(), epoch);
        }
    }

    println!(
        "✓ DGF: {} cells × {} epochs → {} (base + {} shard files)",
        NUM_CELLS, EPOCH_COUNT, dir.display(), EPOCH_COUNT
    );
}

/// Write the manifest JSON for the DGF test fixture.
///
/// Lists all 60 per-epoch shard files in the `shards` array.
/// Format: "dgflex-sharded", epochInterval=60, startTimestamp=START_TS.
#[test]
fn generate_dgf_manifest() {
    let dir = test_data_dir();
    std::fs::create_dir_all(&dir).unwrap();

    // Build shards array: one entry per epoch
    let shards: Vec<serde_json::Value> = (0..EPOCH_COUNT)
        .map(|epoch| {
            let ts = START_TS + epoch as u64 * EPOCH_INTERVAL as u64;
            serde_json::json!({
                "file": format!("test_dgf-w{}.shard", ts),
                "epochs": [epoch, epoch],
                "epochCount": 1
            })
        })
        .collect();

    let manifest = serde_json::json!({
        "format": "dgflex-sharded",
        "version": 3,
        "base": "test_dgf_cells_base.shard",
        "cellCount": NUM_CELLS,
        "epochCount": EPOCH_COUNT,
        "epochInterval": EPOCH_INTERVAL,
        "startTimestamp": START_TS,
        "combinedShards": false,
        "columns": [
            { "name": "_dg_cell_id",   "type": "uint64",  "temporal": false },
            { "name": "region",        "type": "string",  "temporal": false },
            { "name": "cell_uid",      "type": "uint32",  "temporal": false },
            { "name": "demand_mbps",   "type": "float32", "temporal": true  },
            { "name": "capacity_mbps", "type": "float32", "temporal": true  },
            { "name": "served_pct",    "type": "float32", "temporal": true  },
            { "name": "unmet_mbps",    "type": "float32", "temporal": true  },
            { "name": "population",    "type": "float32", "temporal": true  }
        ],
        "temporalAttributes": [
            { "name": "demand_mbps",   "shards": &shards },
            { "name": "capacity_mbps", "shards": &shards },
            { "name": "served_pct",    "shards": &shards },
            { "name": "unmet_mbps",    "shards": &shards },
            { "name": "population",    "shards": &shards }
        ]
    });

    let manifest_path = dir.join("test_dgf_cells.manifest.json");
    std::fs::write(&manifest_path, serde_json::to_string_pretty(&manifest).unwrap()).unwrap();

    println!("✓ DGF manifest → {}", manifest_path.display());
    println!("  format: dgflex-sharded, {} cells, {} epochs, interval {}s",
             NUM_CELLS, EPOCH_COUNT, EPOCH_INTERVAL);
}

// ═══════════════════════════════════════════════════════════════
// Row-level DGF fixture
//
// 10 unique cells, 5 data rows per cell = 50 total rows.
// _dg_cell_id repeats across rows; _cell_index maps each row to
// its parent cell. Manifest declares isRowLevel: true.
// ═══════════════════════════════════════════════════════════════

const RL_CELLS: usize    = 10;
const RL_ROWS_PER: usize = 5;
const RL_ROWS: usize     = RL_CELLS * RL_ROWS_PER;
const RL_EPOCHS: u32     = 3;
const RL_INTERVAL: u32   = 300;
const RL_START_TS: u64   = 1_774_312_800;

fn row_level_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-data")
        .join("test-dgf-row-level")
}

/// Generate row-level DGF fixture files.
///
/// - Base file: 50 rows with `_dg_cell_id` (repeated), `_cell_index`, `category`
/// - 3 per-epoch temporal shards: `demand_mbps` per row
/// - Manifest: cellCount=10, rowCount=50, isRowLevel=true
#[test]
fn generate_dgf_row_level_test_data() {
    let dir = row_level_dir();
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // Cell IDs: 10 unique cells, each repeated 5 times for their rows
    let dg_ids: Vec<u64> = (0..RL_CELLS)
        .flat_map(|c| std::iter::repeat(300_100_u64 + c as u64).take(RL_ROWS_PER))
        .collect();

    // _cell_index: maps each row back to its parent cell (0-9)
    let cell_indices: Vec<u32> = (0..RL_CELLS)
        .flat_map(|c| std::iter::repeat(c as u32).take(RL_ROWS_PER))
        .collect();

    // Static column: category per row
    let categories: Vec<String> = (0..RL_ROWS)
        .map(|i| ["urban", "suburban", "rural"][i % 3].to_string())
        .collect();

    // ── Base file (epochCount=0, entityCount=RL_ROWS) ──
    let base_schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id",  DataType::UInt64, false),
        Field::new("_cell_index",  DataType::UInt32, false),
        Field::new("category",     DataType::Utf8,   false),
    ]));
    let base_batch = RecordBatch::try_new(base_schema, vec![
        Arc::new(UInt64Array::from(dg_ids.clone())),
        Arc::new(UInt32Array::from(cell_indices)),
        Arc::new(StringArray::from(categories)),
    ]).unwrap();

    let base_encoded = encode_shard_v3(&base_batch, 0, RL_ROWS as u32).unwrap();
    let base_fname = "row_level_base.shard";
    std::fs::File::create(dir.join(base_fname))
        .unwrap()
        .write_all(&base_encoded)
        .unwrap();
    println!("  wrote {} ({} bytes) — row-level base ({} rows, {} cells)",
             base_fname, base_encoded.len(), RL_ROWS, RL_CELLS);

    // ── Temporal shards (one per epoch, RL_ROWS rows each) ──
    let temporal_schema = Arc::new(Schema::new(vec![
        Field::new("demand_mbps", DataType::Float32, false),
    ]));

    let mut shard_entries = vec![];
    for epoch in 0..RL_EPOCHS {
        let ts = RL_START_TS + epoch as u64 * RL_INTERVAL as u64;
        let demand: Vec<f32> = (0..RL_ROWS)
            .map(|r| 5.0 * (r / RL_ROWS_PER) as f32 + epoch as f32 + r as f32 * 0.1)
            .collect();

        let shard_batch = RecordBatch::try_new(temporal_schema.clone(), vec![
            Arc::new(Float32Array::from(demand)),
        ]).unwrap();

        let encoded = encode_shard_v3(&shard_batch, 1, RL_ROWS as u32).unwrap();
        let fname = format!("row_level-w{}.shard", ts);
        std::fs::File::create(dir.join(&fname))
            .unwrap()
            .write_all(&encoded)
            .unwrap();
        println!("  wrote {} ({} bytes) — epoch {}", fname, encoded.len(), epoch);

        shard_entries.push(serde_json::json!({
            "file": fname,
            "epochs": [epoch, epoch],
            "epochCount": 1
        }));
    }

    // ── Manifest ──
    let manifest = serde_json::json!({
        "format": "dgflex-sharded",
        "shardFormat": "v3",
        "version": 3,
        "cellCount": RL_CELLS,
        "rowCount": RL_ROWS,
        "isRowLevel": true,
        "epochCount": RL_EPOCHS,
        "epochInterval": RL_INTERVAL,
        "startTimestamp": RL_START_TS,
        "base": base_fname,
        "combinedShards": true,
        "columns": [
            { "name": "_dg_cell_id", "type": "uint64",  "temporal": false },
            { "name": "_cell_index", "type": "uint32",  "temporal": false },
            { "name": "category",    "type": "string",  "temporal": false },
            { "name": "demand_mbps", "type": "float32", "temporal": true  }
        ],
        "temporalAttributes": [{ "name": "demand_mbps" }],
        "shards": shard_entries
    });

    let manifest_path = dir.join("row_level.manifest.json");
    std::fs::write(&manifest_path, serde_json::to_string_pretty(&manifest).unwrap()).unwrap();

    println!("✓ DGF row-level: {} cells × {} rows/cell = {} total rows, {} epochs → {}",
             RL_CELLS, RL_ROWS_PER, RL_ROWS, RL_EPOCHS, dir.display());
}
