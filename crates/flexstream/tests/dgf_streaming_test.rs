//! DGF streaming output, end to end: epoch windows go through FlexStream's merge
//! writer (multi-epoch assembler, or one file per window), the manifest comes from
//! `StreamingManifest::from_config`, and both are read back with flex-format's DGF
//! reader and through FlexDB's DGF provider.
//!
//! Fixture: three DGGRID cells whose id arrives as int64 `dg_cell_id`
//! (`dgf.cell_id_column`), a static `region` and a temporal `pressure`. Each 60 s
//! file holds six 10 s epochs; the second file lists the cells in a different order,
//! and cell 0 has no sample in its third epoch (a null).

use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Float32Type, Schema, UInt64Type};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use flex_format::common::fnv1a_hash;
use flex_format::decode_shard_v3::{load_columns_selective_with_index, read_shard_index, AsyncShardReader};
use flexstream::config::pipeline::{ManifestConfig, OutputConfig};
use flexstream::engine::merge::{merge_writer_loop, MergeBatch, MergeCollector, MultiEpochShards};
use flexstream::metrics::prometheus::FlexStreamMetrics;
use flexstream::sink::flex_encoder::ShardOutput;
use flexstream::sink::gcs_writer::GcsWriter;
use flexstream::sink::manifest::StreamingManifest;
use tempfile::tempdir;
use tokio::sync::mpsc;

/// Pipeline and table name: files are `wx-w{window_start}.shd4`.
const NAME: &str = "wx";
/// First window start, on the 60 s shard grid.
const START: i64 = 29_833_334 * 60;
const FIRST_EPOCH: u64 = START as u64 / 10;
/// The cells' DGGRID ids (as the input carries them, int64) and regions.
const CELLS: [i64; 3] = [4021, 17, 900];
const REGIONS: [&str; 3] = ["north", "south", "east"];
const GRID: &str = "/data/grid/pressure_grid.manifest.json";

fn config(shard_period: &str) -> OutputConfig {
    let output: OutputConfig = serde_yaml::from_str(&format!(
        "format: dgf\ngcs_bucket: /unused\nshard_period: {shard_period}\nepoch_interval: 10s\nmerge_partitions: true\n\
         dgf: {{ cell_id_column: dg_cell_id, grid: {GRID} }}\n\
         static_columns: [{{ name: region, type: string }}]\n\
         temporal_columns: [{{ name: pressure, type: float32 }}]\n"
    ))
    .unwrap();
    output.validate().unwrap();
    output
}

/// Cell order of the file holding relative epoch `rel` (second file: reordered).
fn order(rel: u64) -> [usize; 3] {
    if rel < 6 { [0, 1, 2] } else { [2, 0, 1] }
}

/// `pressure` of cell `i` at relative epoch `rel`; None = missing sample.
fn expected(i: usize, rel: u64) -> Option<f32> {
    if rel == 8 && i == 0 { None } else { Some(1000.0 + rel as f32 * 10.0 + i as f32) }
}

/// One epoch window as the pipeline delivers it. With `omit_missing`, a missing
/// sample is an absent row (the assembler nulls it); otherwise a null value.
fn epoch_batch(rel: u64, omit_missing: bool) -> RecordBatch {
    let rows: Vec<usize> = order(rel).into_iter().filter(|&i| !omit_missing || expected(i, rel).is_some()).collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("dg_cell_id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, false),
            Field::new("pressure", DataType::Float32, true),
        ])),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|&i| CELLS[i]).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|&i| REGIONS[i]).collect::<Vec<_>>())),
            Arc::new(Float32Array::from(rows.iter().map(|&i| expected(i, rel)).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

/// Run FlexStream's merge writer over 12 epoch windows and write the manifest;
/// returns the shard files written, sorted.
async fn write_dataset(dir: &std::path::Path, output: &OutputConfig, omit_missing: bool) -> Vec<String> {
    let gcs = Arc::new(GcsWriter::new(dir.to_str().unwrap()).await.unwrap());
    let (tx, rx) = mpsc::channel(64);
    let collector = MergeCollector::new(tx);
    let format = ShardOutput::from_output_config(output).unwrap();
    tokio::spawn(merge_writer_loop(
        rx, gcs, format, false, NAME.to_string(), Arc::new(AtomicUsize::new(1)), output.shard_period_secs(),
        Arc::new(FlexStreamMetrics::new(NAME)), None, output.declared_columns(), false, 0,
        MultiEpochShards::from_output_config(output),
    ));
    for rel in 0..12u64 {
        let batch = epoch_batch(rel, omit_missing);
        collector.submit(MergeBatch {
            window_start: START + rel as i64 * 10, shard_idx: 0, partition: 0, table_name: NAME.to_string(),
            row_count: batch.num_rows() as u32, batch, is_completion_signal: true,
        }).await.unwrap();
    }
    let mcfg = ManifestConfig { live_ttl: "1h".into(), merged_interval: "1h".into(), merged_ttl: "24h".into(), base: None };
    StreamingManifest::from_config(NAME, NAME, output, &mcfg, None)
        .write_to_file(dir.join(format!("{NAME}.manifest.json")).to_str().unwrap())
        .unwrap();

    let want = if output.multi_epoch_shards() { 2 } else { 12 };
    for _ in 0..100 {
        let mut files: Vec<String> = std::fs::read_dir(dir).unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|f| f.ends_with(".shd4"))
            .collect();
        if files.len() >= want {
            files.sort();
            return files;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("expected {want} shard files in {dir:?}");
}

struct Mem(Vec<u8>);

#[async_trait::async_trait]
impl AsyncShardReader for Mem {
    async fn read_range(&self, _path: &str, offset: u64, len: u64) -> anyhow::Result<Vec<u8>> {
        Ok(self.0[offset as usize..(offset + len) as usize].to_vec())
    }
}

/// Read a shard file with flex-format's DGF reader, as FlexDB does: header counts,
/// raw `_dg_cell_id` type, then one record batch per epoch from the manifest's columns.
fn read_dgf_file(path: &std::path::Path, manifest: &serde_json::Value, first_epoch: u64) -> (u32, u32, Vec<RecordBatch>) {
    let mem = Mem(std::fs::read(path).unwrap());
    let idx = futures::executor::block_on(read_shard_index(&mem, "")).unwrap();
    let hashes: Vec<u32> = idx.columns.iter().map(|c| fnv1a_hash(&c.name)).collect();
    let mut map = futures::executor::block_on(load_columns_selective_with_index(&mem, "", &hashes, &idx)).unwrap();
    let cols: Vec<(String, ArrayRef)> =
        idx.columns.iter().map(|c| (c.name.clone(), map.remove(&fnv1a_hash(&c.name)).unwrap())).collect();
    let id = &cols.iter().find(|(n, _)| n == "_dg_cell_id").expect("cell id column").1;
    assert_eq!(id.data_type(), &DataType::UInt64, "_dg_cell_id is stored uint64");
    assert!(cols.iter().all(|(n, _)| n != "dg_cell_id"), "the input column is renamed");

    let specs: Vec<(String, String, bool)> = manifest["columns"].as_array().unwrap().iter()
        .map(|c| (c["name"].as_str().unwrap().into(), c["type"].as_str().unwrap().into(), c["temporal"].as_bool().unwrap()))
        .collect();
    let data = flex_format::dgflex::DgfData::from_manifest_skeleton(&specs);
    let tv: Vec<(&str, ArrayRef)> = cols.iter().map(|(n, a)| (n.as_str(), a.clone())).collect();
    let batches = (0..idx.epoch_count as usize)
        .map(|e| flex_format::dgflex::dgf_to_record_batch_with_count(
            &data, (first_epoch + e as u64) as u32, e, Some(&tv), 0, 10, None, Some(idx.entity_count as usize),
        ).unwrap())
        .collect();
    (idx.epoch_count, idx.entity_count, batches)
}

/// An epoch's batch holds the file's cells in its own order, with their values.
fn assert_epoch(b: &RecordBatch, rel: u64, cells: &[usize]) {
    let ids = b.column_by_name("_dg_cell_id").unwrap().as_primitive::<UInt64Type>();
    assert_eq!(ids.values().to_vec(), cells.iter().map(|&i| CELLS[i] as u64).collect::<Vec<_>>(), "epoch {rel}: cell order");
    let p = b.column_by_name("pressure").unwrap().as_primitive::<Float32Type>();
    let region = arrow::compute::cast(b.column_by_name("region").unwrap(), &DataType::Utf8).unwrap();
    for (row, &i) in cells.iter().enumerate() {
        assert_eq!(p.is_valid(row).then(|| p.value(row)), expected(i, rel), "epoch {rel} cell {i}");
        assert_eq!(region.as_string::<i32>().value(row), REGIONS[i], "static repeated per epoch");
    }
}

async fn query(provider: Arc<dyn TableProvider>, sql: &str) -> Vec<RecordBatch> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

/// FlexDB over the written directory and manifest: one `_epoch` per epoch, three
/// cells each, the null, and values found by cell id (not row).
async fn assert_flexdb(dir: &std::path::Path) {
    let m = flexdb::catalog::manifest::FlexManifest::from_file(&dir.join(format!("{NAME}.manifest.json"))).unwrap();
    let prefixes = m.live_file_prefixes(NAME);
    let store = flexdb::storage::FlexStore::from_uri(dir.to_str().unwrap()).unwrap();
    let p: Arc<dyn TableProvider> = Arc::new(
        flexdb::provider::dgf_provider::DgfTableProvider::from_manifest(m, String::new(), store, prefixes).await.unwrap(),
    );
    let range = format!("_epoch BETWEEN {FIRST_EPOCH} AND {}", FIRST_EPOCH + 11);
    let per_epoch = query(p.clone(), &format!(
        "SELECT _epoch AS e, count(*), count(pressure) FROM t WHERE {range} GROUP BY _epoch ORDER BY _epoch"
    )).await;
    let col = |i: usize| -> Vec<i64> {
        per_epoch.iter().flat_map(|b| {
            arrow::compute::cast(b.column(i), &DataType::Int64).unwrap().as_primitive::<arrow::datatypes::Int64Type>().values().to_vec()
        }).collect()
    };
    assert_eq!(col(0), (FIRST_EPOCH as i64..FIRST_EPOCH as i64 + 12).collect::<Vec<_>>(), "one _epoch per epoch");
    assert_eq!(col(1), vec![3; 12], "three cells per epoch");
    assert_eq!(col(2), (0..12).map(|rel| if rel == 8 { 2 } else { 3 }).collect::<Vec<_>>(), "the missing sample is null");

    for rel in [1u64, 7, 8] {
        for i in 0..3 {
            let rows = query(p.clone(), &format!(
                "SELECT pressure, region FROM t WHERE _epoch = {} AND _dg_cell_id = {}", FIRST_EPOCH + rel, CELLS[i]
            )).await;
            let b = rows.iter().find(|b| b.num_rows() > 0).expect("one row per cell");
            assert_eq!(b.num_rows(), 1);
            let v = b.column(0).as_primitive::<Float32Type>();
            assert_eq!(v.is_valid(0).then(|| v.value(0)), expected(i, rel), "epoch {rel} cell {i}");
            let region = arrow::compute::cast(b.column(1), &DataType::Utf8).unwrap();
            assert_eq!(region.as_string::<i32>().value(0), REGIONS[i]);
        }
    }
}

#[tokio::test]
async fn dgf_multi_epoch_streaming_files() {
    let dir = tempdir().unwrap();
    let output = config("60s");
    assert!(output.multi_epoch_shards());
    let files = write_dataset(dir.path(), &output, true).await;
    assert_eq!(files, vec![format!("{NAME}-w{START}.shd4"), format!("{NAME}-w{}.shd4", START + 60)]);

    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join(format!("{NAME}.manifest.json"))).unwrap()).unwrap();
    assert_eq!(manifest["format"], "dgf-streaming");
    assert_eq!(manifest["entityKey"], serde_json::json!({ "name": "_dg_cell_id", "type": "uint64" }));
    assert_eq!(manifest["grid"], GRID);
    assert_eq!(manifest["live"]["filePattern"], format!("{NAME}-w{{window_start}}.shd4"));
    assert_eq!((manifest["live"]["shardEpochs"].as_u64(), manifest["live"]["shardInterval"].as_u64()), (Some(6), Some(60)));

    for (w, file) in files.iter().enumerate() {
        let (epochs, n, batches) = read_dgf_file(&dir.path().join(file), &manifest, FIRST_EPOCH + 6 * w as u64);
        assert_eq!((epochs, n), (6, 3), "{file}: six epochs of three cells");
        for (e, b) in batches.iter().enumerate() {
            let rel = 6 * w as u64 + e as u64;
            assert_epoch(b, rel, &order(rel));
        }
    }
    assert_flexdb(dir.path()).await;
}

#[tokio::test]
async fn dgf_single_epoch_streaming_files() {
    let dir = tempdir().unwrap();
    let output = config("10s");
    assert!(!output.multi_epoch_shards());
    let files = write_dataset(dir.path(), &output, false).await;
    assert_eq!(files.len(), 12, "one file per 10 s window");

    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join(format!("{NAME}.manifest.json"))).unwrap()).unwrap();
    assert_eq!(manifest["format"], "dgf-streaming");
    assert_eq!(manifest["entityKey"]["name"], "_dg_cell_id");
    assert!(manifest["live"].get("shardEpochs").is_none(), "one epoch per file");

    for rel in [0u64, 7, 8] {
        let file = dir.path().join(format!("{NAME}-w{}.shd4", START + rel as i64 * 10));
        let (epochs, n, batches) = read_dgf_file(&file, &manifest, FIRST_EPOCH + rel);
        assert_eq!((epochs, n), (1, 3));
        assert_epoch(&batches[0], rel, &order(rel));
    }
    assert_flexdb(dir.path()).await;
}
