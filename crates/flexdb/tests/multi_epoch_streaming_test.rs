//! Streaming datasets whose files hold several epochs (`live.shardEpochs`), for
//! every format: FlexDB discovers the files on the shard grid, gives each epoch
//! its own `_epoch` / `_epoch_start`, takes the file's entity count from the
//! file (rows / epochs), and keeps each file's own entity order.
//!
//! Fixture: two 60 s files of six 10 s epochs, three entities each, written in
//! a different entity order per file; entity `s1` has no sample in the third
//! epoch of the second file (a null value).

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use flexdb::catalog::manifest::FlexManifest;
use flexdb::storage::FlexStore;
use flex_format::shard_v4::{encode_shard_v4, EncodeOptionsV4};

const EPOCHS: usize = 6;
const N: usize = 3;
/// Epoch of the first file's first epoch: 1791663300 s / 10 s.
const FIRST_EPOCH: u64 = 179_166_330;

/// Entity order of each file.
fn order(file: usize) -> [usize; N] {
    if file == 0 { [0, 1, 2] } else { [2, 0, 1] }
}

/// The value written for `entity` at absolute epoch `epoch` (None = missing sample).
fn expected(entity: usize, epoch: u64) -> Option<f64> {
    let local = epoch - FIRST_EPOCH;
    if local == 8 && entity == 1 { None } else { Some((local * 10 + entity as u64) as f64) }
}

/// Write the two files with `ident(entity) -> identity column` for this format.
fn write_files(dir: &std::path::Path, ident: &dyn Fn(&[usize]) -> Vec<(&'static str, ArrayRef)>) {
    for file in 0..2 {
        let rows: Vec<(u64, usize)> = (0..EPOCHS)
            .flat_map(|e| order(file).into_iter().map(move |i| (FIRST_EPOCH + (file * EPOCHS + e) as u64, i)))
            .collect();
        let entities: Vec<usize> = rows.iter().map(|&(_, i)| i).collect();
        let value: ArrayRef = Arc::new(Float64Array::from(rows.iter().map(|&(e, i)| expected(i, e)).collect::<Vec<_>>()));
        let mut cols = ident(&entities);
        cols.push(("value", value));
        let fields: Vec<Field> = cols.iter().map(|(n, a)| Field::new(*n, a.data_type().clone(), true)).collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols.into_iter().map(|(_, a)| a).collect()).unwrap();
        let bytes = encode_shard_v4(&batch, EPOCHS as u32, N as u32, &EncodeOptionsV4::default()).unwrap();
        let ts = (FIRST_EPOCH as usize + file * EPOCHS) * 10;
        std::fs::write(dir.join(format!("t-w{ts}.shd4")), &bytes).unwrap();
    }
}

fn manifest(format: &str, columns: &str, extra: &str) -> FlexManifest {
    serde_json::from_str(&format!(
        r#"{{"format": "{format}", "version": 2, "startTimestamp": 0,
            "live": {{"epochInterval": 10, "shardEpochs": 6, "shardInterval": 60, "ttl": "1h",
                      "filePattern": "t-w{{window_start}}.shd4"}},
            "columns": [{columns}, {{"name": "value", "type": "f64", "temporal": true}}] {extra}}}"#
    ))
    .unwrap()
}

async fn query(provider: Arc<dyn TableProvider>, sql: &str) -> Vec<RecordBatch> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

fn u64s(batches: &[RecordBatch], col: usize) -> Vec<u64> {
    batches.iter().flat_map(|b| {
        let a = arrow::compute::cast(b.column(col), &DataType::UInt64).unwrap();
        a.as_primitive::<arrow::datatypes::UInt64Type>().iter().map(|v| v.unwrap_or(u64::MAX)).collect::<Vec<_>>()
    }).collect()
}

const RANGE: &str = "_epoch BETWEEN 179166330 AND 179166341";

/// Per-epoch counts, `_epoch_start`, values by entity key and the null — the
/// same assertions for every format; `key` renders the entity's key in SQL.
async fn assert_dataset(provider: Arc<dyn TableProvider>, key_col: &str, key_of: &dyn Fn(usize) -> String) {
    let per_epoch = query(provider.clone(), &format!(
        "SELECT _epoch, count(*), count(value), CAST(min(_epoch_start) AS BIGINT) \
         FROM t WHERE {RANGE} GROUP BY _epoch ORDER BY _epoch"
    )).await;
    let epochs = u64s(&per_epoch, 0);
    assert_eq!(epochs, (FIRST_EPOCH..FIRST_EPOCH + 12).collect::<Vec<_>>(), "one _epoch per epoch, no overlap");
    assert_eq!(u64s(&per_epoch, 1), vec![N as u64; 12], "N rows per epoch");
    let valid: Vec<u64> = (0..12).map(|e| if e == 8 { 2 } else { 3 }).collect();
    assert_eq!(u64s(&per_epoch, 2), valid, "the missing sample is null");
    let starts: Vec<u64> = epochs.iter().map(|e| e * 10).collect();
    assert_eq!(u64s(&per_epoch, 3), starts, "_epoch_start = epoch × epochInterval");

    // Values follow the entity key, not the row index (file 1 is reordered).
    for epoch in [FIRST_EPOCH + 1, FIRST_EPOCH + 7, FIRST_EPOCH + 8] {
        for entity in 0..N {
            let rows = query(provider.clone(), &format!(
                "SELECT value FROM t WHERE _epoch = {epoch} AND {key_col} = {}", key_of(entity)
            )).await;
            let got: Vec<Option<f64>> = rows.iter().flat_map(|b| {
                b.column(0).as_primitive::<arrow::datatypes::Float64Type>().iter().collect::<Vec<_>>()
            }).collect();
            assert_eq!(got, vec![expected(entity, epoch)], "epoch {epoch} entity {entity}");
        }
    }

    // COUNT(*)-only scan (header-only path) counts one row per entity per epoch.
    let total = query(provider, &format!("SELECT count(*) FROM t WHERE {RANGE}")).await;
    assert_eq!(u64s(&total, 0), vec![(12 * N) as u64]);
}

fn local_store(dir: &tempfile::TempDir) -> FlexStore {
    FlexStore::from_uri(dir.path().to_str().unwrap()).unwrap()
}

fn prefixes() -> Vec<String> {
    vec!["t-w".to_string()]
}

#[tokio::test]
async fn mfb_streaming_multi_epoch_files() {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), &|ents| vec![(
        "sensor_id",
        Arc::new(StringArray::from(ents.iter().map(|i| format!("s{i}")).collect::<Vec<_>>())) as ArrayRef,
    )]);
    let m = manifest(
        "mfb-streaming",
        r#"{"name": "sensor_id", "type": "string", "temporal": true}"#,
        r#", "entityKey": {"name": "sensor_id", "type": "string"}"#,
    );
    let p = flexdb::provider::mfb_provider::MfbTableProvider::from_manifest(m, String::new(), local_store(&dir), prefixes())
        .await.unwrap();
    assert_dataset(Arc::new(p), "sensor_id", &|i| format!("'s{i}'")).await;
}

#[tokio::test]
async fn h3f_streaming_multi_epoch_files() {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), &|ents| vec![(
        "h3_cell_id",
        Arc::new(UInt64Array::from(ents.iter().map(|&i| 900 + i as u64).collect::<Vec<_>>())) as ArrayRef,
    )]);
    let m = manifest("h3flex-streaming", r#"{"name": "h3_cell_id", "type": "u64", "temporal": false}"#, "");
    let p = flexdb::provider::h3f_provider::H3fTableProvider::from_manifest(m, String::new(), local_store(&dir), prefixes())
        .await.unwrap();
    assert_dataset(Arc::new(p), "h3_cell_id", &|i| format!("{}", 900 + i)).await;
}

#[tokio::test]
async fn dgf_streaming_multi_epoch_files() {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), &|ents| vec![(
        "_dg_cell_id",
        Arc::new(UInt64Array::from(ents.iter().map(|&i| 900 + i as u64).collect::<Vec<_>>())) as ArrayRef,
    )]);
    let m = manifest("dgflex-streaming", r#"{"name": "_dg_cell_id", "type": "u64", "temporal": false}"#, "");
    let p = flexdb::provider::dgf_provider::DgfTableProvider::from_manifest(m, String::new(), local_store(&dir), prefixes())
        .await.unwrap();
    assert_dataset(Arc::new(p), "_dg_cell_id", &|i| format!("{}", 900 + i)).await;
}

#[tokio::test]
async fn gfb_streaming_multi_epoch_files() {
    let dir = tempfile::tempdir().unwrap();
    write_files(dir.path(), &|ents| {
        let f = |off: f32| -> ArrayRef { Arc::new(Float32Array::from(ents.iter().map(|&i| off + i as f32).collect::<Vec<_>>())) };
        vec![
            ("sensor_id", Arc::new(StringArray::from(ents.iter().map(|i| format!("s{i}")).collect::<Vec<_>>())) as ArrayRef),
            ("longitude", f(-80.0)),
            ("latitude", f(25.0)),
            ("altitude", f(0.0)),
        ]
    });
    let m = manifest(
        "gfb-streaming",
        r#"{"name": "sensor_id", "type": "string", "temporal": false}"#,
        r#", "geometryType": 1, "hasAltitude": true, "entityKey": {"name": "sensor_id", "type": "string"}"#,
    );
    let p = flexdb::provider::gfb_provider::GfbTableProvider::from_manifest(m, String::new(), local_store(&dir), prefixes())
        .await.unwrap();
    let p: Arc<dyn TableProvider> = Arc::new(p);
    assert_dataset(p.clone(), "sensor_id", &|i| format!("'s{i}'")).await;

    // Positions follow the entity too.
    let rows = query(p, &format!("SELECT CAST(longitude AS DOUBLE) FROM t WHERE _epoch = {} AND sensor_id = 's2'", FIRST_EPOCH + 7)).await;
    assert_eq!(rows[0].column(0).as_primitive::<arrow::datatypes::Float64Type>().value(0), -78.0);
}
