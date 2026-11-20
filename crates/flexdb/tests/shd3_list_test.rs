//! SHD3 repeated-type (list column) integration tests (flexdb side).
//!
//! SHD3 now carries repeated (list) columns alongside scalars — there is no
//! separate SHD4 format. These tests verify the flexdb read-path wiring:
//!   - `FlexStore` implements `decode_shard_v3::AsyncShardReader`.
//!   - `load_columns_selective` / `load_column_selective` decode list columns
//!     to Arrow `ListArray` and flow them back as `Arc<dyn Array>`.
//!   - Selective fetch: only requested column hashes are returned/decoded.
//!
//! Three tests are at the decoder level (encode -> local file ->
//! `load_columns_selective`). A fourth drives the full end-to-end path through
//! `MfbTableProvider` + DataFusion SQL to confirm a manifest declaring
//! `list_int64` columns surfaces an Arrow `ListArray` in query output.
//!
//! Run: cargo test --test shd3_list_test -- --nocapture

use std::sync::Arc;
use std::io::Write;

use arrow::array::{Array, Int64Array, ListArray, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema};
use arrow::record_batch::RecordBatch;

use flexdb::format::common::fnv1a_hash;
use flexdb::format::decode_shard_v3;
use flexdb::storage::FlexStore;

use flex_format::encode_shard_v3::encode_shard_v3;

const NUM_ROWS: usize = 8;

/// Build a batch with a scalar column and a `List<Int64>` column.
fn build_list_batch() -> RecordBatch {
    let modem_mac = StringArray::from(
        (0..NUM_ROWS).map(|i| format!("mac_{:02}", i)).collect::<Vec<_>>(),
    );

    // fl_reb_ids: row i gets the list [i, i+1, ... i+i] (length i) — varied lengths
    // including an empty list at row 0 to exercise offset handling.
    let fl_reb_ids: ListArray = ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..NUM_ROWS).map(|i| {
            Some((0..i).map(|j| Some((i + j) as i64)).collect::<Vec<_>>())
        }),
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("modem_mac", DataType::Utf8, false),
        Field::new("fl_reb_ids", fl_reb_ids.data_type().clone(), true),
    ]));

    RecordBatch::try_new(
        schema,
        vec![Arc::new(modem_mac), Arc::new(fl_reb_ids)],
    )
    .unwrap()
}

fn write_shard(dir: &std::path::Path, name: &str, bytes: &[u8]) -> String {
    let path = dir.join(name);
    std::fs::File::create(&path).unwrap().write_all(bytes).unwrap();
    name.to_string()
}

#[tokio::test]
async fn shd3_list_column_round_trips() {
    let tmp = tempfile::tempdir().unwrap();
    let batch = build_list_batch();

    let encoded = encode_shard_v3(&batch, 1, NUM_ROWS as u32).expect("encode_shard_v3");
    let fname = write_shard(tmp.path(), "metrics.shd3", &encoded);

    let store = FlexStore::from_uri(tmp.path().to_str().unwrap()).unwrap();

    let mac_hash = fnv1a_hash("modem_mac");
    let reb_hash = fnv1a_hash("fl_reb_ids");

    let cols = decode_shard_v3::load_columns_selective(&store, &fname, &[mac_hash, reb_hash])
        .await
        .expect("load_columns_selective (SHD3)");

    // Scalar column decoded correctly. flex-format stores Utf8 as a dictionary
    // (Enum16) on disk, so cast back to Utf8 before asserting.
    let mac = cols.get(&mac_hash).expect("modem_mac present");
    let mac = arrow::compute::cast(mac, &DataType::Utf8).expect("cast to Utf8");
    let mac = mac.as_any().downcast_ref::<StringArray>().expect("Utf8 array");
    assert_eq!(mac.len(), NUM_ROWS);
    assert_eq!(mac.value(0), "mac_00");
    assert_eq!(mac.value(NUM_ROWS - 1), format!("mac_{:02}", NUM_ROWS - 1));

    // List column decoded as a ListArray with the expected varied lengths/values.
    let reb = cols.get(&reb_hash).expect("fl_reb_ids present");
    let reb = reb.as_any().downcast_ref::<ListArray>().expect("ListArray");
    assert_eq!(reb.len(), NUM_ROWS);
    assert_eq!(reb.value_length(0), 0, "row 0 is an empty list");
    // row 3 → [3, 4, 5]
    let row3 = reb.value(3);
    let row3 = row3.as_any().downcast_ref::<Int64Array>().expect("inner Int64");
    assert_eq!(row3.values(), &[3, 4, 5]);
}

#[tokio::test]
async fn shd3_selective_fetch_returns_only_requested_columns() {
    let tmp = tempfile::tempdir().unwrap();
    let batch = build_list_batch();
    let encoded = encode_shard_v3(&batch, 1, NUM_ROWS as u32).unwrap();
    let fname = write_shard(tmp.path(), "metrics.shd3", &encoded);

    let store = FlexStore::from_uri(tmp.path().to_str().unwrap()).unwrap();

    // Request only the scalar column.
    let mac_hash = fnv1a_hash("modem_mac");
    let reb_hash = fnv1a_hash("fl_reb_ids");
    let cols = decode_shard_v3::load_columns_selective(&store, &fname, &[mac_hash])
        .await
        .unwrap();

    assert!(cols.contains_key(&mac_hash), "requested column returned");
    assert!(
        !cols.contains_key(&reb_hash),
        "unrequested list column must NOT be decoded (selective fetch)"
    );
}

#[tokio::test]
async fn shd3_scalar_only_still_decodes() {
    // Regression guard: a scalar-only SHD3 shard still decodes through the same path.
    let tmp = tempfile::tempdir().unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("modem_mac", DataType::Utf8, false),
        Field::new("count", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                (0..NUM_ROWS).map(|i| format!("mac_{:02}", i)).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                (0..NUM_ROWS).map(|i| i as i64 * 10).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();

    let encoded = encode_shard_v3(&batch, 1, NUM_ROWS as u32).unwrap();
    let fname = write_shard(tmp.path(), "metrics.shd3", &encoded);

    let store = FlexStore::from_uri(tmp.path().to_str().unwrap()).unwrap();

    let count_hash = fnv1a_hash("count");
    let cols = decode_shard_v3::load_columns_selective(&store, &fname, &[count_hash])
        .await
        .expect("load_columns_selective (SHD3 scalar)");

    let count = cols.get(&count_hash).expect("count present");
    let count = count.as_any().downcast_ref::<Int64Array>().expect("Int64 array");
    assert_eq!(count.value(2), 20);
}

/// End-to-end: streaming catalog YAML → MfbTableProvider → DataFusion SQL,
/// returning an Arrow `ListArray` for a manifest column declared as `list_int64`.
/// Exercises the full path used by `l2-srm-modem-supply-1min` in production:
/// SHD3 decoder + flex-format's manifest `list_*` → `DataType::List`
/// mapping + DataFusion's native handling of list columns in SELECT.
#[tokio::test]
async fn shd3_list_column_end_to_end_sql() {
    use std::sync::Arc;
    use flexdb::autotune::AutoTuneConfig;
    use flexdb::cache::ShardCache;

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Window starts at 1_700_000_000s — one 60s window shard.
    let win_start: u64 = 1_700_000_000;

    let batch = build_list_batch();
    let encoded = encode_shard_v3(&batch, 1, NUM_ROWS as u32).expect("encode_shard_v3");
    let shard_name = format!("test_metrics-w{}.shd3", win_start);
    std::fs::File::create(data_dir.join(&shard_name))
        .unwrap()
        .write_all(&encoded)
        .unwrap();

    // Streaming manifest — schema-only; data lives in shards discovered at query time.
    // startTimestamp pinned to win_start so epoch 0 maps to the shard we just wrote
    // (default discovery window covers a few epochs around start_timestamp).
    let manifest = serde_json::json!({
        "pipeline": "test-pipeline",
        "table": "test-metrics",
        "format": "mfb-streaming",
        "version": 2,
        "startTimestamp": win_start,
        "epochInterval": 60,
        "columns": [
            { "name": "modem_mac",  "type": "utf8",      "temporal": false },
            { "name": "fl_reb_ids", "type": "list_int64","temporal": false },
        ],
        "live": {
            "epoch_interval": 60,
            "ttl": "1h",
            "filePattern": "test_metrics-w{window_start}.shd3"
        }
    });
    std::fs::write(
        data_dir.join("test-metrics.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let catalog_yaml = format!(
        "datasets:\n  - name: test-metrics\n    format: mfb\n    path: \"{}\"\n",
        data_dir.display(),
    );
    let catalog_path = tmp.path().join("catalog.yaml");
    std::fs::write(&catalog_path, catalog_yaml).unwrap();

    let shard_cache = Arc::new(ShardCache::new(16));
    let tune = AutoTuneConfig::detect();
    let (_catalog, ctx, _config) = flexdb::build_catalog_and_session(
        catalog_path.to_str().unwrap(),
        shard_cache,
        &tune,
    )
    .await
    .expect("build_catalog_and_session");

    // Bound the scan to the one window we wrote so default discovery picks it up
    // regardless of wall-clock NOW relative to the (fixed) start_timestamp.
    let sql = format!(
        "SELECT modem_mac, fl_reb_ids FROM \"test-metrics\" \
         WHERE _epoch_start >= to_timestamp({}) \
           AND _epoch_start <  to_timestamp({})",
        win_start,
        win_start + 60,
    );
    let ctx_guard = ctx.read().await;
    let df = ctx_guard
        .sql(&sql)
        .await
        .expect("plan SELECT against test-metrics");
    let batches = df.collect().await.expect("collect");

    assert!(!batches.is_empty(), "expected at least one batch");
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, NUM_ROWS, "row count matches encoded batch");

    let reb_idx = batches[0]
        .schema()
        .index_of("fl_reb_ids")
        .expect("fl_reb_ids column in result schema");
    assert!(
        matches!(batches[0].schema().field(reb_idx).data_type(), DataType::List(_)),
        "manifest list_int64 must surface as DataType::List"
    );

    // Reassemble across batches and verify the row-3 list ([3,4,5]) from build_list_batch.
    let mut row_offset = 0usize;
    let mut row3_values: Option<Vec<i64>> = None;
    for b in &batches {
        let col = b.column(reb_idx).as_any().downcast_ref::<ListArray>().expect("ListArray");
        if row_offset <= 3 && 3 < row_offset + col.len() {
            let local = 3 - row_offset;
            let inner = col.value(local);
            let inner = inner.as_any().downcast_ref::<Int64Array>().expect("Int64 inner");
            row3_values = Some(inner.values().to_vec());
            break;
        }
        row_offset += col.len();
    }
    assert_eq!(row3_values, Some(vec![3, 4, 5]), "row 3 list contents");
}
