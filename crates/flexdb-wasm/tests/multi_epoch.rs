//! Multi-epoch streaming files (SHD4, `MULTI_E` epochs each) for every format, loaded
//! the way the browser loads them: one file per window at `firstEpoch = window ×
//! shardEpochs`. Each file has its own entities in its own order; one sample is null.
//!
//!   cargo test --target "$(rustc -vV | sed -n 's/host: //p')" --test multi_epoch

mod common;

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};

use arrow::array::{Array, AsArray, Float32Array, Float64Array, RecordBatch};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Float32Type, Float64Type, Int64Type, Schema, TimestampSecondType, UInt32Type};
use arrow::util::pretty::pretty_format_batches;
use common::fixture::{
    multi_file, multi_first_epoch, multi_key_sql, multi_manifest, multi_value, DGF_BASE, H3_BASE, MULTI_E, MULTI_ENTITIES,
    MULTI_FORMATS, MULTI_INTERVAL, MULTI_MISSING, REGIONS, START,
};
use datafusion::prelude::SessionContext;
use flex_format::shard_v4::{encode_shard_v4, CodecPolicy, EncodeOptionsV4};
use flexdb_wasm::flex_table::{ColumnSlice, Dataset, FlexTable, ShardDecoder};
use flexdb_wasm::new_session;
use flexdb_wasm::store::FlexStore;

/// Both windows of `format` loaded through the store, and the session over them.
fn load(format: &str) -> (FlexStore, SessionContext) {
    let mut store = FlexStore::default();
    let ds = store.open("t", &multi_manifest(format), &[]).unwrap();
    for w in 0..2 {
        let key = ds.write().unwrap().add_shard(&multi_file(format, w), multi_first_epoch(w), None).unwrap();
        assert_eq!(key, multi_first_epoch(w), "{format}: keyed by the window's first epoch");
        assert_eq!(ds.read().unwrap().shard_rows(key), MULTI_E as usize * MULTI_ENTITIES[w].len(), "{format} w{w}: rows");
        store.after_load("t", key);
    }
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    ctx.register_table("t", Arc::new(FlexTable::new(ds, store.clock.clone()))).unwrap();
    (store, ctx)
}

/// The format's identity column (GFB and MFB: the manifest's entity key).
fn key_column(format: &str) -> &'static str {
    match format {
        "h3f" => "h3_cell_id",
        "dgf" => "_dg_cell_id",
        _ => "tail",
    }
}

async fn run(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}")).collect().await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn u32s(b: &[RecordBatch], i: usize) -> Vec<u32> {
    b.iter().flat_map(|b| b.column(i).as_primitive::<UInt32Type>().values().to_vec()).collect()
}
fn i64s(b: &[RecordBatch], i: usize) -> Vec<i64> {
    b.iter().flat_map(|b| b.column(i).as_primitive::<Int64Type>().values().to_vec()).collect()
}

/// `value` of entity `k` at epoch `rel` (None: no row; Some(None): a null value).
async fn value_at(ctx: &SessionContext, format: &str, k: u32, rel: u32) -> Option<Option<f64>> {
    let epoch = multi_first_epoch(0) + rel as u64;
    let r = run(ctx, &format!("SELECT value FROM t WHERE {} AND _epoch = {epoch}", multi_key_sql(format, k))).await;
    let rows: usize = r.iter().map(|b| b.num_rows()).sum();
    assert!(rows <= 1, "{format}: entity {k} has {rows} rows at epoch {epoch}");
    let b = r.iter().find(|b| b.num_rows() == 1)?;
    let v = b.column(0).as_primitive::<Float64Type>();
    Some(v.is_valid(0).then(|| v.value(0)))
}

#[tokio::test]
async fn every_format_numbers_epochs_and_counts_rows() {
    let f0 = multi_first_epoch(0);
    for format in MULTI_FORMATS {
        let (_, ctx) = load(format);
        let r = run(&ctx, "SELECT _epoch, COUNT(*), COUNT(value), MIN(_epoch_start), MAX(_epoch_end) FROM t GROUP BY _epoch ORDER BY _epoch").await;
        let epochs = u32s(&r, 0);
        assert_eq!(epochs, (f0..f0 + 2 * MULTI_E as u64).map(|e| e as u32).collect::<Vec<_>>(), "{format}: _epoch");
        let (n0, n1) = (MULTI_ENTITIES[0].len() as i64, MULTI_ENTITIES[1].len() as i64);
        let counts: Vec<i64> = (0..2 * MULTI_E).map(|rel| if rel < MULTI_E { n0 } else { n1 }).collect();
        assert_eq!(i64s(&r, 1), counts, "{format}: rows per epoch (each file's own entity count)");
        let mut valid = counts.clone();
        valid[MULTI_MISSING.0 * MULTI_E as usize + MULTI_MISSING.2 as usize] -= 1;
        assert_eq!(i64s(&r, 2), valid, "{format}: the missing sample is not counted");

        let starts: Vec<i64> = r.iter().flat_map(|b| b.column(3).as_primitive::<TimestampSecondType>().values().to_vec()).collect();
        let ends: Vec<i64> = r.iter().flat_map(|b| b.column(4).as_primitive::<TimestampSecondType>().values().to_vec()).collect();
        for (rel, (&e, (&s, &end))) in epochs.iter().zip(starts.iter().zip(&ends)).enumerate() {
            assert_eq!(s as u64, e as u64 * MULTI_INTERVAL, "{format}: _epoch_start = start (0) + _epoch × interval");
            assert_eq!(s as u64, START + rel as u64 * MULTI_INTERVAL, "{format}: epoch {rel} of the run");
            assert_eq!(end - s, MULTI_INTERVAL as i64, "{format}: _epoch_end");
        }

        // A time filter prunes to the second window's epochs.
        let sql = format!("SELECT COUNT(*) FROM t WHERE _epoch_start >= to_timestamp({})", START + MULTI_E as u64 * MULTI_INTERVAL);
        let plan = pretty_format_batches(&run(&ctx, &format!("EXPLAIN {sql}")).await).unwrap().to_string();
        assert!(plan.contains(&format!("FlexScanExec: epochs={MULTI_E},")), "{format}: {plan}");
        assert_eq!(i64s(&run(&ctx, &sql).await, 0), [n1 * MULTI_E as i64], "{format}");
    }
}

#[tokio::test]
async fn every_format_joins_files_by_entity_key_not_row() {
    for format in MULTI_FORMATS {
        let (store, ctx) = load(format);
        // Each entity's value at every epoch it has a row in.
        for (w, ents) in MULTI_ENTITIES.iter().enumerate() {
            for &k in ents.iter() {
                for local in 0..MULTI_E {
                    let rel = w as u32 * MULTI_E + local;
                    let expected = ((w, k, local) != MULTI_MISSING).then(|| multi_value(k, rel));
                    assert_eq!(value_at(&ctx, format, k, rel).await, Some(expected), "{format}: entity {k}, epoch {rel}");
                }
            }
        }
        // Entities that leave have no rows in the next file; the one that joins none before.
        assert_eq!(value_at(&ctx, format, 4, MULTI_E).await, None, "{format}: entity 4 left");
        assert_eq!(value_at(&ctx, format, 2, MULTI_E + 3).await, None, "{format}: entity 2 left");
        assert_eq!(value_at(&ctx, format, 5, MULTI_E - 1).await, None, "{format}: entity 5 joins in window 1");

        // The missing sample is a row with a null value (not a dropped row).
        let (w, k, local) = MULTI_MISSING;
        let epoch = multi_first_epoch(w) + local as u64;
        let r = run(&ctx, &format!("SELECT COUNT(*), COUNT(value) FROM t WHERE {} AND _epoch = {epoch}", multi_key_sql(format, k))).await;
        assert_eq!((i64s(&r, 0), i64s(&r, 1)), (vec![1], vec![0]), "{format}: null sample");
        let r = run(&ctx, "SELECT COUNT(*) FROM t WHERE value IS NULL").await;
        assert_eq!(i64s(&r, 0), [1], "{format}: exactly one null");

        // Entity order is per file: entity 3 is row 3 of window 0's file, row 1 of window 1's.
        if format == "gfb" || format == "mfb" {
            let (a, b) = (multi_first_epoch(0), multi_first_epoch(1));
            let r = run(&ctx, &format!("SELECT _entity_id FROM t WHERE {} AND _epoch IN ({a}, {b}) ORDER BY _epoch", multi_key_sql(format, 3))).await;
            assert_eq!(u32s(&r, 0), [3, 1], "{format}: _entity_id is the row within its own file");
        } else {
            // No _entity_id: the identity column's view is each file's own order.
            let ds = store.get("t").unwrap();
            let ds = ds.read().unwrap();
            for w in 0..2 {
                let base = if format == "h3f" { H3_BASE } else { DGF_BASE };
                let expected: Vec<u64> = MULTI_ENTITIES[w].iter().map(|&k| base + k as u64).collect();
                match ds.slice(key_column(format), Some(multi_first_epoch(w) + 4), 1, 0).unwrap() {
                    ColumnSlice::U64(ids) => assert_eq!(ids, expected, "{format} w{w}: file order"),
                    _ => panic!("{format}: identity column is not u64"),
                }
            }
        }

        // No overlap: one row per (entity, epoch), every row accounted for once.
        let r = run(&ctx, &format!("SELECT COUNT(*) FROM (SELECT _epoch, {} FROM t GROUP BY 1, 2 HAVING COUNT(*) > 1)", key_column(format))).await;
        assert_eq!(i64s(&r, 0), [0], "{format}: duplicate (epoch, entity) rows");
        let total = MULTI_E as i64 * (MULTI_ENTITIES[0].len() + MULTI_ENTITIES[1].len()) as i64;
        assert_eq!(i64s(&run(&ctx, "SELECT COUNT(*) FROM t").await, 0), [total], "{format}");

        // Static columns travel with their entity, whatever its row.
        let r = run(&ctx, &format!("SELECT DISTINCT CAST(region AS VARCHAR) FROM t WHERE {}", multi_key_sql(format, 5))).await;
        assert_eq!(r.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
        assert_eq!(r.iter().find(|b| b.num_rows() > 0).unwrap().column(0).as_string::<i32>().value(0), REGIONS[5 % 3], "{format}");
    }
}

#[tokio::test]
async fn gfb_positions_follow_their_entity() {
    let (_, ctx) = load("gfb");
    // latitude = epoch of the run, longitude = −100 + entity (f64 in the file, f32 in the table).
    let r = run(&ctx, &format!("SELECT longitude, latitude FROM t WHERE tail = 'ent-1' AND _epoch = {}", multi_first_epoch(1) + 1)).await;
    let b = r.iter().find(|b| b.num_rows() > 0).unwrap();
    let (lon, lat) = (b.column(0).as_primitive::<Float32Type>().value(0), b.column(1).as_primitive::<Float32Type>().value(0));
    assert_eq!((lon, lat), (-99.0, (MULTI_E + 1) as f32));
}

#[test]
fn overlapping_windows_are_rejected() {
    for format in MULTI_FORMATS {
        let mut t = Dataset::new(&multi_manifest(format), &[]).unwrap();
        t.add_shard(&multi_file(format, 0), multi_first_epoch(0), None).unwrap();
        // A file of 6 epochs loaded 3 epochs in overlaps the resident window.
        let err = t.add_shard(&multi_file(format, 1), multi_first_epoch(0) + 3, None).unwrap_err().to_string();
        assert!(err.contains("overlap"), "{format}: {err}");
        assert_eq!(t.epoch_count(), MULTI_E as usize);
    }
}

#[tokio::test]
async fn decode_worker_path_matches_add_shard() {
    // decodeShard (any thread) + adoptShard, and a window of part of a file.
    for format in MULTI_FORMATS {
        let sql = format!("SELECT _epoch, {k}, CAST(region AS VARCHAR) AS region, value FROM t ORDER BY _epoch, {k}", k = key_column(format));
        let mut adopted = Dataset::new(&multi_manifest(format), &[]).unwrap();
        for w in 0..2 {
            let (m, bytes) = (multi_manifest(format), multi_file(format, w));
            let decoded = std::thread::spawn(move || ShardDecoder::from_manifest(&m).unwrap().decode(&bytes, None).unwrap()).join().unwrap();
            adopted.adopt_shard(multi_first_epoch(w), decoded).unwrap();
        }
        let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
        ctx.register_table("t", Arc::new(FlexTable::new(Arc::new(RwLock::new(adopted)), Default::default()))).unwrap();
        let (_, direct) = load(format);
        let a = pretty_format_batches(&run(&ctx, &sql).await).unwrap().to_string();
        assert_eq!(a, pretty_format_batches(&run(&direct, &sql).await).unwrap().to_string(), "{format}");

        // Epochs 2..5 of window 1: keyed by the first kept epoch, values unchanged.
        let mut part = Dataset::new(&multi_manifest(format), &[]).unwrap();
        let key = part.add_shard(&multi_file(format, 1), multi_first_epoch(1), Some((2, 4))).unwrap();
        assert_eq!((key, part.epoch_count()), (multi_first_epoch(1) + 2, 4), "{format}");
        let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
        ctx.register_table("t", Arc::new(FlexTable::new(Arc::new(RwLock::new(part)), Default::default()))).unwrap();
        assert_eq!(value_at(&ctx, format, 3, MULTI_E + 2).await, Some(None), "{format}: null kept in the window");
        assert_eq!(value_at(&ctx, format, 0, MULTI_E + 5).await, Some(Some(multi_value(0, MULTI_E + 5))), "{format}");
        assert_eq!(value_at(&ctx, format, 0, MULTI_E + 1).await, None, "{format}: before the window");
    }
}

#[tokio::test]
async fn float_nulls_read_as_nan_in_views() {
    // The fixture's missing sample, in every format.
    let (w, k, local) = MULTI_MISSING;
    let row = MULTI_ENTITIES[w].iter().position(|&e| e == k).unwrap();
    for format in MULTI_FORMATS {
        let (store, _) = load(format);
        let ds = store.get("t").unwrap();
        let ds = ds.read().unwrap();
        match ds.slice("value", Some(multi_first_epoch(w) + local as u64), 1, 0).unwrap() {
            ColumnSlice::F64(v) => {
                assert!(v[row].is_nan(), "{format}: {v:?}");
                assert_eq!(v.iter().filter(|x| x.is_nan()).count(), 1, "{format}");
            }
            _ => panic!("{format}: value is not f64"),
        }
    }

    // A file from an older encoder, which left 0 in float null slots: the store
    // still stores NaN there, and SQL still sees nulls (not NaN).
    let v = Float32Array::new(vec![12_345.5f32, 0.0, 3.0, 0.0].into(), Some(NullBuffer::from(vec![true, false, true, false])));
    let x = Float64Array::new(vec![23_456.5f64, 0.0, 5.0, 6.0].into(), Some(NullBuffer::from(vec![true, false, true, true])));
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Float32, true), Field::new("x", DataType::Float64, true)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(v), Arc::new(x)]).unwrap();
    let opts = EncodeOptionsV4 { codec: CodecPolicy::None, ..Default::default() };
    let mut file = encode_shard_v4(&batch, 1, 4, &opts).unwrap().to_vec();
    // Stored raw: zero the null slots after each column's first (distinctive) value.
    let mut zero = |first: &[u8], slots: &[usize], width: usize| {
        let at = file.windows(first.len()).position(|w| w == first).expect("raw values buffer");
        for s in slots {
            file[at + s * width..at + (s + 1) * width].fill(0);
        }
    };
    zero(&12_345.5f32.to_le_bytes(), &[1, 3], 4);
    zero(&23_456.5f64.to_le_bytes(), &[1], 8);
    let raw = flex_format::shard::read_flex_base(&file, None).unwrap();
    assert_eq!(raw.arrays["v"].as_primitive::<Float32Type>().values()[1], 0.0, "the file holds 0 in its null slots");

    let manifest = r#"{ "format": "mfb-streaming", "live": { "epochInterval": 10 }, "columns": [
        { "name": "v", "type": "float32", "temporal": true }, { "name": "x", "type": "float64", "temporal": true } ] }"#;
    let mut store = FlexStore::default();
    let ds = store.open("t", manifest, &[]).unwrap();
    ds.write().unwrap().add_shard(&file, 7, None).unwrap();
    {
        let ds = ds.read().unwrap();
        match (ds.slice("v", Some(7), 1, 0).unwrap(), ds.slice("x", Some(7), 1, 0).unwrap()) {
            (ColumnSlice::F32(v), ColumnSlice::F64(x)) => {
                assert_eq!(v.iter().map(|f| f.is_nan()).collect::<Vec<_>>(), [false, true, false, true]);
                assert_eq!((v[0], v[2]), (12_345.5, 3.0));
                assert_eq!(x.iter().map(|f| f.is_nan()).collect::<Vec<_>>(), [false, true, false, false]);
            }
            _ => panic!("v/x are not f32/f64"),
        }
    }
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    ctx.register_table("t", Arc::new(FlexTable::new(ds, store.clock.clone()))).unwrap();
    let r = run(&ctx, "SELECT COUNT(*) - COUNT(v), SUM(CASE WHEN x IS NULL THEN 1 ELSE 0 END), SUM(CASE WHEN isnan(v) THEN 1 ELSE 0 END), CAST(SUM(v) AS BIGINT) FROM t").await;
    assert_eq!((0..4).map(|i| i64s(&r, i)[0]).collect::<Vec<_>>(), [2, 1, 0, 12_348], "IS NULL unchanged; NaN never reaches SQL");
}

/// DGF shards encoded the way FlexStream writes them (`output.format: dgf`, several
/// epochs per file): per-epoch batches in arrival order, a silent cell as an absent row,
/// assembled by flex-format's transposer, with FlexStream's `dgf-streaming` manifest
/// (`_dg_cell_id` listed as a uint64 static column, `entityKey`, `grid`).
#[tokio::test]
async fn flexstream_dgf_shards_load_into_the_store() {
    use flex_format::encode::{ColumnTypeSpec, ShardVersion};
    use flex_format::encode_transposer::{encode_multi_epoch_shard_as, TransposerCache};
    use flex_format::schema::FlexSchema;

    let spec = |n: &str, t: &str| ColumnTypeSpec { name: n.into(), col_type: t.into(), source: None };
    let schema = FlexSchema::from_output_config(
        "dgf", &[spec("_dg_cell_id", "uint64"), spec("region", "string")], &[spec("value", "float64")], Some("_dg_cell_id"), None,
    );
    let mut columns = schema.manifest_columns();
    assert_eq!(columns[0].name, "_dg_cell_id");
    columns.iter_mut().for_each(|c| c.fields = None);
    let manifest = serde_json::json!({
        "format": "dgf-streaming", "version": 2, "pipeline": "wx", "table": "wx",
        "live": { "epochInterval": MULTI_INTERVAL, "ttl": "1h", "filePattern": "wx-w{window_start}.shd4",
                  "shardEpochs": MULTI_E, "shardInterval": MULTI_INTERVAL * MULTI_E as u64 },
        "columns": columns,
        "entityKey": { "name": "_dg_cell_id", "type": "uint64" },
        "grid": "/data/grid/pressure_grid.manifest.json",
    })
    .to_string();

    let batch_schema = Arc::new(Schema::new(vec![
        Field::new("_dg_cell_id", DataType::UInt64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("value", DataType::Float64, true),
    ]));
    let mut cache = TransposerCache::default();
    let mut store = FlexStore::default();
    let ds = store.open("t", &manifest, &[]).unwrap();
    for (w, ents) in MULTI_ENTITIES.iter().enumerate() {
        let epochs: Vec<RecordBatch> = (0..MULTI_E)
            .map(|local| {
                let rel = w as u32 * MULTI_E + local;
                let ks: Vec<u32> = ents.iter().copied().filter(|&k| (w, k, local) != MULTI_MISSING).collect();
                RecordBatch::try_new(batch_schema.clone(), vec![
                    Arc::new(arrow::array::UInt64Array::from_iter_values(ks.iter().map(|&k| DGF_BASE + k as u64))),
                    Arc::new(arrow::array::StringArray::from_iter_values(ks.iter().map(|&k| REGIONS[k as usize % 3]))),
                    Arc::new(Float64Array::from_iter_values(ks.iter().map(|&k| multi_value(k, rel)))),
                ])
                .unwrap()
            })
            .collect();
        let file = encode_multi_epoch_shard_as(&epochs, &schema, &mut cache, ShardVersion::Shd4).unwrap();
        let key = ds.write().unwrap().add_shard(&file, multi_first_epoch(w), None).unwrap();
        assert_eq!(ds.read().unwrap().shard_rows(key), MULTI_E as usize * ents.len(), "w{w}: rows");
        store.after_load("t", key);
    }
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    ctx.register_table("t", Arc::new(FlexTable::new(ds.clone(), store.clock.clone()))).unwrap();

    for (w, ents) in MULTI_ENTITIES.iter().enumerate() {
        for &k in ents.iter() {
            for local in 0..MULTI_E {
                let rel = w as u32 * MULTI_E + local;
                let expected = ((w, k, local) != MULTI_MISSING).then(|| multi_value(k, rel));
                assert_eq!(value_at(&ctx, "dgf", k, rel).await, Some(expected), "entity {k}, epoch {rel}");
            }
        }
        // `_dg_cell_id` is u64, in the file's own (first-seen) order.
        let expected: Vec<u64> = ents.iter().map(|&k| DGF_BASE + k as u64).collect();
        match ds.read().unwrap().slice("_dg_cell_id", Some(multi_first_epoch(w) + 4), 1, 0).unwrap() {
            ColumnSlice::U64(ids) => assert_eq!(ids, expected, "w{w}: file order"),
            _ => panic!("_dg_cell_id is not u64"),
        }
    }
    let r = run(&ctx, "SELECT COUNT(*) FROM t WHERE value IS NULL").await;
    assert_eq!(i64s(&r, 0), [1], "the silent cell is one null sample");
    let r = run(&ctx, &format!("SELECT DISTINCT CAST(region AS VARCHAR) FROM t WHERE {}", multi_key_sql("dgf", 5))).await;
    assert_eq!(r.iter().find(|b| b.num_rows() > 0).unwrap().column(0).as_string::<i32>().value(0), REGIONS[5 % 3]);
}
