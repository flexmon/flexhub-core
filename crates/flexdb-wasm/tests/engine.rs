//! Native tests for the browser engine's table provider and planner rule.
//!
//!   cargo test --target "$(rustc -vV | sed -n 's/host: //p')"
//!
//! Data is synthetic (tests/common/fixture.rs), encoded with flex-format's own
//! SHD3 encoder.

mod common;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::collections::HashSet;
use std::sync::{Arc, RwLock};

use arrow::array::{Array, AsArray, Float32Array, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::DataType;
use arrow::util::pretty::pretty_format_batches;
use common::fixture::{
    base_file, base_file_v4, manifest, shard_file, shard_file_v4, stream_file, stream_manifest, AIRLINES, E, INTERVAL, N, START,
};
use datafusion::prelude::SessionContext;
use flexdb_wasm::flex_table::{ColumnSlice, Dataset, FlexTable, ShardDecoder};
use flexdb_wasm::new_session;
use flexdb_wasm::store::FlexStore;

fn table(window: Option<(usize, usize)>) -> Dataset {
    let mut t = Dataset::new(&manifest(), &base_file()).unwrap();
    t.add_shard(&shard_file(), 0, window).unwrap();
    t
}

fn session(dataset: Dataset, run_aggregation: bool) -> (SessionContext, Arc<AtomicBool>) {
    let flag = Arc::new(AtomicBool::new(run_aggregation));
    let ctx = new_session(1, flag.clone(), None);
    let table = FlexTable::new(Arc::new(RwLock::new(dataset)), Arc::new(AtomicU64::new(0)));
    ctx.register_table("revenue", Arc::new(table)).unwrap();
    (ctx, flag)
}

/// The shard's revenue column as raw little-endian bytes, as JS would hand it over
/// after fetching and decompressing it.
fn revenue_bytes(first_epoch: u32, epochs: u32) -> Vec<u8> {
    (first_epoch..first_epoch + epochs).flat_map(|e| (0..N).map(move |i| (i + 1000 * e) as f32)).flat_map(f32::to_le_bytes).collect()
}

async fn run(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

async fn plan(ctx: &SessionContext, sql: &str) -> String {
    pretty_format_batches(&run(ctx, &format!("EXPLAIN {sql}")).await).unwrap().to_string()
}

fn col<'a, T: 'static>(batches: &'a [RecordBatch], i: usize) -> Vec<&'a T> {
    batches.iter().map(|b| b.column(i).as_any().downcast_ref::<T>().unwrap()).collect()
}

#[tokio::test]
async fn table_has_flexdb_shape() {
    let (ctx, _) = session(table(None), true);
    let schema = ctx.table("revenue").await.unwrap().schema().clone();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["_entity_id", "tail_id", "airline", "revenue_usd", "_epoch", "_epoch_start", "_epoch_end"]);

    let n = run(&ctx, "SELECT COUNT(*) FROM revenue").await;
    assert_eq!(col::<Int64Array>(&n, 0)[0].value(0), (N * E) as i64);
}

#[tokio::test]
async fn values_round_trip() {
    let (ctx, _) = session(table(None), true);
    let r = run(
        &ctx,
        "SELECT _entity_id, tail_id, airline, revenue_usd, CAST(_epoch_start AS BIGINT) \
         FROM revenue WHERE _epoch = 3 ORDER BY _entity_id LIMIT 2",
    )
    .await;
    let b = &r[0];
    let rev = b.column(3).as_any().downcast_ref::<Float32Array>().unwrap();
    assert_eq!((rev.value(0), rev.value(1)), (3000.0, 3001.0));
    let tail = b.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(tail.value(1), 10_001);
    let start = b.column(4).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(start.value(0), (START + 3 * INTERVAL) as i64);
    let airline = arrow::compute::cast(b.column(2), &DataType::Utf8).unwrap();
    assert_eq!(airline.as_any().downcast_ref::<StringArray>().unwrap().value(1), "United");
}

#[tokio::test]
async fn epoch_window_keeps_only_requested_epochs() {
    let (ctx, _) = session(table(Some((2, 3))), true);
    let r = run(&ctx, "SELECT COUNT(*), MIN(_epoch), MAX(_epoch), MIN(revenue_usd) FROM revenue").await;
    let b = &r[0];
    assert_eq!(b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), (3 * N) as i64);
    assert_eq!(b.column(1).as_any().downcast_ref::<UInt32Array>().unwrap().value(0), 2);
    assert_eq!(b.column(2).as_any().downcast_ref::<UInt32Array>().unwrap().value(0), 4);
    assert_eq!(b.column(3).as_any().downcast_ref::<Float32Array>().unwrap().value(0), 2000.0);
}

#[tokio::test]
async fn time_filter_prunes_epochs() {
    let (ctx, _) = session(table(None), true);
    let sql = "SELECT SUM(revenue_usd) FROM revenue WHERE _epoch_start >= TIMESTAMP '2026-10-09T00:04:00Z'";
    assert!(plan(&ctx, sql).await.contains("FlexScanExec: epochs=2,"), "only epochs 4 and 5 should be scanned");

    let r = run(&ctx, sql).await;
    let expected: f64 = (4..E).flat_map(|e| (0..N).map(move |i| (i + 1000 * e) as f64)).sum();
    assert_eq!(col::<Float64Array>(&r, 0)[0].value(0), expected);
}

/// Rule on and off must agree; eligible queries must actually use RunAggregateExec.
#[tokio::test]
async fn run_aggregation_matches_hash_aggregation() {
    let cases = [
        ("SELECT _epoch_start, SUM(revenue_usd) s FROM revenue GROUP BY _epoch_start ORDER BY _epoch_start", true),
        ("SELECT _epoch, COUNT(*) n, AVG(revenue_usd) a, MIN(revenue_usd) lo, MAX(revenue_usd) hi FROM revenue GROUP BY _epoch ORDER BY _epoch", true),
        ("SELECT date_bin(INTERVAL '2 minutes', _epoch_start) b, SUM(revenue_usd) s FROM revenue GROUP BY b ORDER BY b", true),
        ("SELECT date_trunc('hour', _epoch_start) h, SUM(revenue_usd) s FROM revenue GROUP BY h ORDER BY h", true),
        // Filter shrinks batches and CoalesceBatches merges epochs: multi-run path.
        ("SELECT _epoch, SUM(revenue_usd) s, COUNT(*) n FROM revenue WHERE revenue_usd % 7 = 0 GROUP BY _epoch ORDER BY _epoch", true),
        // Not fully sorted on the keys: must fall back to hash aggregation.
        ("SELECT _epoch, airline, SUM(revenue_usd) s FROM revenue GROUP BY _epoch, airline ORDER BY _epoch, airline", false),
    ];
    let (ctx, flag) = session(table(None), true);
    for (sql, eligible) in cases {
        flag.store(false, Ordering::Relaxed);
        let hash = pretty_format_batches(&run(&ctx, sql).await).unwrap().to_string();
        flag.store(true, Ordering::Relaxed);
        let runs = pretty_format_batches(&run(&ctx, sql).await).unwrap().to_string();
        assert_eq!(hash, runs, "results differ for: {sql}");
        assert_eq!(plan(&ctx, sql).await.contains("RunAggregateExec"), eligible, "plan choice for: {sql}");
    }
}

#[tokio::test]
async fn flexdb_udfs_are_registered() {
    let (ctx, _) = session(table(None), true);
    let r = run(&ctx, "SELECT st_point_in_bbox(40.0, -74.0, 24, -125, 50, -66) AS inside, h3_resolution(CAST(599686042433355775 AS BIGINT UNSIGNED)) AS res").await;
    let b = &r[0];
    assert!(b.column(0).as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap().value(0));
    assert!(!b.column(1).is_null(0));
}

// ── Store ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn add_column_matches_whole_shard_decode() {
    let mut ds = Dataset::new(&manifest(), &base_file()).unwrap();
    ds.add_column(0, E as usize, "revenue_usd", revenue_bytes(0, E)).unwrap();
    let sql = "SELECT _epoch, airline, SUM(revenue_usd) s FROM revenue GROUP BY _epoch, airline ORDER BY _epoch, airline";
    let (by_column, _) = session(ds, true);
    let (by_shard, _) = session(table(None), true);
    assert_eq!(
        pretty_format_batches(&run(&by_column, sql).await).unwrap().to_string(),
        pretty_format_batches(&run(&by_shard, sql).await).unwrap().to_string()
    );
}

#[tokio::test]
async fn missing_column_is_an_error_not_nulls() {
    // A resident shard whose file has no revenue_usd column (only an unrelated one).
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new("other", DataType::Float32, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Float32Array::from(vec![0.0f32; 2 * N as usize]))]).unwrap();
    let shard = flex_format::encode_shard_v3::encode_shard_v3(&batch, 2, N).unwrap();
    let mut ds = Dataset::new(&manifest(), &base_file()).unwrap();
    ds.add_shard(&shard, 0, None).unwrap();
    let (ctx, _) = session(ds, true);

    assert!(ctx.sql("SELECT COUNT(*) FROM revenue").await.unwrap().collect().await.is_ok(), "other columns still answer");
    let err = ctx.sql("SELECT SUM(revenue_usd) FROM revenue").await.unwrap().collect().await.unwrap_err();
    assert!(err.to_string().contains("revenue_usd is not loaded"), "{err}");
}

#[test]
fn overlapping_shards_are_rejected() {
    let mut ds = Dataset::new(&manifest(), &base_file()).unwrap();
    ds.add_column(0, 6, "revenue_usd", revenue_bytes(0, 6)).unwrap();
    assert!(ds.add_column(3, 6, "revenue_usd", revenue_bytes(3, 6)).is_err());
    assert!(ds.add_column(6, 2, "revenue_usd", revenue_bytes(6, 2)).is_ok());
    assert!(ds.add_column(0, 2, "revenue_usd", revenue_bytes(0, 2)).is_err(), "same key, different length");
}

#[test]
fn views_slice_the_stored_columns() {
    let mut ds = Dataset::new(&manifest(), &base_file()).unwrap();
    ds.add_column(0, E as usize, "revenue_usd", revenue_bytes(0, E)).unwrap();
    match ds.slice("revenue_usd", Some(3), 1, 0).unwrap() {
        ColumnSlice::F32(v) => assert_eq!((v.len(), v[0], v[999]), (N as usize, 3000.0, 3999.0)),
        _ => panic!("revenue_usd should be f32"),
    }
    match ds.slice("revenue_usd", Some(2), 3, 0).unwrap() {
        ColumnSlice::F32(v) => assert_eq!((v.len(), v[N as usize]), (3 * N as usize, 3000.0)),
        _ => panic!(),
    }
    match ds.slice("tail_id", None, 1, 0).unwrap() {
        ColumnSlice::U32(v) => assert_eq!(v[5], 10_005),
        _ => panic!(),
    }
    match ds.slice("airline", None, 1, 0).unwrap() {
        ColumnSlice::U32(codes) => assert_eq!(ds.dictionary("airline", None).unwrap()[codes[1] as usize], "United"),
        _ => panic!(),
    }
    assert!(ds.slice("revenue_usd", Some(5), 2, 0).is_err(), "range runs past the shard");
}

/// Store with three 2-epoch shards of revenue (8 KB each) and room for two.
fn store_with_budget(budget: usize) -> FlexStore {
    let mut store = FlexStore::new(budget);
    store.open("revenue", &manifest(), &base_file()).unwrap();
    store
}

fn load(store: &mut FlexStore, first: u32) -> Vec<u64> {
    store.get("revenue").unwrap().write().unwrap().add_column(first as u64, 2, "revenue_usd", revenue_bytes(first, 2)).unwrap();
    store.after_load("revenue", first as u64).into_iter().filter_map(|e| e.first_epoch).collect()
}

fn resident(store: &FlexStore) -> Vec<u64> {
    store.get("revenue").unwrap().read().unwrap().shards.keys().copied().collect()
}

#[test]
fn eviction_is_lru_and_respects_retains() {
    let base = store_with_budget(usize::MAX).total_bytes();
    let shard = 2 * N as usize * 4;
    let mut store = store_with_budget(base + 2 * shard + 1024);

    assert!(load(&mut store, 0).is_empty());
    assert!(load(&mut store, 2).is_empty());
    store.retain("revenue", 0).unwrap();
    // Third shard exceeds the budget: 0 is retained, so 2 (the LRU unretained) goes.
    assert_eq!(load(&mut store, 4), [2]);
    assert_eq!(resident(&store), [0, 4]);

    // Releasing 0 makes it evictable; touching 4 makes 0 the least recently used.
    store.release("revenue", 0).unwrap();
    store.touch("revenue", 4);
    assert_eq!(load(&mut store, 6), [0]);
    assert_eq!(resident(&store), [4, 6]);
}

#[test]
fn memory_is_flat_across_load_evict_cycles() {
    let base = store_with_budget(usize::MAX).total_bytes();
    let shard = 2 * N as usize * 4;
    let mut store = store_with_budget(base + 2 * shard + 1024);
    for cycle in 0..100u32 {
        load(&mut store, cycle * 2);
        assert!(store.total_bytes() <= store.budget(), "cycle {cycle}: {} > budget", store.total_bytes());
    }
    let stats = store.stats();
    assert_eq!(stats["evictions"], 98);
    assert!(stats["highWater"].as_u64().unwrap() as usize <= base + 3 * shard, "high-water grew with cycles");
}

#[test]
fn make_room_evicts_unretained_or_refuses() {
    let base = store_with_budget(usize::MAX).total_bytes();
    let shard = 2 * N as usize * 4;
    let mut store = store_with_budget(base + 2 * shard + 1024);
    load(&mut store, 0);
    load(&mut store, 2);
    store.retain("revenue", 0).unwrap();
    assert!(!store.fits(shard), "fits() never evicts");
    assert_eq!(resident(&store), [0, 2]);
    assert!(store.make_room(shard), "evicting unretained shard 2 makes room");
    assert_eq!(resident(&store), [0]);
    store.retain("revenue", 0).unwrap();
    assert!(!store.make_room(3 * shard), "retained data cannot be evicted: refuse");
    assert_eq!(resident(&store), [0]);
}

#[tokio::test]
async fn query_over_memory_cap_errors_instead_of_aborting() {
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), Some(16 << 10));
    let table = FlexTable::new(Arc::new(RwLock::new(table(None))), Arc::new(AtomicU64::new(0)));
    ctx.register_table("revenue", Arc::new(table)).unwrap();
    // A full sort must buffer every row: far over a 16 KiB cap, with no disk to spill to.
    let err = ctx.sql("SELECT * FROM revenue ORDER BY revenue_usd DESC").await.unwrap().collect().await.unwrap_err();
    assert!(err.to_string().contains("Resources exhausted"), "{err}");
    // The session still works afterwards.
    assert_eq!(col::<Int64Array>(&run(&ctx, "SELECT COUNT(*) FROM revenue").await, 0)[0].value(0), (E * N) as i64);
}

#[tokio::test]
async fn shard_decoded_on_another_thread_adopts_identically() {
    // A decode worker: only the manifest and the shard bytes cross over; the decoded
    // arrays come back (they must be Send) and are adopted without re-decoding.
    let bytes = shard_file();
    let decoded = std::thread::spawn(move || ShardDecoder::from_manifest(&manifest()).unwrap().decode(&bytes, Some((1, 3))).unwrap())
        .join()
        .unwrap();
    let mut adopted = Dataset::new(&manifest(), &base_file()).unwrap();
    assert_eq!(adopted.adopt_shard(0, decoded).unwrap(), 1, "keyed by the window's first epoch");

    let sql = "SELECT _epoch, COUNT(*) AS n, SUM(revenue_usd) AS s FROM revenue GROUP BY _epoch ORDER BY _epoch";
    let (a, _) = session(adopted, true);
    let (b, _) = session(table(Some((1, 3))), true);
    let (a, b) = (run(&a, sql).await, run(&b, sql).await);
    assert_eq!(pretty_format_batches(&a).unwrap().to_string(), pretty_format_batches(&b).unwrap().to_string());

    let other = Dataset::new(&manifest(), &base_file()).unwrap();
    assert_eq!(other.estimate_shard_bytes(E as usize), (E * N * 4) as usize, "one f32 temporal column");
}

#[test]
fn ingest_reservations_count_against_the_budget() {
    let base = store_with_budget(usize::MAX).total_bytes();
    let shard = 2 * N as usize * 4;
    let mut store = store_with_budget(base + 2 * shard + 1024);
    load(&mut store, 0);
    assert!(store.begin_ingest(shard), "room for one more");
    assert!(!store.fits(shard), "the reservation is counted");
    assert!(store.begin_ingest(shard), "evicts the unretained shard for a second decode");
    assert!(resident(&store).is_empty());
    assert!(!store.begin_ingest(shard), "two decodes in flight fill the budget");
    store.end_ingest(shard);
    assert!(store.fits(shard));
}

#[tokio::test]
async fn shd4_files_load_like_shd3() {
    let sql = "SELECT _epoch, airline, COUNT(*) AS n, SUM(revenue_usd) AS s, MIN(tail_id) AS t FROM revenue GROUP BY _epoch, airline ORDER BY _epoch, airline";
    let expected = pretty_format_batches(&run(&session(table(None), true).0, sql).await).unwrap().to_string();
    for (base, shard, window) in [
        (base_file_v4(), shard_file_v4(), None),
        (base_file(), shard_file_v4(), None),
        (base_file_v4(), shard_file(), None),
        (base_file_v4(), shard_file_v4(), Some((2, 3))),
    ] {
        let mut t = Dataset::new(&manifest(), &base).unwrap();
        t.add_shard(&shard, 0, window).unwrap();
        let got = pretty_format_batches(&run(&session(t, true).0, sql).await).unwrap().to_string();
        if window.is_none() {
            assert_eq!(got, expected);
        } else {
            let mut w = Dataset::new(&manifest(), &base_file()).unwrap();
            w.add_shard(&shard_file(), 0, window).unwrap();
            assert_eq!(got, pretty_format_batches(&run(&session(w, true).0, sql).await).unwrap().to_string(), "window");
        }
    }
}

#[tokio::test]
async fn epoch_numbering_matches_flexdb_for_streaming_manifests() {
    // A streaming manifest has no startTimestamp and keeps the interval in `live`:
    // FlexDB then numbers epochs absolutely (unix seconds / interval). The store must
    // agree, given shards keyed by the same epoch numbers.
    let first = START / INTERVAL; // absolute epoch of the first window
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    for w in 0..6 {
        t.add_shard(&stream_file(first + w, 50, 1, &AIRLINES), first + w, None).unwrap();
    }
    let (ctx, _) = session(t, true);

    let r = run(&ctx, "SELECT MIN(_epoch) AS e0, MAX(_epoch) AS e1, MIN(_epoch_start) AS t0 FROM revenue").await;
    assert_eq!(col::<UInt32Array>(&r, 0)[0].value(0) as u64, first);
    assert_eq!(col::<UInt32Array>(&r, 1)[0].value(0) as u64, first + 5);
    let t0 = r[0].column(2).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap().value(0);
    assert_eq!(t0 as u64, first * INTERVAL, "_epoch_start = start (0) + _epoch × live interval");

    // Time filters prune by the same arithmetic: the last two windows only.
    let sql = format!("SELECT COUNT(*) FROM revenue WHERE _epoch_start >= to_timestamp({})", (first + 4) * INTERVAL);
    assert!(plan(&ctx, &sql).await.contains("FlexScanExec: epochs=2,"));
    assert_eq!(col::<Int64Array>(&run(&ctx, &sql).await, 0)[0].value(0), 2 * 50);
}

#[test]
fn streaming_datasets_take_no_base_file() {
    assert!(Dataset::new(&stream_manifest(), &[]).is_ok());
    let err = Dataset::new(&stream_manifest(), &base_file()).err().unwrap().to_string();
    assert!(err.contains("no base file"), "{err}");
}

/// Three windows with different entity counts and different airline dictionaries.
fn stream_table() -> Dataset {
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    t.add_shard(&stream_file(100, 40, 1, &["Delta", "United"]), 100, None).unwrap();
    t.add_shard(&stream_file(101, 25, 1, &["Alaska", "Delta", "JetBlue"]), 101, None).unwrap();
    t.add_shard(&stream_file(102, 60, 1, &["United"]), 102, None).unwrap();
    t
}

#[tokio::test]
async fn streaming_shards_keep_their_own_entities_and_dictionaries() {
    let (ctx, _) = session(stream_table(), true);
    let schema = ctx.table("revenue").await.unwrap().schema().clone();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        ["_entity_id", "modem_mac", "longitude", "latitude", "altitude", "airline", "speed_mbps", "_epoch", "_epoch_start", "_epoch_end"]
    );

    // Rows per window are each file's own entity count; _entity_id numbers them 0..n.
    let r = run(&ctx, "SELECT _epoch, COUNT(*), MAX(_entity_id), MIN(modem_mac), MAX(modem_mac) FROM revenue GROUP BY _epoch ORDER BY _epoch").await;
    let b = &r[0];
    let counts = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(counts.values(), &[40, 25, 60]);
    let max_id = b.column(2).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(max_id.values(), &[39, 24, 59]);
    let last_mac = arrow::compute::cast(b.column(4), &DataType::Utf8).unwrap();
    assert_eq!(last_mac.as_any().downcast_ref::<StringArray>().unwrap().value(1), "mac-0024");

    // Airlines resolve through each shard's own dictionary.
    let r = run(&ctx, "SELECT airline, COUNT(*) AS n FROM revenue WHERE airline IS NOT NULL GROUP BY airline ORDER BY airline").await;
    let pretty = pretty_format_batches(&r).unwrap().to_string();
    // w100: 40 entities, 32 non-null, Delta/United alternate → 16/16.
    // w101: 25 entities, 20 non-null over Alaska/Delta/JetBlue.
    // w102: 60 entities, 48 non-null, all United.
    let expect = |name: &str, n: i64| assert!(pretty.contains(&format!("| {name:<7} | {n:<2} |")), "{name}={n}\n{pretty}");
    let w101 = |a: u32| (0..25u32).filter(|i| i % 5 != 4 && i % 3 == a).count() as i64;
    expect("Alaska", w101(0));
    expect("Delta", 16 + w101(1));
    expect("JetBlue", w101(2));
    expect("United", 16 + 48);

    // Values identify their rows; positions are read as f32; dictionary nulls survive.
    let r = run(&ctx, "SELECT speed_mbps, longitude FROM revenue WHERE _epoch = 101 AND _entity_id = 10").await;
    assert_eq!(col::<Float64Array>(&r, 0)[0].value(0), 101_010.0);
    assert_eq!(col::<Float32Array>(&r, 1)[0].value(0), -115.0);
    let r = run(&ctx, "SELECT COUNT(*) FROM revenue WHERE airline IS NULL").await;
    assert_eq!(col::<Int64Array>(&r, 0)[0].value(0), 8 + 5 + 12);
}

#[test]
fn streaming_views_and_dictionaries() {
    let t = stream_table();
    match t.slice("speed_mbps", Some(102), 1, 1).unwrap() {
        ColumnSlice::F64(v) => assert_eq!((v.len(), v[5]), (60, 102_005.0)),
        _ => panic!("speed_mbps should view as f64"),
    }
    match t.slice("latitude", Some(100), 1, 1).unwrap() {
        ColumnSlice::F32(v) => assert_eq!(v.len(), 40),
        _ => panic!("latitude should view as f32"),
    }
    // u16 dictionary codes view directly. Shards' dictionaries are merged at ingest:
    // a shard's dictionary is the shared one as of its arrival.
    match t.slice("airline", Some(101), 1, 1).unwrap() {
        ColumnSlice::U16(codes) => assert_eq!(codes.len(), 25),
        _ => panic!("airline should view as u16 codes"),
    }
    assert_eq!(t.dictionary("airline", Some(102)).unwrap(), ["Delta", "United", "Alaska", "JetBlue"]);
    let d101 = t.dictionary("airline", Some(101)).unwrap();
    let (codes, values) = t.dictionary_codes("airline", Some(101), 1, 1).unwrap();
    assert_eq!(values, d101);
    assert_eq!(values[codes[0] as usize], "Alaska");
    assert_eq!(values[codes[2] as usize], "JetBlue");
    assert_eq!(codes[4], u32::MAX, "nulls are marked");
    let (macs, dict) = t.dictionary_codes("modem_mac", Some(100), 1, 1).unwrap();
    assert_eq!(dict[macs[39] as usize], "mac-0039");
    assert!(t.dictionary("airline", None).is_err(), "per-shard columns need an epoch");

    assert_eq!((t.shard_rows(100), t.shard_rows(101), t.rows()), (40, 25, 125));
}

#[tokio::test]
async fn streaming_shards_decoded_on_another_thread_adopt_identically() {
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    for (w, n, a) in [(100, 40, vec!["Delta", "United"]), (101, 25, vec!["Alaska", "Delta", "JetBlue"]), (102, 60, vec!["United"])] {
        let bytes = stream_file(w, n, 1, &a);
        let decoded = std::thread::spawn(move || ShardDecoder::from_manifest(&stream_manifest()).unwrap().decode(&bytes, None).unwrap())
            .join()
            .unwrap();
        t.adopt_shard(w, decoded).unwrap();
    }
    let sql = "SELECT _epoch, airline, COUNT(*), SUM(speed_mbps) FROM revenue GROUP BY 1, 2 ORDER BY 1, 2";
    let a = pretty_format_batches(&run(&session(t, true).0, sql).await).unwrap().to_string();
    let b = pretty_format_batches(&run(&session(stream_table(), true).0, sql).await).unwrap().to_string();
    assert_eq!(a, b);
}

#[test]
fn streaming_estimates_follow_resident_shards() {
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    assert!(t.estimate_shard_bytes(1) > 0, "a guess before any shard is resident");
    t.add_shard(&stream_file(100, 40, 1, &["Delta"]), 100, None).unwrap();
    t.add_shard(&stream_file(101, 60, 1, &["Delta"]), 101, None).unwrap();
    let per_epoch = t.shards.values().map(|s| s.bytes()).sum::<usize>() / 2;
    assert_eq!(t.estimate_shard_bytes(1), per_epoch);
    assert_eq!(t.estimate_shard_bytes(3), per_epoch * 3);
}

#[tokio::test]
async fn multi_epoch_streaming_shards_number_each_epoch() {
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    t.add_shard(&stream_file(10, 30, 3, &["Delta", "United"]), 600, None).unwrap();
    t.add_shard(&stream_file(11, 20, 3, &["Alaska"]), 603, None).unwrap();
    let (ctx, _) = session(t, true);
    let r = run(&ctx, "SELECT _epoch, COUNT(*), MIN(speed_mbps) FROM revenue GROUP BY 1 ORDER BY 1").await;
    let b = &r[0];
    assert_eq!(b.column(0).as_any().downcast_ref::<UInt32Array>().unwrap().values(), &[600, 601, 602, 603, 604, 605]);
    assert_eq!(b.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[30, 30, 30, 20, 20, 20]);
    assert_eq!(b.column(2).as_any().downcast_ref::<Float64Array>().unwrap().value(4), 11_100.0);
}

#[test]
fn loading_a_resident_shard_again_keeps_the_arrays_views_point_at() {
    // Two consumers (a globe layer, dashboard panels) racing on one window both load
    // it: the second must not free the arrays the first one's views read.
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    t.add_shard(&stream_file(100, 40, 1, &["Delta"]), 100, None).unwrap();
    let before = match t.slice("speed_mbps", Some(100), 1, 1).unwrap() {
        ColumnSlice::F64(v) => v.as_ptr(),
        _ => unreachable!(),
    };
    t.add_shard(&stream_file(100, 40, 1, &["Delta"]), 100, None).unwrap();
    let decoded = ShardDecoder::from_manifest(&stream_manifest()).unwrap().decode(&stream_file(100, 40, 1, &["Delta"]), None).unwrap();
    t.adopt_shard(100, decoded).unwrap();
    let after = match t.slice("speed_mbps", Some(100), 1, 1).unwrap() {
        ColumnSlice::F64(v) => v.as_ptr(),
        _ => unreachable!(),
    };
    assert_eq!(before, after);
    assert_eq!(t.add_column(100, 1, "speed_mbps", vec![0; 40 * 8]).unwrap(), 0, "add_column keeps it too");
}

#[tokio::test]
async fn all_null_dictionary_columns_read_as_nulls() {
    // A window where every airline is null: its dictionary is empty.
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    t.add_shard(&stream_file(100, 10, 1, &[]), 100, None).unwrap();
    let (codes, values) = t.dictionary_codes("airline", Some(100), 1, 1).unwrap();
    assert!(values.is_empty());
    assert!(codes.iter().all(|&c| c == u32::MAX));
    let (ctx, _) = session(t, true);
    let r = run(&ctx, "SELECT COUNT(*) AS n, COUNT(airline) AS a FROM revenue").await;
    assert_eq!((col::<Int64Array>(&r, 0)[0].value(0), col::<Int64Array>(&r, 1)[0].value(0)), (10, 0));
}

// ── GROUP BY on dictionary codes (dict_group) and merged streaming dictionaries ──

fn session_with(grouping: bool) -> SessionContext {
    flexdb_wasm::new_session_with(
        1,
        flexdb_wasm::SessionOptions { dictionary_grouping: Arc::new(AtomicBool::new(grouping)), ..Default::default() },
    )
}

async fn both_ways(register: impl Fn(&SessionContext), sql: &str) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
    let (off, on) = (session_with(false), session_with(true));
    register(&off);
    register(&on);
    (run(&off, sql).await, run(&on, sql).await)
}

fn stream_dataset(merge: bool) -> Dataset {
    let mut t = Dataset::new(&stream_manifest(), &[]).unwrap();
    t.set_merge_dictionaries(merge);
    t.add_shard(&stream_file(100, 40, 1, &["Delta", "United"]), 100, None).unwrap();
    t.add_shard(&stream_file(101, 25, 1, &["Alaska", "Delta", "JetBlue"]), 101, None).unwrap();
    t.add_shard(&stream_file(102, 60, 1, &["United"]), 102, None).unwrap();
    t.add_shard(&stream_file(103, 10, 1, &[]), 103, None).unwrap(); // all-null airline: empty dictionary
    t
}

fn register_flex(name: &'static str, make: impl Fn() -> Dataset) -> impl Fn(&SessionContext) {
    move |ctx| {
        ctx.register_table(name, Arc::new(FlexTable::new(Arc::new(RwLock::new(make())), Arc::new(AtomicU64::new(0))))).unwrap();
    }
}

#[tokio::test]
async fn dictionary_grouping_gives_the_same_results_and_types() {
    let queries = [
        "SELECT airline, SUM(revenue_usd) AS r, COUNT(*) AS n FROM revenue GROUP BY airline ORDER BY airline",
        "SELECT _epoch, airline, SUM(revenue_usd) AS r FROM revenue GROUP BY _epoch, airline ORDER BY _epoch, airline",
        "SELECT airline, COUNT(DISTINCT tail_id) AS t FROM revenue GROUP BY airline ORDER BY airline",
    ];
    for sql in queries {
        let (off, on) = both_ways(register_flex("revenue", || table(None)), sql).await;
        assert_eq!(off[0].schema(), on[0].schema(), "{sql}");
        assert_eq!(pretty_format_batches(&off).unwrap().to_string(), pretty_format_batches(&on).unwrap().to_string(), "{sql}");
    }
    let plan = plan(&session(table(None), true).0, queries[0]).await;
    assert!(plan.contains("dictionary_codes(airline"), "{plan}");
}

#[tokio::test]
async fn streaming_dictionaries_group_by_value_merged_or_not() {
    let queries = [
        "SELECT airline, COUNT(*) AS n, SUM(speed_mbps) AS s FROM revenue GROUP BY airline ORDER BY airline NULLS LAST",
        "SELECT _epoch, COUNT(DISTINCT modem_mac) AS m, COUNT(DISTINCT airline) AS a FROM revenue GROUP BY _epoch ORDER BY _epoch",
        "SELECT modem_mac, airline, COUNT(*) AS n FROM revenue GROUP BY modem_mac, airline ORDER BY modem_mac, airline NULLS LAST",
    ];
    let mut reference = Vec::new();
    for merge in [false, true] {
        for (i, sql) in queries.iter().enumerate() {
            let (off, on) = both_ways(register_flex("revenue", move || stream_dataset(merge)), sql).await;
            let (a, b) = (pretty_format_batches(&off).unwrap().to_string(), pretty_format_batches(&on).unwrap().to_string());
            assert_eq!(a, b, "merge={merge}: {sql}");
            assert_eq!(off[0].schema(), on[0].schema());
            if merge {
                assert_eq!(b, reference[i], "merging changes no result: {sql}");
            } else {
                reference.push(b);
            }
        }
    }
    // Nulls group together: the all-null window and every 5th entity.
    let (_, on) = both_ways(register_flex("revenue", || stream_dataset(true)), queries[0]).await;
    let text = pretty_format_batches(&on).unwrap().to_string();
    assert!(text.contains("|         | 35 |"), "{text}"); // 8 + 5 + 12 nulls + the 10-entity null window
}

#[test]
fn merged_streaming_shards_share_one_dictionary() {
    let t = stream_dataset(true);
    let latest: Vec<_> = t
        .shards
        .keys()
        .map(|&k| {
            let (codes, values) = t.dictionary_codes("airline", Some(k), 1, 1).unwrap();
            (codes.len(), values.len())
        })
        .collect();
    // Every shard points at the one shared dictionary (Delta, United, Alaska, JetBlue).
    assert_eq!(latest.iter().map(|l| l.1).collect::<Vec<_>>(), [4, 4, 4, 4]);
    assert_eq!(t.dictionary("airline", Some(102)).unwrap(), ["Delta", "United", "Alaska", "JetBlue"]);
    // Codes stay consistent across shards: "United" is one code everywhere.
    let united = |k| {
        let (codes, values) = t.dictionary_codes("airline", Some(k), 1, 1).unwrap();
        codes.iter().filter(|&&c| c != u32::MAX && values[c as usize] == "United").map(|&c| c).collect::<HashSet<_>>()
    };
    assert_eq!(united(100), united(102));
}

#[tokio::test]
async fn dictionary_grouping_handles_mixed_and_duplicate_dictionaries() {
    use arrow::array::{DictionaryArray, Int64Array as I64};
    use arrow::datatypes::{Field, Schema, UInt16Type};
    // Two batches with different dictionaries; the second lists "a" twice.
    let d1 = DictionaryArray::<UInt16Type>::try_new(vec![0u16, 1, 0, 2].into(), Arc::new(StringArray::from(vec!["a", "b", "c"]))).unwrap();
    let d2 = DictionaryArray::<UInt16Type>::try_new(
        arrow::array::UInt16Array::from(vec![Some(0), Some(1), None, Some(2)]),
        Arc::new(StringArray::from(vec!["b", "a", "a"])),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", d1.data_type().clone(), true), Field::new("v", DataType::Int64, false)]));
    let b1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(d1), Arc::new(I64::from(vec![1, 2, 3, 4]))]).unwrap();
    let b2 = RecordBatch::try_new(schema.clone(), vec![Arc::new(d2), Arc::new(I64::from(vec![10, 20, 30, 40]))]).unwrap();
    let register = |ctx: &SessionContext| {
        let t = datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![b1.clone(), b2.clone()]]).unwrap();
        ctx.register_table("t", Arc::new(t)).unwrap();
    };
    let sql = "SELECT k, SUM(v) AS s FROM t GROUP BY k ORDER BY k NULLS LAST";
    let (off, on) = both_ways(register, sql).await;
    let text = pretty_format_batches(&on).unwrap().to_string();
    assert_eq!(pretty_format_batches(&off).unwrap().to_string(), text);
    // a: 1 + 3 + 20 + 40, b: 2 + 10, c: 4, null: 30
    for line in ["| a | 64 |", "| b | 12 |", "| c | 4  |", "|   | 30 |"] {
        assert!(text.contains(line), "{line}\n{text}");
    }
}

#[test]
fn merged_streaming_dictionaries_are_held_once() {
    // 30 windows, each bringing new MACs: one shared dictionary, not one per window.
    let mut merged = Dataset::new(&stream_manifest(), &[]).unwrap();
    let mut separate = Dataset::new(&stream_manifest(), &[]).unwrap();
    separate.set_merge_dictionaries(false);
    for w in 0..30u64 {
        // Shift entity numbering per window so every window adds new modem_mac values.
        let file = stream_file(100 + w, 50 + w as u32, 1, &["Delta", "United"]);
        merged.add_shard(&file, 100 + w, None).unwrap();
        separate.add_shard(&file, 100 + w, None).unwrap();
    }
    let values = |t: &Dataset, k: u64| match t.shards[&k].arrays_for_test("modem_mac") {
        Some(a) => a.as_any_dictionary().values().to_data(),
        None => panic!("no modem_mac"),
    };
    // Every shard points at the same (latest) dictionary array.
    assert!(values(&merged, 100).ptr_eq(&values(&merged, 129)));
    // Accounting counts it once: merged data is no larger than per-window dictionaries.
    assert!(merged.data_bytes() <= separate.data_bytes(), "{} vs {}", merged.data_bytes(), separate.data_bytes());
}

