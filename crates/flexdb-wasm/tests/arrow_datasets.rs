//! Native tests for Arrow datasets in the store and for filter placement.
//!
//!   cargo test --target "$(rustc -vV | sed -n 's/host: //p')"

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::ipc::writer::StreamWriter;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use flexdb_wasm::arrow_table::{ArrowSet, ArrowTable};
use flexdb_wasm::new_session;
use flexdb_wasm::placement::filter_placement;
use flexdb_wasm::store::FlexStore;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("__epoch", DataType::UInt32, true),
        Field::new("airline", DataType::Utf8, true),
        Field::new("speed", DataType::Float64, true),
    ]))
}

/// One batch per epoch in `epochs`, `rows` rows each.
fn batches(epochs: std::ops::Range<u32>, rows: usize) -> Vec<RecordBatch> {
    epochs
        .map(|e| {
            let cols: Vec<ArrayRef> = vec![
                Arc::new(UInt32Array::from(vec![e; rows])),
                Arc::new(StringArray::from_iter_values((0..rows).map(|i| if i % 2 == 0 { "AA" } else { "BB" }))),
                Arc::new(Float64Array::from_iter_values((0..rows).map(|i| (e * 100) as f64 + i as f64))),
            ];
            RecordBatch::try_new(schema(), cols).unwrap()
        })
        .collect()
}

fn ipc(batches: &[RecordBatch]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut w = StreamWriter::try_new(&mut out, &schema()).unwrap();
    for b in batches {
        w.write(b).unwrap();
    }
    w.finish().unwrap();
    drop(w);
    out
}

async fn query(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql).await.unwrap().collect().await.unwrap()
}

async fn count(ctx: &SessionContext, sql: &str) -> i64 {
    let b = query(ctx, sql).await;
    b[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

fn session_with(name: &str, set: ArrowSet) -> (SessionContext, Arc<RwLock<ArrowSet>>) {
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    let set = Arc::new(RwLock::new(set));
    ctx.register_table(name, Arc::new(ArrowTable::new(name, set.clone(), Default::default()))).unwrap();
    (ctx, set)
}

#[tokio::test]
async fn ipc_stream_decodes_in_place_and_queries() {
    let bytes = ipc(&batches(0..3, 10));
    let len = bytes.len();
    let base = bytes.as_ptr() as usize;
    let set = ArrowSet::from_ipc(bytes).unwrap();
    assert_eq!(set.rows(), 30);
    assert_eq!(set.bytes(), len);
    // Zero copy: the column data points into the IPC payload.
    let speed = set.chunks[0].batches[1].column(2).to_data();
    let ptr = speed.buffers()[0].as_ptr() as usize;
    assert!(ptr >= base && ptr < base + len, "speed column was copied out of the IPC bytes");

    let (ctx, _) = session_with("t", set);
    assert_eq!(count(&ctx, "SELECT COUNT(*) FROM t WHERE airline = 'AA'").await, 15);
}

#[tokio::test]
async fn empty_result_keeps_its_columns() {
    let set = ArrowSet::from_ipc(ipc(&[])).unwrap();
    assert_eq!(set.rows(), 0);
    assert_eq!(set.schema.fields().len(), 3);
    let (ctx, _) = session_with("t", set);
    assert_eq!(count(&ctx, "SELECT COUNT(*) FROM t").await, 0);
}

#[tokio::test]
async fn append_and_trim_slide_a_window_without_reregistering() {
    let (ctx, set) = session_with("t", ArrowSet::from_ipc(ipc(&batches(0..5, 4))).unwrap());
    // Live tick: epochs [5, 7) arrive; keep [2, 7). Epoch 4 was re-fetched, so drop the old copy first.
    {
        let mut s = set.write().unwrap();
        assert_eq!(s.trim("__epoch", 2.0, 4.0).unwrap(), 12); // epochs 0, 1, 4
        assert_eq!(s.append_ipc(ipc(&batches(4..7, 4))).unwrap(), 12);
    }
    let epochs = query(&ctx, "SELECT DISTINCT __epoch FROM t ORDER BY 1").await;
    let got: Vec<u32> = epochs.iter().flat_map(|b| b.column(0).as_any().downcast_ref::<UInt32Array>().unwrap().values().to_vec()).collect();
    assert_eq!(got, vec![2, 3, 4, 5, 6]);
    assert_eq!(count(&ctx, "SELECT COUNT(*) FROM t").await, 20);
}

#[test]
fn trim_copies_only_straddling_batches() {
    // One batch holding epochs 0..4 (straddles), one holding 4..8 (inside).
    let mixed = |from: u32| {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(UInt32Array::from_iter_values(from..from + 4)),
            Arc::new(StringArray::from(vec![Some("AA"), None, Some("BB"), Some("AA")])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
        ];
        RecordBatch::try_new(schema(), cols).unwrap()
    };
    let mut set = ArrowSet::from_ipc(ipc(&[mixed(0), mixed(4)])).unwrap();
    assert_eq!(set.trim("__epoch", 2.0, 100.0).unwrap(), 2);
    assert_eq!(set.rows(), 6);
    // The untouched batch is still in the original chunk; the straddler was copied into a new one.
    assert_eq!(set.chunks.len(), 2);
    assert_eq!(set.chunks[0].batches.len(), 1);
    assert_eq!(set.chunks[0].batches[0].column(0).as_any().downcast_ref::<UInt32Array>().unwrap().value(0), 4);
    assert!(set.trim("missing", 0.0, 1.0).is_err());
}

#[test]
fn appended_rows_must_match_the_columns() {
    let mut set = ArrowSet::from_ipc(ipc(&batches(0..1, 2))).unwrap();
    assert!(set.append_ipc(other_ipc(1)).is_err());
    assert_eq!(set.rows(), 2);
}

/// An IPC stream of `rows` rows whose single Int64 column doesn't match `schema()`.
fn other_ipc(rows: i64) -> Vec<u8> {
    let other = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut bytes = Vec::new();
    let mut w = StreamWriter::try_new(&mut bytes, &other).unwrap();
    w.write(&RecordBatch::try_new(other.clone(), vec![Arc::new(Int64Array::from_iter_values(0..rows))]).unwrap()).unwrap();
    w.finish().unwrap();
    drop(w);
    bytes
}

#[tokio::test]
async fn store_counts_evicts_and_refuses_arrow_datasets() {
    let one = ipc(&batches(0..4, 50));
    let size = one.len();
    let mut store = FlexStore::new(size * 2 + size / 2); // room for two

    store.open_arrow("kept", ArrowSet::from_ipc(one.clone()).unwrap(), true).unwrap();
    let cached = store.open_arrow("cached", ArrowSet::from_ipc(one.clone()).unwrap(), false).unwrap();
    assert_eq!(store.total_bytes(), size * 2);
    let stats = store.stats();
    assert_eq!(stats["datasets"]["kept"]["kind"], "arrow");
    assert_eq!(stats["datasets"]["kept"]["rows"], 200);
    assert_eq!(stats["datasets"]["kept"]["retain"], 1);

    // A third evicts the unretained one, never the retained one.
    store.open_arrow("third", ArrowSet::from_ipc(one.clone()).unwrap(), true).unwrap();
    assert!(cached.read().unwrap().dropped);
    assert!(store.get_arrow("cached").is_err());
    assert!(store.get_arrow("kept").is_ok());

    // Nothing evictable left: refused rather than overcommitted.
    assert!(store.open_arrow("fourth", ArrowSet::from_ipc(one.clone()).unwrap(), true).is_err());
    assert!(store.append_arrow("kept", one.clone()).is_err());

    // A scan of a dropped dataset errors (no silent empty result).
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    ctx.register_table("cached", Arc::new(ArrowTable::new("cached", cached, store.clock.clone()))).unwrap();
    let err = ctx.sql("SELECT COUNT(*) FROM cached").await.unwrap().collect().await.unwrap_err();
    assert!(err.to_string().contains("dropped"), "{err}");

    // Releasing makes it evictable; closing frees it.
    assert_eq!(store.release_arrow("third").unwrap(), 0);
    assert!(store.close("kept"));
    assert_eq!(store.total_bytes(), size);
}

/// Size of one 200-row set, a store with room for two and a half, and an Arrow
/// dataset "t" already open in it.
fn store_with_t(retain: bool) -> (usize, FlexStore, Arc<RwLock<ArrowSet>>) {
    let s = ipc(&batches(0..4, 50)).len();
    let mut store = FlexStore::new(s * 2 + s / 2);
    let t = store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), retain).unwrap();
    (s, store, t)
}

#[test]
fn failed_replace_keeps_the_old_set() {
    let (_, mut store, t) = store_with_t(true);
    assert!(store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..12, 50))).unwrap(), true).is_err());
    assert!(Arc::ptr_eq(&store.get_arrow("t").unwrap(), &t));
    assert_eq!(t.read().unwrap().rows(), 200);
    assert!(!t.read().unwrap().dropped);
}

#[test]
fn refused_replace_evicts_nothing() {
    let (_, mut store, _) = store_with_t(true);
    let b = store.open_arrow("b", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), false).unwrap();
    let evictions = store.stats()["evictions"].clone();
    assert!(store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..12, 50))).unwrap(), true).is_err());
    assert!(store.get_arrow("b").is_ok());
    assert!(!b.read().unwrap().dropped);
    assert_eq!(store.stats()["evictions"], evictions);
}

#[test]
fn append_with_wrong_columns_evicts_nothing() {
    let (s, mut store, t) = store_with_t(true);
    let b = store.open_arrow("b", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), false).unwrap();
    let evictions = store.stats()["evictions"].clone();
    let payload = other_ipc(500);
    assert!(payload.len() > s / 2 && payload.len() <= s * 3 / 2, "payload must fit, but only by evicting");
    assert!(store.append_arrow("t", payload).is_err());
    assert!(!b.read().unwrap().dropped);
    assert_eq!(store.stats()["evictions"], evictions);
    assert_eq!(t.read().unwrap().rows(), 200);
}

#[test]
fn malformed_append_evicts_nothing() {
    let (s, mut store, _) = store_with_t(true);
    let b = store.open_arrow("b", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), false).unwrap();
    let evictions = store.stats()["evictions"].clone();
    // Truncated, not random bytes: arrow-ipc panics on a garbage length prefix.
    let mut payload = ipc(&batches(0..8, 50));
    payload.truncate(payload.len() / 2);
    assert!(payload.len() > s / 2 && payload.len() <= s * 3 / 2, "payload must fit, but only by evicting");
    assert!(store.append_arrow("t", payload).is_err());
    assert!(!b.read().unwrap().dropped);
    assert_eq!(store.stats()["evictions"], evictions);
}

#[test]
fn replace_fits_in_the_room_the_old_set_frees() {
    let s = ipc(&batches(0..4, 50)).len();
    let mut store = FlexStore::new(s);
    let old = store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), true).unwrap();
    store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(4..8, 50))).unwrap(), true).unwrap();
    assert_eq!(store.total_bytes(), s);
    assert!(old.read().unwrap().dropped);
}

#[test]
fn append_fills_the_budget_exactly_and_no_further() {
    let s = ipc(&batches(0..4, 50)).len();
    let a = ipc(&batches(4..6, 50));
    for (budget, ok) in [(s + a.len(), true), (s + a.len() - 1, false)] {
        let mut store = FlexStore::new(budget);
        let t = store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), true).unwrap();
        assert_eq!(store.append_arrow("t", a.clone()).is_ok(), ok, "budget {budget}");
        assert_eq!(store.total_bytes(), if ok { budget } else { s });
        assert_eq!(t.read().unwrap().rows(), if ok { 300 } else { 200 });
    }
}

#[test]
fn append_evicts_others_but_never_its_own_set() {
    let s = ipc(&batches(0..4, 50)).len();
    let a = ipc(&batches(4..6, 50));
    let mut store = FlexStore::new(2 * s + a.len() - 1);
    // "t" is opened first, so it is the least recently used.
    let t = store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), false).unwrap();
    let b = store.open_arrow("b", ArrowSet::from_ipc(ipc(&batches(0..4, 50))).unwrap(), false).unwrap();
    store.append_arrow("t", a).unwrap();
    assert!(!t.read().unwrap().dropped);
    assert_eq!(t.read().unwrap().rows(), 300);
    assert!(b.read().unwrap().dropped);
}

#[test]
fn arrow_and_flex_names_do_not_clobber_each_other() {
    let mut store = FlexStore::new(1 << 30);
    store.open_arrow("t", ArrowSet::from_ipc(ipc(&batches(0..1, 2))).unwrap(), false).unwrap();
    assert!(store.open("t", "{}", &[]).is_err());
}

// ── Filter placement ────────────────────────────────────────────────────────

/// A planner session with schema-only FlexDB-like tables.
fn planner() -> SessionContext {
    let ctx = new_session(1, Arc::new(AtomicBool::new(true)), None);
    let table = Arc::new(Schema::new(vec![
        Field::new("_epoch", DataType::UInt32, false),
        Field::new("win_start", DataType::Int64, false),
        Field::new("modem_mac", DataType::Utf8, true),
        Field::new("airline", DataType::Utf8, true),
        Field::new("satellite_id", DataType::Int64, true),
        Field::new("speed", DataType::Float64, true),
        Field::new("latitude", DataType::Float64, true),
        Field::new("longitude", DataType::Float64, true),
    ]));
    ctx.sql("CREATE SCHEMA silver").await_blocking();
    ctx.register_table("silver.supply", Arc::new(MemTable::try_new(table, vec![vec![]]).unwrap())).unwrap();
    ctx
}

trait Blocking {
    fn await_blocking(self);
}
impl<F: std::future::Future> Blocking for F {
    fn await_blocking(self) {
        futures::executor::block_on(self);
    }
}

async fn local(ctx: &SessionContext, view: &str, predicate: &str) -> bool {
    let p = filter_placement(ctx, view, predicate).await.unwrap();
    p.local
}

const BASE: &str = r#"SELECT modem_mac, win_start, airline, satellite_id, speed, latitude, longitude,
    CASE WHEN satellite_id = 5 THEN 'F1' ELSE 'other' END AS satellite_name
  FROM "silver"."supply" WHERE _epoch >= 10 AND _epoch <= 20 ORDER BY win_start"#;

#[tokio::test]
async fn pass_through_columns_filter_locally() {
    let ctx = planner();
    assert!(local(&ctx, BASE, r#""airline" = 'AA'"#).await);
    assert!(local(&ctx, BASE, r#""modem_mac" IN ('m1', 'm2')"#).await);
    assert!(local(&ctx, BASE, r#""satellite_id" = 5"#).await);
    assert!(local(&ctx, BASE, r#"st_point_in_bbox("latitude", "longitude", 10, -100, 40, -60)"#).await);
}

#[tokio::test]
async fn group_by_keys_filter_locally_other_columns_do_not() {
    let ctx = planner();
    let by_airline = r#"SELECT win_start, airline, COUNT(DISTINCT modem_mac) AS terminals, AVG(speed) AS speed
      FROM "silver"."supply" WHERE _epoch >= 10 GROUP BY win_start, airline"#;
    assert!(local(&ctx, by_airline, r#""airline" = 'AA'"#).await);
    // Aggregated away: the column isn't in the output at all.
    assert!(!local(&ctx, by_airline, r#""modem_mac" = 'm1'"#).await);
    // An aggregate's alias that happens to match a table column must not pass.
    assert!(!local(&ctx, by_airline, r#""speed" > 10"#).await);
}

#[tokio::test]
async fn computed_limited_or_windowed_outputs_do_not_filter_locally() {
    let ctx = planner();
    // Same name as a table column, different values.
    assert!(!local(&ctx, r#"SELECT upper(airline) AS airline FROM "silver"."supply""#, r#""airline" = 'AA'"#).await);
    // A derived column the table doesn't have.
    assert!(!local(&ctx, BASE, r#""satellite_name" = 'F1'"#).await);
    // LIMIT selects different rows when filtered first.
    assert!(!local(&ctx, r#"SELECT * FROM "silver"."supply" ORDER BY speed DESC LIMIT 10"#, r#""airline" = 'AA'"#).await);
    // A window ranks over every row.
    let ranked = r#"SELECT airline, modem_mac, ROW_NUMBER() OVER (ORDER BY speed) AS rn FROM "silver"."supply""#;
    assert!(!local(&ctx, ranked, r#""airline" = 'AA'"#).await);
    // ...but partitioned by the filter column it is the same.
    let per_airline = r#"SELECT airline, modem_mac, ROW_NUMBER() OVER (PARTITION BY airline ORDER BY speed) AS rn FROM "silver"."supply""#;
    assert!(local(&ctx, per_airline, r#""airline" = 'AA'"#).await);
}

#[tokio::test]
async fn placement_reports_why_it_is_not_local() {
    let ctx = planner();
    let p = filter_placement(&ctx, r#"SELECT airline FROM "silver"."supply""#, r#""nope" = 1"#).await.unwrap();
    assert!(!p.local);
    assert!(p.reason.unwrap().contains("does not apply"));
}
