//! Native microbenchmark for GROUP BY on dictionary columns over store tables: the
//! mobile-demand-sim revenue table (one shared dictionary) and live streaming windows
//! (bench/duckdb/data/streaming; one dictionary per window unless merged at ingest).
//!
//!   cargo run --release --example dict_bench --target aarch64-apple-darwin -- \
//!     <mobile-demand-sim dir> <streaming dir> [--explain]

use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use arrow::util::pretty::pretty_format_batches;
use flexdb_wasm::flex_table::{Dataset, FlexTable};
use flexdb_wasm::{new_session_with, SessionOptions};

fn table(ds: Dataset) -> Arc<FlexTable> {
    Arc::new(FlexTable::new(Arc::new(RwLock::new(ds)), Arc::new(AtomicU64::new(0))))
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (mobile, streaming, explain) = (&args[1], &args[2], args.iter().any(|a| a == "--explain"));

    let revenue = || {
        let text = std::fs::read_to_string(format!("{mobile}/airline_revenue.manifest.json")).unwrap();
        let m: serde_json::Value = serde_json::from_str(&text).unwrap();
        let base = std::fs::read(format!("{mobile}/{}", m["base"].as_str().unwrap())).unwrap();
        let mut ds = Dataset::new(&text, &base).unwrap();
        ds.add_shard(&std::fs::read(format!("{mobile}/{}", m["shards"][0]["file"].as_str().unwrap())).unwrap(), 0, None).unwrap();
        ds
    };
    let supply = |merge: bool| {
        let index: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(format!("{streaming}/index.json")).unwrap()).unwrap();
        let manifest = std::fs::read_to_string(format!("{streaming}/manifest.json")).unwrap();
        let mut ds = Dataset::new(&manifest, &[]).unwrap();
        ds.set_merge_dictionaries(merge);
        for w in index["windows"].as_array().unwrap() {
            let bytes = std::fs::read(format!("{streaming}/{}", w["file"].as_str().unwrap())).unwrap();
            ds.add_shard(&bytes, w["windowStart"].as_u64().unwrap() / 60, None).unwrap();
        }
        ds
    };

    // (dictionary grouping, merge streaming dictionaries at ingest)
    for (grouping, merge) in [(false, false), (false, true), (true, false), (true, true)] {
        let ctx = new_session_with(1, SessionOptions { dictionary_grouping: Arc::new(AtomicBool::new(grouping)), ..SessionOptions::default() });
        ctx.register_table("revenue", table(revenue())).unwrap();
        ctx.register_table("supply", table(supply(merge))).unwrap();
        // The same revenue rows as a plain MemTable (no declared ordering), for comparison.
        let rows = ctx.sql("SELECT * FROM revenue").await.unwrap().collect().await.unwrap();
        let mem = datafusion::datasource::MemTable::try_new(rows[0].schema(), vec![rows]).unwrap();
        ctx.register_table("revenue_mem", Arc::new(mem)).unwrap();
        println!("── dictionary grouping {} · streaming dictionaries merged at ingest {}", if grouping { "ON" } else { "off" }, if merge { "ON" } else { "off" });
        let queries = [
            ("revenue: GROUP BY airline", "SELECT airline, SUM(revenue_usd) AS r FROM revenue GROUP BY airline ORDER BY r DESC LIMIT 10"),
            ("revenue: GROUP BY integer key", "SELECT tail_id % 40 AS k, SUM(revenue_usd) AS r FROM revenue GROUP BY k ORDER BY k"),
            ("revenue: _epoch × airline", "SELECT _epoch, airline, SUM(revenue_usd) AS r FROM revenue GROUP BY _epoch, airline ORDER BY _epoch, airline"),
            ("revenue_mem: _epoch × airline", "SELECT _epoch, airline, SUM(revenue_usd) AS r FROM revenue_mem GROUP BY _epoch, airline ORDER BY _epoch, airline"),
            ("supply: COUNT DISTINCT per minute", "SELECT win_start, COUNT(DISTINCT modem_mac) AS n FROM supply GROUP BY win_start ORDER BY win_start"),
            ("supply: GROUP BY realm", "SELECT ndr_nspnairealm, COUNT(*) AS n, SUM(srm_fl_total_expected_speed_mbps) AS fl FROM supply GROUP BY ndr_nspnairealm ORDER BY ndr_nspnairealm NULLS LAST"),
            ("supply: top 20 terminals", "SELECT modem_mac, AVG(srm_fl_total_expected_speed_mbps) AS fl FROM supply GROUP BY modem_mac ORDER BY fl DESC, modem_mac LIMIT 20"),
            ("supply: minute × satellite", "SELECT win_start, ndr_satellite_id, SUM(srm_fl_total_expected_speed_mbps) AS fl FROM supply GROUP BY 1, 2 ORDER BY 1, 2 NULLS LAST"),
        ];
        for (label, sql) in queries {
            if explain {
                let plan = ctx.sql(&format!("EXPLAIN {sql}")).await.unwrap().collect().await.unwrap();
                println!("{}", pretty_format_batches(&plan).unwrap());
            }
            let first = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            let mut times = vec![];
            for _ in 0..9 {
                let t0 = Instant::now();
                ctx.sql(sql).await.unwrap().collect().await.unwrap();
                times.push(t0.elapsed().as_secs_f64() * 1e3);
            }
            times.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let digest = pretty_format_batches(&first).unwrap().to_string();
            println!("  {label:34} {:7.2} ms   result #{:016x}", times[4], fxhash(&digest));
        }
    }
}

fn fxhash(s: &str) -> u64 {
    s.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3))
}
