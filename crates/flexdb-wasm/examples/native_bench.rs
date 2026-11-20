//! Native baseline for the browser benchmark: same FlexTable, same queries, same data.
//!
//!   cargo run --release --example native_bench --target aarch64-apple-darwin -- <mobile-demand-sim dir>

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use datafusion::prelude::{SessionConfig, SessionContext};
use flexdb_wasm::flex_table::{Dataset, FlexTable};

fn load(dir: &str, manifest: &str) -> FlexTable {
    let text = std::fs::read_to_string(format!("{dir}/{manifest}")).unwrap();
    let m: serde_json::Value = serde_json::from_str(&text).unwrap();
    let base = std::fs::read(format!("{dir}/{}", m["base"].as_str().unwrap())).unwrap();
    let mut t = Dataset::new(&text, &base).unwrap();
    let shard = &m["shards"][0];
    let bytes = std::fs::read(format!("{dir}/{}", shard["file"].as_str().unwrap())).unwrap();
    t.add_shard(&bytes, shard["epochs"][0].as_u64().unwrap(), None).unwrap();
    FlexTable::new(Arc::new(RwLock::new(t)), Arc::new(AtomicU64::new(0)))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let dir = std::env::args().nth(1).expect("path to mobile-demand-sim");
    let revenue = Arc::new(load(&dir, "airline_revenue.manifest.json"));
    let aircraft = Arc::new(load(&dir, "aircraft_tracks.manifest.json"));

    let queries = [
        ("GROUP BY dictionary column", "SELECT airline, SUM(revenue_usd) AS revenue FROM revenue GROUP BY airline ORDER BY revenue DESC LIMIT 10"),
        ("GROUP BY integer key", "SELECT tail_id % 40 AS k, SUM(revenue_usd) FROM revenue GROUP BY k"),
        ("time series (GROUP BY _epoch_start)", "SELECT _epoch_start, SUM(revenue_usd) AS revenue FROM revenue GROUP BY _epoch_start ORDER BY _epoch_start"),
        ("window: top 3 airlines per epoch", "WITH per AS (SELECT _epoch, airline, SUM(revenue_usd) AS r FROM revenue GROUP BY _epoch, airline) SELECT _epoch, airline, r FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY _epoch ORDER BY r DESC) AS rn FROM per) WHERE rn <= 3 ORDER BY _epoch, rn"),
        ("CTE join across datasets", "WITH d AS (SELECT airline, AVG(demand_mbps) AS avg_demand FROM aircraft WHERE demand_mbps > 0 GROUP BY airline), r AS (SELECT airline, SUM(revenue_usd) AS revenue FROM revenue GROUP BY airline) SELECT d.airline, d.avg_demand, r.revenue FROM d JOIN r ON d.airline = r.airline ORDER BY r.revenue DESC LIMIT 10"),
        ("row-level hash join (600k × 600k)", "SELECT COUNT(*) AS n, SUM(r.revenue_usd) AS revenue FROM aircraft a JOIN revenue r ON a._entity_id = r._entity_id AND a._epoch = r._epoch WHERE a._epoch BETWEEN 0 AND 9 AND r._epoch BETWEEN 0 AND 9"),
    ];

    for partitions in [1, num_cpus()] {
        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(partitions));
        ctx.register_table("revenue", revenue.clone()).unwrap();
        ctx.register_table("aircraft", aircraft.clone()).unwrap();
        println!("\n== native, target_partitions={partitions}");
        for (label, sql) in &queries {
            let run = || async { ctx.sql(sql).await.unwrap().collect().await.unwrap() };
            run().await;
            let mut ms: Vec<f64> = Vec::new();
            for _ in 0..3 {
                let t = Instant::now();
                run().await;
                ms.push(t.elapsed().as_secs_f64() * 1000.0);
            }
            ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!("{label:40} {:8.1} ms", ms[1]);
        }
    }
}

fn num_cpus() -> usize {
    std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
}
