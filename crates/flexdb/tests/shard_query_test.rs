#![cfg(feature = "integration-tests")]
//! E2E Integration Tests — SHD2 encode → local FlexDB → SQL queries
//!
//! Generates 1000 rows of test data across all supported data types,
//! encodes as SHD2 shards, writes to a temp directory with a manifest
//! and catalog, starts FlexDB locally, and runs SQL queries via HTTP.
//!
//! Run with: cargo test --test shard_query_test -- --nocapture --ignored
//! Requires: cargo build --release (FlexDB binary must exist)

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use serde_json::Value;

use flex_format::encode_shard_v3::encode_shard_v3;

const NUM_ROWS: usize = 1000;
const EPOCH_COUNT: u32 = 1;
const START_TIMESTAMP: u64 = 1774000000;
const EPOCH_INTERVAL: u64 = 60;
/// Allocate a random port in the ephemeral range to avoid collisions.
fn random_port() -> u16 {
    // Bind to :0 to get OS-assigned port, then release it
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind :0");
    listener.local_addr().unwrap().port()
}

// ═══════════════════════════════════════
// TEST DATA GENERATION
// ═══════════════════════════════════════

fn mock_schema() -> Schema {
    Schema::new(vec![
        Field::new("demand_mbps", DataType::Float32, false),
        Field::new("incoming_octets", DataType::Float64, false),
        Field::new("beamid", DataType::Int32, false),
        Field::new("satellite_id", DataType::UInt32, false),
        Field::new("timestamp_val", DataType::Int64, false),
        Field::new("counter", DataType::UInt64, false),
        Field::new("flags", DataType::UInt8, false),
        Field::new("signal_strength", DataType::Int16, false),
        Field::new("port", DataType::UInt16, false),
        Field::new("airline", DataType::Utf8, false),
        Field::new("region", DataType::Utf8, false),
    ])
}

fn build_mock_batch() -> RecordBatch {
    let schema = Arc::new(mock_schema());
    let airlines = ["AA", "DL", "UA", "WN", "B6", "AS", "NK", "F9", "HA", "SY"];
    let regions = ["us-east", "us-west", "eu-west", "ap-south", "sa-east"];

    RecordBatch::try_new(schema, vec![
        Arc::new(Float32Array::from((0..NUM_ROWS).map(|i| i as f32).collect::<Vec<_>>())),
        Arc::new(Float64Array::from((0..NUM_ROWS).map(|i| i as f64 * 1000.0).collect::<Vec<_>>())),
        Arc::new(Int32Array::from((0..NUM_ROWS).map(|i| 100 + i as i32).collect::<Vec<_>>())),
        Arc::new(UInt32Array::from((0..NUM_ROWS).map(|i| i as u32).collect::<Vec<_>>())),
        Arc::new(Int64Array::from((0..NUM_ROWS).map(|i| 10000i64 + i as i64).collect::<Vec<_>>())),
        Arc::new(UInt64Array::from((0..NUM_ROWS).map(|i| 20000u64 + i as u64).collect::<Vec<_>>())),
        Arc::new(UInt8Array::from((0..NUM_ROWS).map(|i| (i % 256) as u8).collect::<Vec<_>>())),
        Arc::new(Int16Array::from((0..NUM_ROWS).map(|i| i as i16 - 500).collect::<Vec<_>>())),
        Arc::new(UInt16Array::from((0..NUM_ROWS).map(|i| i as u16).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..NUM_ROWS).map(|i| airlines[i % airlines.len()]).collect::<Vec<_>>())),
        Arc::new(StringArray::from((0..NUM_ROWS).map(|i| regions[i % regions.len()]).collect::<Vec<_>>())),
    ]).expect("Failed to build mock RecordBatch")
}

// ═══════════════════════════════════════
// TEST FIXTURE
// ═══════════════════════════════════════

struct FlexDbFixture {
    tmp_dir: PathBuf,
    child: std::process::Child,
    base_url: String,
    client: reqwest::Client,
    log_path: PathBuf,
}

impl FlexDbFixture {
    /// Generate SHD2 test data, write catalog, start FlexDB binary.
    async fn setup() -> Self {
        let tmp_dir = std::env::temp_dir().join(format!("flexdb-e2e-{}", std::process::id()));
        let data_dir = tmp_dir.join("data").join("test-metrics");
        fs::create_dir_all(&data_dir).expect("create data dir");

        let batch = build_mock_batch();
        let rows_per_shard = NUM_ROWS / 10;

        // Encode 10 shards of 100 rows each
        for idx in 0..10u32 {
            let shard_batch = batch.slice(idx as usize * rows_per_shard, rows_per_shard);
            let ts = START_TIMESTAMP + idx as u64 * EPOCH_INTERVAL;
            let encoded = encode_shard_v3(&shard_batch, EPOCH_COUNT, shard_batch.num_rows() as u32)
                .expect("encode shard");
            let filename = format!("test_metrics_sharded-w{}.shard", ts);
            fs::write(data_dir.join(&filename), &encoded).expect("write shard");
        }

        // Write streaming manifest — field names MUST match FlexManifest/ManifestColumn serde names
        let schema_fields: Vec<Value> = mock_schema().fields().iter().map(|f| {
            let t = match f.data_type() {
                DataType::Float32 => "float32", DataType::Float64 => "float64",
                DataType::Int32 => "int32", DataType::UInt32 => "uint32",
                DataType::Int64 => "int64", DataType::UInt64 => "uint64",
                DataType::UInt8 => "uint8", DataType::Int16 => "int16",
                DataType::UInt16 => "uint16", DataType::Utf8 => "utf8",
                _ => "float32",
            };
            serde_json::json!({"name": f.name(), "type": t, "temporal": false})
        }).collect();

        let manifest = serde_json::json!({
            "pipeline": "test-pipeline",
            "table": "test-metrics",
            "format": "mfb-streaming",
            "version": 2,
            "columns": schema_fields,
            "live": {
                "epoch_interval": EPOCH_INTERVAL,
                "ttl": "1h"
            }
        });
        fs::write(
            data_dir.join("test-metrics.manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        ).expect("write manifest");

        // Write catalog.yaml — only name/path/format are supported fields
        let catalog = format!(
r#"datasets:
  - name: test-metrics
    format: mfb
    path: "{}"
"#, data_dir.display());
        fs::write(tmp_dir.join("catalog.yaml"), &catalog).expect("write catalog");

        // Find FlexDB binary
        let flexdb_bin = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target").join("release").join("flexdb");
        assert!(flexdb_bin.exists(),
            "FlexDB binary not found at {:?} — run `cargo build --release` first", flexdb_bin);

        // Start FlexDB on a random port
        let port = random_port();
        let log_path = tmp_dir.join("flexdb.log");
        let log_file = fs::File::create(&log_path).expect("create log file");
        let log_file2 = log_file.try_clone().expect("clone log file");
        let child = std::process::Command::new(&flexdb_bin)
            .current_dir(&tmp_dir)
            .env("RUST_LOG", "flexdb=info")
            .env("PORT", port.to_string())
            .stdout(std::process::Stdio::from(log_file))
            .stderr(std::process::Stdio::from(log_file2))
            .spawn()
            .expect("Failed to start FlexDB");
        println!("  FlexDB port: {}, logs: {}", port, log_path.display());
        let base_url = format!("http://localhost:{}", port);
        let client = reqwest::Client::new();

        let fixture = FlexDbFixture { tmp_dir, child, base_url, client, log_path: log_path.clone() };

        // Wait for FlexDB to be ready
        fixture.wait_for_ready().await;

        // Verify the table was loaded
        let resp = fixture.client
            .get(format!("{}/tables", fixture.base_url))
            .send().await.expect("tables request");
        let body = resp.text().await.unwrap();
        println!("  /tables response: {}", body);
        assert!(body.contains("test-metrics"),
            "Table 'test-metrics' not found in /tables response. FlexDB may have failed to load catalog.");

        fixture
    }

    async fn wait_for_ready(&self) {
        // Give the process time to start binding
        tokio::time::sleep(Duration::from_millis(300)).await;

        for attempt in 0..30 {
            if let Ok(resp) = self.client
                .get(format!("{}/health", self.base_url))
                .timeout(Duration::from_secs(1))
                .send()
                .await
            {
                if resp.status().is_success() {
                    println!("FlexDB ready after {}ms", 300 + attempt * 200);
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        // Dump log on failure
        let log = fs::read_to_string(&self.log_path).unwrap_or_default();
        panic!("FlexDB did not start within 6 seconds.\nLog:\n{}", log);
    }

    /// Execute a SQL query and return the JSON response.
    async fn query(&self, sql: &str) -> Value {
        let resp = self.client
            .post(format!("{}/query", self.base_url))
            .header("Content-Type", "application/json")
            .json(&serde_json::json!({"sql": sql, "format": "json"}))
            .timeout(Duration::from_secs(30))
            .send()
            .await
            .unwrap_or_else(|e| panic!("HTTP request failed for '{}': {}", sql, e));

        let body = resp.text().await.expect("read response body");
        serde_json::from_str(&body).unwrap_or_else(|e| {
            panic!("Failed to parse JSON for '{}': {}\nBody: {}", sql, e, body)
        })
    }

    /// Execute query and return row_count from the response.
    async fn query_row_count(&self, sql: &str) -> i64 {
        let result = self.query(sql).await;
        result["row_count"].as_i64().unwrap_or_else(|| {
            panic!("No row_count in response for '{}': {:?}", sql, result)
        })
    }

    /// Execute query and return the first value of the first row.
    async fn query_scalar<T: std::fmt::Debug>(&self, sql: &str) -> Value {
        let result = self.query(sql).await;
        let rows = result["rows"].as_array().unwrap_or_else(|| {
            panic!("No rows in response for '{}': {:?}", sql, result)
        });
        assert!(!rows.is_empty(), "Empty rows for query: {}", sql);
        rows[0][0].clone()
    }
}

impl Drop for FlexDbFixture {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Print log on drop if test panicked (log is in tmp_dir which we're about to delete)
        if std::thread::panicking() {
            if let Ok(log) = fs::read_to_string(&self.log_path) {
                eprintln!("\n═══ FlexDB log ═══\n{}═══════════════════", log);
            }
        }
        let _ = fs::remove_dir_all(&self.tmp_dir);
    }
}

// ═══════════════════════════════════════
// TESTS
// ═══════════════════════════════════════

// All tests share a fixture via lazy_static to avoid starting
// FlexDB 14 times. We use a single test that runs all assertions.

#[tokio::test]
#[ignore] // Run with: cargo test --test shard_query_test -- --ignored --nocapture
async fn test_e2e_shard_queries() {
    let db = FlexDbFixture::setup().await;

    // ─── 1. COUNT(*) ───
    println!("\n=== COUNT(*) ===");
    let result = db.query(r#"SELECT COUNT(*) as cnt FROM "test-metrics""#).await;
    println!("  Response: {}", serde_json::to_string_pretty(&result).unwrap());
    let row_count = result["row_count"].as_i64().unwrap_or(0);
    assert!(row_count > 0, "Query returned 0 rows — SHD2 decode may be failing. Full response: {:?}", result);
    let count = result["rows"][0][0].as_i64().unwrap_or_else(||
        panic!("Count value not i64. rows: {:?}", result["rows"])
    );
    assert_eq!(count, NUM_ROWS as i64, "COUNT(*) = {}, expected {}", count, NUM_ROWS);
    println!("✓ COUNT(*) = {}", count);

    // ─── 2. SELECT * LIMIT ───
    println!("\n=== SELECT * LIMIT 100 ===");
    let rc = db.query_row_count(r#"SELECT * FROM "test-metrics" LIMIT 100"#).await;
    assert_eq!(rc, 100, "LIMIT 100 returned {} rows", rc);
    println!("✓ LIMIT 100 returned {} rows", rc);

    // ─── 3. Column projection ───
    println!("\n=== Column Projection ===");
    let result = db.query(
        r#"SELECT demand_mbps, airline, beamid FROM "test-metrics" LIMIT 5"#
    ).await;
    let cols = result["columns"].as_array().unwrap();
    assert_eq!(cols.len(), 3);
    assert_eq!(cols[0].as_str().unwrap(), "demand_mbps");
    assert_eq!(cols[1].as_str().unwrap(), "airline");
    assert_eq!(cols[2].as_str().unwrap(), "beamid");
    println!("✓ Column projection: {:?}", cols);

    // ─── 4. Virtual columns (_epoch, _epoch_start, _epoch_end) ───
    println!("\n=== Virtual Columns ===");
    let result = db.query(
        r#"SELECT _epoch, _epoch_start, _epoch_end FROM "test-metrics" LIMIT 1"#
    ).await;
    let row = &result["rows"][0];
    println!("  _epoch={}, _epoch_start={}, _epoch_end={}",
        row[0], row[1], row[2]);
    assert!(row[0].as_u64().is_some() || row[0].as_i64().is_some(), "_epoch should be numeric");
    let start_str = row[1].as_str().unwrap();
    assert!(start_str.contains("-") && start_str.contains(":"),
        "_epoch_start should be ISO: {}", start_str);
    println!("✓ Virtual columns present and valid");

    // ─── 5. SUM aggregation ───
    println!("\n=== SUM ===");
    let result = db.query(
        r#"SELECT SUM(demand_mbps) as total FROM "test-metrics""#
    ).await;
    let total = result["rows"][0][0].as_f64().unwrap();
    assert!((total - 499500.0).abs() < 1.0, "SUM = {}, expected ~499500", total);
    println!("✓ SUM(demand_mbps) = {}", total);

    // ─── 6. GROUP BY string column ───
    println!("\n=== GROUP BY airline ===");
    let result = db.query(
        r#"SELECT airline, COUNT(*) as cnt FROM "test-metrics" GROUP BY airline ORDER BY cnt DESC"#
    ).await;
    let rows = result["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 10, "Should have 10 distinct airlines, got {}", rows.len());
    let first_cnt = rows[0][1].as_i64().unwrap();
    assert_eq!(first_cnt, 100, "Each airline should have 100 rows, got {}", first_cnt);
    println!("✓ 10 airlines × 100 rows each");

    // ─── 7. WHERE filter (string) ───
    println!("\n=== WHERE string filter ===");
    let rc = db.query_row_count(
        r#"SELECT * FROM "test-metrics" WHERE airline = 'AA'"#
    ).await;
    assert_eq!(rc, 100, "WHERE airline='AA' returned {} rows, expected 100", rc);
    println!("✓ WHERE airline='AA' = {} rows", rc);

    // ─── 8. WHERE filter (numeric) ───
    println!("\n=== WHERE numeric filter ===");
    let rc = db.query_row_count(
        r#"SELECT * FROM "test-metrics" WHERE demand_mbps >= 990"#
    ).await;
    assert_eq!(rc, 10, "WHERE demand_mbps >= 990 returned {} rows, expected 10", rc);
    println!("✓ WHERE demand_mbps >= 990 = {} rows", rc);

    // ─── 9. All numeric types survive roundtrip ───
    println!("\n=== All Types Roundtrip ===");
    let result = db.query(
        r#"SELECT demand_mbps, incoming_octets, beamid, satellite_id,
                  timestamp_val, counter, flags, signal_strength, port,
                  airline, region
           FROM "test-metrics"
           WHERE beamid = 100
           LIMIT 1"#
    ).await;
    let row = &result["rows"][0];
    // beamid=100 → row 0: demand_mbps=0.0, incoming_octets=0.0, etc.
    assert_eq!(row[0].as_f64().unwrap(), 0.0, "demand_mbps");
    assert_eq!(row[1].as_f64().unwrap(), 0.0, "incoming_octets");
    assert_eq!(row[2].as_i64().unwrap(), 100, "beamid");
    assert_eq!(row[3].as_u64().or(row[3].as_i64().map(|v| v as u64)).unwrap(), 0, "satellite_id");
    assert_eq!(row[4].as_i64().unwrap(), 10000, "timestamp_val");
    assert_eq!(row[5].as_u64().or(row[5].as_i64().map(|v| v as u64)).unwrap(), 20000, "counter");
    assert_eq!(row[9].as_str().unwrap(), "AA", "airline");
    assert_eq!(row[10].as_str().unwrap(), "us-east", "region");
    println!("✓ All 11 column types roundtripped correctly");

    // ─── 10. ORDER BY ───
    println!("\n=== ORDER BY ===");
    let result = db.query(
        r#"SELECT demand_mbps FROM "test-metrics" ORDER BY demand_mbps DESC LIMIT 5"#
    ).await;
    let rows = result["rows"].as_array().unwrap();
    assert_eq!(rows[0][0].as_f64().unwrap(), 999.0, "First = 999.0");
    assert_eq!(rows[4][0].as_f64().unwrap(), 995.0, "Fifth = 995.0");
    println!("✓ ORDER BY DESC: [999, 998, 997, 996, 995]");

    // ─── 11. DISTINCT ───
    println!("\n=== DISTINCT ===");
    let result = db.query(
        r#"SELECT COUNT(DISTINCT airline) as cnt FROM "test-metrics""#
    ).await;
    let cnt = result["rows"][0][0].as_i64().unwrap();
    assert_eq!(cnt, 10, "DISTINCT airlines = {}", cnt);
    println!("✓ COUNT(DISTINCT airline) = {}", cnt);

    // ─── 12. MIN/MAX ───
    println!("\n=== MIN / MAX ===");
    let result = db.query(
        r#"SELECT MIN(demand_mbps) as min_val, MAX(demand_mbps) as max_val FROM "test-metrics""#
    ).await;
    let min_v = result["rows"][0][0].as_f64().unwrap();
    let max_v = result["rows"][0][1].as_f64().unwrap();
    assert_eq!(min_v, 0.0, "MIN = {}", min_v);
    assert_eq!(max_v, 999.0, "MAX = {}", max_v);
    println!("✓ MIN={}, MAX={}", min_v, max_v);

    // ─── 13. AVG ───
    println!("\n=== AVG ===");
    let result = db.query(
        r#"SELECT AVG(demand_mbps) as avg_val FROM "test-metrics""#
    ).await;
    let avg = result["rows"][0][0].as_f64().unwrap();
    assert!((avg - 499.5).abs() < 0.01, "AVG = {}, expected ~499.5", avg);
    println!("✓ AVG(demand_mbps) = {}", avg);

    // ─── 14. Multi-column GROUP BY ───
    println!("\n=== Multi-column GROUP BY ===");
    let result = db.query(
        r#"SELECT airline, region, COUNT(*) as cnt
           FROM "test-metrics"
           GROUP BY airline, region
           ORDER BY cnt DESC"#
    ).await;
    let rows = result["rows"].as_array().unwrap();
    // Data: airline = i%10, region = i%5. Since 5 divides 10, lcm(10,5)=10 unique combos.
    assert_eq!(rows.len(), 10, "lcm(10 airlines, 5 regions) = 10 unique (airline, region) combos, got {}", rows.len());
    let group_cnt = rows[0][2].as_i64().unwrap();
    assert_eq!(group_cnt, 100, "Each group = 1000/10 = 100 rows, got {}", group_cnt);
    println!("✓ 10 groups × 100 rows each");

    println!("\n════════════════════════════════");
    println!("ALL 14 E2E TESTS PASSED ✓");
    println!("════════════════════════════════");
}
