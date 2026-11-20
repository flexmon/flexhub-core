//! End-to-End REST API Caching Integration Test.
//!
//! Spawns a live FlexDB Axum HTTP server on an ephemeral TCP port (`127.0.0.1:0`),
//! executes queries via `reqwest`, and verifies:
//! 1. REST API endpoint responses (`/query`, `/cache`, `/metrics`, `/health`, `/ready`).
//! 2. `X-FlexDB-Affinity-Key` response headers for Kubernetes shard affinity routing.
//! 3. L1 in-memory cache transitions: cold miss -> warm hit -> projection sharing.
//! 4. In-memory `ShardIndexCache` schema reuse without repeated I/O.
//! 5. L2 local NVMe disk cache intercept and filesystem range persistence.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use arrow::array::{Float32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::encode_shard_v3::encode_shard_v3;
use flexdb::autotune::AutoTuneConfig;
use flexdb::cache::ShardCache;
use flexdb::cli::build_router;
use flexdb::storage::FlexStore;
use flexdb::{api, build_catalog_and_session, metrics, AppState};
use tokio::sync::{RwLock, Semaphore};

fn create_mock_shard(start_epoch: i64, num_rows: usize) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("demand_mbps", DataType::Float32, false),
        Field::new("airline", DataType::Utf8, false),
        Field::new("epoch", DataType::Int64, false),
    ]));

    let demand = Float32Array::from((0..num_rows).map(|i| (i as f32) * 1.5).collect::<Vec<_>>());
    let airlines = ["AA", "DL", "UA", "WN", "B6"];
    let airline = StringArray::from(
        (0..num_rows)
            .map(|i| airlines[i % airlines.len()])
            .collect::<Vec<_>>(),
    );
    let epoch = Int64Array::from(
        (0..num_rows)
            .map(|i| start_epoch + (i as i64) * 60)
            .collect::<Vec<_>>(),
    );

    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(demand), Arc::new(airline), Arc::new(epoch)],
    )
    .unwrap();

    encode_shard_v3(&batch, 1, num_rows as u32).unwrap().to_vec()
}

#[tokio::test]
async fn test_cache_e2e_rest_api_lifecycle() {
    // ── 1. Create temporary directory structure ──
    let temp_dir = tempfile::tempdir().unwrap();
    let data_dir = temp_dir.path().join("data").join("test_metrics");
    std::fs::create_dir_all(&data_dir).unwrap();

    let disk_cache_dir = temp_dir.path().join("disk_cache");
    std::fs::create_dir_all(&disk_cache_dir).unwrap();

    // Set env var for disk cache
    std::env::set_var("FLEXDB_DISK_CACHE_DIR", disk_cache_dir.to_str().unwrap());

    // ── 2. Write 3 SHD3 shards within current live rolling window ──
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    // Align to minute boundary within the last hour
    let start_ts = ((now - 3600) / 60) * 60;
    for i in 0..3 {
        let ts = start_ts + (i as i64) * 60;
        let bytes = create_mock_shard(ts, 100);
        let shard_file = data_dir.join(format!("test_metrics_sharded-w{}.shd3", ts));
        std::fs::write(&shard_file, &bytes).unwrap();
    }

    // ── 3. Write manifest.json and catalog.yaml ──
    let manifest = serde_json::json!({
        "pipeline": "test-pipeline",
        "table": "test_metrics",
        "format": "mfb-streaming",
        "version": 2,
        "start_timestamp": start_ts as u64,
        "columns": [
            {"name": "demand_mbps", "type": "float32", "temporal": true},
            {"name": "airline", "type": "utf8", "temporal": true},
            {"name": "epoch", "type": "int64", "temporal": false}
        ],
        "live": {
            "file_pattern": "test_metrics_sharded-w{epoch}.shd3",
            "epoch_interval": 60,
            "ttl": "24h"
        }
    });
    std::fs::write(
        data_dir.join("test_metrics.manifest.json"),
        serde_json::to_string_pretty(&manifest).unwrap(),
    )
    .unwrap();

    let catalog_yaml = format!(
        r#"datasets:
  - name: test_metrics
    format: mfb
    path: "{}"
"#,
        data_dir.display()
    );
    let catalog_path = temp_dir.path().join("catalog.yaml");
    std::fs::write(&catalog_path, &catalog_yaml).unwrap();

    // ── 4. Initialize FlexDB Catalog, Caches, and AppState ──
    let tune = AutoTuneConfig::detect();
    let shard_cache = Arc::new(ShardCache::new(64));
    let catalog_str = catalog_path.to_str().unwrap();

    let (catalog, ctx, _config) = build_catalog_and_session(catalog_str, shard_cache.clone(), &tune)
        .await
        .unwrap();

    let catalog_files = api::query::build_catalog_files(catalog_str, &catalog).await;
    let root_store = FlexStore::from_uri(data_dir.to_str().unwrap())
        .unwrap()
        .with_disk_cache(disk_cache_dir.clone());

    let state = Arc::new(AppState {
        ctx,
        catalog: RwLock::new(catalog),
        catalog_path: Arc::new(RwLock::new(catalog_str.to_string())),
        catalog_files: RwLock::new(catalog_files),
        root_store: Some(root_store),
        shard_cache: shard_cache.clone(),
        query_semaphore: Semaphore::new(16),
        autotune_config: tune,
        metrics: metrics::FlexMetrics::new(),
        ready: AtomicBool::new(true),
    });

    // ── 5. Bind ephemeral TCP port and spawn live Axum server ──
    let app = build_router(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let base_url = format!("http://127.0.0.1:{}", port);

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    // Allow server a brief moment to bind
    tokio::time::sleep(Duration::from_millis(50)).await;
    let client = reqwest::Client::new();

    // ── 6. Check /health, /ready, and initial /cache ──
    let health_resp = client.get(format!("{}/health", base_url)).send().await.unwrap();
    assert_eq!(health_resp.status(), reqwest::StatusCode::OK);

    let ready_resp = client.get(format!("{}/ready", base_url)).send().await.unwrap();
    assert_eq!(ready_resp.status(), reqwest::StatusCode::OK);

    let init_cache_resp = client.get(format!("{}/cache", base_url)).send().await.unwrap();
    assert_eq!(init_cache_resp.status(), reqwest::StatusCode::OK);
    let init_cache: serde_json::Value = init_cache_resp.json().await.unwrap();
    assert_eq!(init_cache["in_memory"]["hits"], 0);
    assert_eq!(init_cache["in_memory"]["misses"], 0);

    // ── 7. Query 1: Cold Execution (L1 & L2 Miss) ──
    let q1 = serde_json::json!({
        "sql": "SELECT demand_mbps FROM test_metrics WHERE _epoch BETWEEN 0 AND 2",
        "format": "json"
    });
    let resp1 = client.post(format!("{}/query", base_url))
        .json(&q1)
        .send()
        .await
        .unwrap();

    assert_eq!(resp1.status(), reqwest::StatusCode::OK);

    // Verify X-FlexDB-Affinity-Key response header
    let affinity_header = resp1.headers().get("x-flexdb-affinity-key")
        .expect("X-FlexDB-Affinity-Key header must be present")
        .to_str()
        .unwrap();
    assert_eq!(affinity_header, "test_metrics:0-2");

    let tables_resp = client.get(format!("{}/tables", base_url)).send().await.unwrap();
    let tables_json: serde_json::Value = tables_resp.json().await.unwrap();
    println!("Tables registered: {:?}", tables_json);

    let body1: serde_json::Value = resp1.json().await.unwrap();
    println!("Query 1 response body: {:?}", body1);
    assert_eq!(body1["row_count"].as_u64().unwrap_or(0), 300, "Query must return exactly 300 rows (3 shards * 100)");

    // Allow moka's async maintenance task to sync weighted size
    shard_cache.inner.run_pending_tasks().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    shard_cache.inner.run_pending_tasks().await;
    println!("Direct shard_cache entry_count: {}, weighted_size: {}", shard_cache.inner.entry_count(), shard_cache.inner.weighted_size());

    // Verify /cache after Cold Query
    let cache_after_cold: serde_json::Value = client.get(format!("{}/cache", base_url))
        .send().await.unwrap().json().await.unwrap();
    println!("Cache after cold query: {:?}", cache_after_cold);
    let misses_after_q1 = cache_after_cold["in_memory"]["misses"].as_u64().unwrap();
    let hits_after_q1 = cache_after_cold["in_memory"]["hits"].as_u64().unwrap();
    assert_eq!(misses_after_q1, 3, "Cold query on 3 shards must register exactly 3 cache misses");
    assert_eq!(hits_after_q1, 0, "Cold query must have 0 cache hits");
    assert_eq!(cache_after_cold["in_memory"]["entry_count"].as_u64().unwrap(), 3);
    assert!(cache_after_cold["in_memory"]["size_bytes"].as_u64().unwrap() > 0);

    // ── 8. Query 2: Warm Execution (L1 Cache Hit!) ──
    let resp2 = client.post(format!("{}/query", base_url))
        .json(&q1)
        .send()
        .await
        .unwrap();

    assert_eq!(resp2.status(), reqwest::StatusCode::OK);

    shard_cache.inner.run_pending_tasks().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    shard_cache.inner.run_pending_tasks().await;

    let cache_after_warm: serde_json::Value = client.get(format!("{}/cache", base_url))
        .send().await.unwrap().json().await.unwrap();
    let hits_after_q2 = cache_after_warm["in_memory"]["hits"].as_u64().unwrap();
    let misses_after_q2 = cache_after_warm["in_memory"]["misses"].as_u64().unwrap();

    assert_eq!(hits_after_q2, 3, "Warm query must increment in-memory cache hits by 3 (all 3 shards hit L1)");
    assert_eq!(misses_after_q2, 3, "Warm query must NOT increment cache misses!");

    // ── 9. Query 3: Projection Sharing (Overlapping Column Query) ──
    // Request demand_mbps (already cached!) and airline (not yet cached!)
    let q3 = serde_json::json!({
        "sql": "SELECT demand_mbps, airline FROM test_metrics WHERE _epoch BETWEEN 0 AND 2",
        "format": "json"
    });
    let resp3 = client.post(format!("{}/query", base_url))
        .json(&q3)
        .send()
        .await
        .unwrap();

    assert_eq!(resp3.status(), reqwest::StatusCode::OK);

    shard_cache.inner.run_pending_tasks().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    shard_cache.inner.run_pending_tasks().await;

    let cache_after_q3: serde_json::Value = client.get(format!("{}/cache", base_url))
        .send().await.unwrap().json().await.unwrap();
    println!("Cache after Query 3: {:?}", cache_after_q3);
    let hits_after_q3 = cache_after_q3["in_memory"]["hits"].as_u64().unwrap();
    let misses_after_q3 = cache_after_q3["in_memory"]["misses"].as_u64().unwrap();

    // Query 3 cold composite projection misses the composite key but caches it
    assert_eq!(hits_after_q3, hits_after_q2);
    assert_eq!(misses_after_q3, misses_after_q2 + 3, "New projection column set must register cold misses");
    // Shard index cache hit for all 3 shards!
    let index_hits = cache_after_q3["shard_index"]["hits"].as_u64().unwrap();
    assert_eq!(index_hits, 3, "Shard index cache must register 3 hits (skipping header & schema I/O)");

    // ── 10. Query 4: Warm Composite Projection Hit ──
    let resp4 = client.post(format!("{}/query", base_url))
        .json(&q3)
        .send()
        .await
        .unwrap();
    assert_eq!(resp4.status(), reqwest::StatusCode::OK);

    shard_cache.inner.run_pending_tasks().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    shard_cache.inner.run_pending_tasks().await;

    let cache_after_q4: serde_json::Value = client.get(format!("{}/cache", base_url))
        .send().await.unwrap().json().await.unwrap();
    println!("Cache after Query 4: {:?}", cache_after_q4);
    let hits_after_q4 = cache_after_q4["in_memory"]["hits"].as_u64().unwrap();
    let misses_after_q4 = cache_after_q4["in_memory"]["misses"].as_u64().unwrap();

    assert_eq!(hits_after_q4, hits_after_q3 + 3, "Repeated multi-column query must hit composite cache!");
    assert_eq!(misses_after_q4, misses_after_q3, "Warm composite query must NOT increment misses!");

    // ── 11. Check Prometheus /metrics Endpoint ──
    let metrics_text = client.get(format!("{}/metrics", base_url))
        .send().await.unwrap()
        .text().await.unwrap();

    assert!(metrics_text.contains("flexdb_cache_hits_total"), "Prometheus metrics must contain hits");
    assert!(metrics_text.contains("flexdb_cache_misses_total"), "Prometheus metrics must contain misses");
    assert!(metrics_text.contains("flexdb_cache_size_bytes"), "Prometheus metrics must contain size bytes");

    // ── 12. Verify L2 Disk Cache via root_store and GET /cache ──
    let first_shard_file = format!("test_metrics_sharded-w{}.shd3", start_ts);
    let store = state.root_store.as_ref().unwrap();
    // Cold read: disk cache miss -> loads and caches to disk
    let bytes1 = store.read(&first_shard_file).await.unwrap();
    assert!(!bytes1.is_empty());
    // Warm read: disk cache HIT!
    let bytes2 = store.read(&first_shard_file).await.unwrap();
    assert_eq!(bytes1, bytes2);

    let cache_after_disk: serde_json::Value = client.get(format!("{}/cache", base_url))
        .send().await.unwrap().json().await.unwrap();
    println!("Cache after disk test: {:?}", cache_after_disk);
    assert_eq!(cache_after_disk["disk_cache"]["hits"], 1, "Disk cache must register 1 hit on repeat read");
    assert_eq!(cache_after_disk["disk_cache"]["misses"], 1, "Disk cache must register 1 miss on cold read");
}
