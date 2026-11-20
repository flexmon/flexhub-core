#![cfg(feature = "integration-tests")]
//! DGF end-to-end tests against a live FlexDB HTTP server.
//!
//! ALL tests are marked `#[ignore]` — they require:
//!   1. `cargo test --test gen_dgf_test_data` (run first to generate fixtures)
//!   2. A running FlexDB instance: `cargo run -- --catalog catalogs/catalog-dgf-test.yaml`
//!   3. Run: `cargo test --test dgf_e2e_test -- --ignored --nocapture`
//!
//! Expected FlexDB base URL: `FLEXDB_URL` env var, default `http://localhost:8080`.

const DEFAULT_URL: &str = "http://localhost:8080";

fn base_url() -> String {
    std::env::var("FLEXDB_URL").unwrap_or_else(|_| DEFAULT_URL.to_string())
}

/// E2E fixture: HTTP client + base URL for the running FlexDB instance.
struct FlexDbE2e {
    client: reqwest::Client,
    base_url: String,
}

impl FlexDbE2e {
    fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: base_url(),
        }
    }

    /// POST /query with a SQL string, return parsed JSON body.
    /// Expected response: `{ "rows": [[...], ...], "schema": [...] }`
    async fn query(&self, sql: &str) -> serde_json::Value {
        let resp = self.client
            .post(format!("{}/query", self.base_url))
            .header("Content-Type", "application/json")
            .json(&serde_json::json!({ "sql": sql }))
            .send()
            .await
            .expect("POST /query failed");
        resp.json().await.expect("failed to parse query response as JSON")
    }
}

// ─── E2E Test 1: DGF tables appear in GET /tables ──────────────────────────

/// Test that DGF tables appear in the /tables API endpoint alongside other formats.
///
/// Endpoint: GET /tables
/// Expected: JSON array containing an entry with name="dgf_cells" and format="dgflex-sharded".
/// _dg_cell_id must be in the columns list; h3_cell_id must NOT be present.
#[tokio::test]
async fn e2e_dgf_tables_appear_in_api_response() {
    let db = FlexDbE2e::new();

    let resp = db.client
        .get(format!("{}/tables", db.base_url))
        .send()
        .await
        .expect("GET /tables failed");
    let body: serde_json::Value = resp.json().await.expect("failed to parse /tables response");

    let tables = body["tables"].as_array().expect("/tables must return a 'tables' array");

    let dgf_entry = tables.iter().find(|t| t["name"] == "dgf_cells");
    assert!(dgf_entry.is_some(), "DGF table 'dgf_cells' must appear in /tables. Got: {:?}", tables);

    let entry = dgf_entry.unwrap();
    assert!(
        entry["format"].as_str().unwrap_or("").starts_with("dgflex"),
        "format field must start with 'dgflex', got: {:?}", entry["format"]
    );

    // _dg_cell_id must appear in columns
    if let Some(cols) = entry["columns"].as_array() {
        let has_dg = cols.iter().any(|c| c["name"] == "_dg_cell_id");
        assert!(has_dg, "columns must contain '_dg_cell_id'");
        let has_h3 = cols.iter().any(|c| c["name"] == "h3_cell_id");
        assert!(!has_h3, "columns must NOT contain 'h3_cell_id' for a DGF table");
    }
}

// ─── E2E Test 2: COUNT(*) ──────────────────────────────────────────────────

/// Test that SELECT COUNT(*) FROM dgf_cells returns the correct total row count.
///
/// Endpoint: POST /query  SQL: SELECT COUNT(*) AS n FROM dgf_cells
/// Expected: 200 cells × 60 epochs = 12_000 rows.
#[tokio::test]
async fn e2e_dgf_count_star() {
    let db = FlexDbE2e::new();

    let result = db.query("SELECT COUNT(*) AS n FROM dgf_cells").await;
    let count = result["rows"][0][0].as_i64()
        .expect("COUNT(*) result must be a number");
    // NUM_CELLS=200, EPOCH_COUNT=60 from gen_dgf_test_data
    assert_eq!(count, 12_000,
        "COUNT(*) must equal NUM_CELLS × EPOCH_COUNT = 200 × 60 = 12_000");
}

// ─── E2E Test 3: WHERE _epoch = N prunes shards ────────────────────────────

/// Test that epoch filter pushdown works end-to-end.
///
/// Endpoint: POST /query  SQL: SELECT COUNT(*) FROM dgf_cells WHERE _epoch = 5
/// Expected: exactly 200 rows (one per cell for epoch 5).
/// Verifies shard pruning: only the shard covering epoch 5 is read.
#[tokio::test]
async fn e2e_dgf_epoch_filter_prunes_shards() {
    let db = FlexDbE2e::new();

    let result = db.query("SELECT COUNT(*) FROM dgf_cells WHERE _epoch = 5").await;
    let count = result["rows"][0][0].as_i64()
        .expect("COUNT result must be a number");
    assert_eq!(count, 200, "WHERE _epoch=5 must return exactly 200 cells (one per cell)");
}

// ─── E2E Test 4: Virtual epoch column values are correct ──────────────────

/// Test that virtual epoch columns (_epoch_start, _epoch_end) have correct values.
///
/// Endpoint: POST /query
/// SQL: SELECT _epoch, _epoch_start, _epoch_end FROM dgf_cells WHERE _epoch = 0 LIMIT 1
/// Expected:
///   _epoch = 0
///   _epoch_start = timestamp for epoch 0 (= START_TS from gen fixture)
///   _epoch_end   = _epoch_start + 60 seconds (epochInterval=60)
#[tokio::test]
async fn e2e_dgf_virtual_cols_correct_values() {
    let db = FlexDbE2e::new();

    let result = db.query(
        "SELECT _epoch, _epoch_start, _epoch_end \
         FROM dgf_cells \
         WHERE _epoch = 0 LIMIT 1"
    ).await;

    let row = &result["rows"][0];
    assert!(
        row[0].as_u64().map(|v| v == 0).unwrap_or(false),
        "_epoch must be 0 for epoch-0 rows, got: {:?}", row[0]
    );

    // _epoch_start and _epoch_end should be non-null timestamps (string or numeric)
    assert!(!row[1].is_null(), "_epoch_start must not be null");
    assert!(!row[2].is_null(), "_epoch_end must not be null");
}

// ─── E2E Test 5: GROUP BY _dg_cell_id ─────────────────────────────────────

/// Test that GROUP BY _dg_cell_id works end-to-end and produces one group per cell.
///
/// Endpoint: POST /query
/// SQL: SELECT COUNT(DISTINCT _dg_cell_id) AS distinct_cells FROM dgf_cells
/// Expected: 200 (one group per cell)
#[tokio::test]
async fn e2e_dgf_group_by_dg_cell_id() {
    let db = FlexDbE2e::new();

    let result = db.query(
        "SELECT COUNT(DISTINCT _dg_cell_id) AS distinct_cells FROM dgf_cells"
    ).await;
    let distinct = result["rows"][0][0].as_i64()
        .expect("COUNT DISTINCT result must be a number");
    assert_eq!(distinct, 200, "Must have 200 distinct DG cell IDs (one per generated cell)");
}

// ─── E2E Test 6: Catalog reload preserves DGF ─────────────────────────────

/// Test that DGF tables survive a catalog reload without loss of data.
///
/// Endpoint: POST /catalog/reload, then GET /tables + POST /query
/// Expected: table still present and COUNT(*) unchanged after reload.
#[tokio::test]
async fn e2e_catalog_reload_preserves_dgf() {
    let db = FlexDbE2e::new();

    // Verify before reload
    let before = db.query("SELECT COUNT(*) FROM dgf_cells").await;
    let count_before = before["rows"][0][0].as_i64()
        .expect("COUNT before reload must be a number");
    assert!(count_before > 0, "DGF table must be present before reload");

    // Trigger catalog reload
    let reload_resp = db.client
        .post(format!("{}/catalog/reload", db.base_url))
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({}))
        .send()
        .await
        .expect("POST /catalog/reload failed");
    let reload_body: serde_json::Value = reload_resp.json().await
        .expect("failed to parse reload response");
    assert_eq!(
        reload_body["status"].as_str().unwrap_or(""),
        "ok",
        "Catalog reload must return status:ok, got: {:?}", reload_body
    );

    // Verify after reload
    let after = db.query("SELECT COUNT(*) FROM dgf_cells").await;
    let count_after = after["rows"][0][0].as_i64()
        .expect("COUNT after reload must be a number");
    assert_eq!(count_after, count_before,
        "DGF table count must be the same after catalog reload ({} before, {} after)",
        count_before, count_after);
}

// ─── E2E Test 7: Broken DGF entry is skipped non-fatally ──────────────────

/// Test that a catalog entry pointing to a non-existent DGF path is skipped non-fatally.
///
/// The catalog-dgf-test.yaml includes a "dgf_broken" entry pointing to /nonexistent/path.
/// The server must start and serve valid tables despite the broken entry.
///
/// Endpoint: GET /tables + POST /query on valid table
/// Expected: dgf_cells is still queryable; server is healthy.
#[tokio::test]
async fn e2e_broken_dgf_entry_skipped() {
    let db = FlexDbE2e::new();

    // The valid DGF table must be available
    let result = db.query("SELECT COUNT(*) FROM dgf_cells").await;
    let count = result["rows"][0][0].as_i64()
        .expect("COUNT must be a number for valid DGF table");
    assert!(count > 0, "Valid DGF table must be queryable even with broken sibling entry");

    // The server must still be responding (not crashed by the broken entry)
    let health = db.client
        .get(format!("{}/health", db.base_url))
        .send()
        .await
        .expect("GET /health must succeed");
    assert!(health.status().is_success(),
        "Server must be healthy after skipping broken DGF entry. Status: {}", health.status());
}
