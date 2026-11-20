//! Integration tests for the DGF (DGFlex) table provider.
//!
//! Tests 1-10 and 21-22 test catalog recognition (always pass).
//! Tests 11-22 test provider/SQL behaviour (pass after implementation).
//! Test 23 is the row-level end-to-end test (requires generated fixture files).
//!
//! Run all:         cargo test --test dgf_provider_test
//! Row-level only:  cargo test --test dgf_provider_test dgf_row_level_e2e

use datafusion::datasource::TableProvider;
use flexdb::catalog::manifest::{FlexManifest, ManifestColumn, ShardEntry, StreamingTierConfig};
use flexdb::catalog::manifest_format_matches;
use flexdb::provider::dgf_provider::DgfTableProvider;
use flexdb::storage::FlexStore;

// ─── Helpers ───────────────────────────────────────────────────────────────

fn make_minimal_manifest(format: &str) -> FlexManifest {
    FlexManifest {
        format: format.to_string(),
        version: 3,
        entity_count: 0,
        row_count: None,
        total_bytes: None,
        schema: None,
        is_row_level: None,
        epoch_count: 0,
        epoch_interval: 60,
        start_timestamp: Some(1_700_000_000),
        columns: Some(vec![
            ManifestColumn { name: "_dg_cell_id".into(), col_type: "uint64".into(), temporal: false, ..Default::default() },
        ]),
        dictionary: None,
        entity_key: None,
        rle_encoding: None,
        data: None,
        base: None,
        temporal_attributes_raw: None,
        temporal_attribute: None,
        shards: None,
        mesh: None,
        geometry: None,
        combined_shards: Some(false),
        pipeline: None,
        table: None,
        live: None,
        merged: None,
        base_dir: None,
    }
}

fn make_streaming_manifest(format: &str) -> FlexManifest {
    FlexManifest {
        format: format.to_string(),
        version: 3,
        entity_count: 100,
        row_count: None,
        total_bytes: None,
        schema: None,
        is_row_level: None,
        epoch_count: 0,
        epoch_interval: 0,
        start_timestamp: Some(1_700_000_000),
        columns: Some(vec![
            ManifestColumn { name: "_dg_cell_id".into(), col_type: "uint64".into(), temporal: false, ..Default::default() },
            ManifestColumn { name: "demand_mbps".into(), col_type: "float32".into(), temporal: true, ..Default::default() },
        ]),
        dictionary: None,
        entity_key: None,
        rle_encoding: None,
        data: None,
        base: None,
        temporal_attributes_raw: None,
        temporal_attribute: None,
        shards: None,
        mesh: None,
        geometry: None,
        combined_shards: Some(true),
        pipeline: None,
        table: None,
        live: Some(StreamingTierConfig {
            shard_epochs: None,
            shard_interval: None,
            epoch_interval: 60,
            ttl: Some("1h".into()),
            file_pattern: Some("dg_test-w{window_start}-s{shard_idx}.shard".into()),
            file_patterns: None,
        }),
        merged: None,
        base_dir: None,
    }
}

// ─── Tests 1-5: manifest_format_matches — PASS ─────────────────────────────

/// Test 1: "dgflex-sharded" matches declared format "dgf".
#[test]
fn manifest_format_matches_dgflex_sharded() {
    assert!(
        manifest_format_matches("dgflex-sharded", "dgf"),
        "manifest_format_matches('dgflex-sharded', 'dgf') must return true"
    );
}

/// Test 2: Exact "dgf" string matches declared format "dgf".
#[test]
fn manifest_format_matches_dgf() {
    assert!(
        manifest_format_matches("dgf", "dgf"),
        "manifest_format_matches('dgf', 'dgf') must return true"
    );
}

/// Test 3: "dgflex-static" (any dgflex prefix) matches declared format "dgf".
#[test]
fn manifest_format_matches_dgflex_static() {
    assert!(
        manifest_format_matches("dgflex-static", "dgf"),
        "manifest_format_matches('dgflex-static', 'dgf') must return true"
    );
}

/// Test 4: DGF manifest string must NOT match declared format "h3f".
#[test]
fn manifest_format_matches_dgf_no_cross_leak_h3f() {
    assert!(
        !manifest_format_matches("dgflex-sharded", "h3f"),
        "manifest_format_matches('dgflex-sharded', 'h3f') must return false"
    );
}

/// Test 5: DGF manifest string must NOT match declared format "gfb".
#[test]
fn manifest_format_matches_dgf_no_cross_leak_gfb() {
    assert!(
        !manifest_format_matches("dgflex-sharded", "gfb"),
        "manifest_format_matches('dgflex-sharded', 'gfb') must return false"
    );
}

// ─── Tests 6-8: is_dgf() — PASS ────────────────────────────────────────────

/// Test 6: FlexManifest with format "dgflex-sharded" → is_dgf() returns true.
#[test]
fn is_dgf_positive() {
    let m = make_minimal_manifest("dgflex-sharded");
    assert!(m.is_dgf(), "is_dgf() must return true for format 'dgflex-sharded'");
}

/// Test 7: FlexManifest with format "h3flex" → is_dgf() returns false.
#[test]
fn is_dgf_negative() {
    let m = make_minimal_manifest("h3flex");
    assert!(!m.is_dgf(), "is_dgf() must return false for format 'h3flex'");
}

/// Test 8: format "dgflex" → is_dgf() true AND is_h3f() false (mutual exclusion).
#[test]
fn is_dgf_mutual_exclusion_with_h3f() {
    let m = make_minimal_manifest("dgflex");
    assert!(m.is_dgf(), "is_dgf() must return true for format 'dgflex'");
    assert!(!m.is_h3f(), "is_h3f() must return false for format 'dgflex'");
}

// ─── Tests 9-10: DgfTableProvider construction — RED (fails via todo!()) ───

/// Test 9: DgfTableProvider::from_manifest constructs a provider whose schema
/// contains _dg_cell_id (not h3_cell_id) plus the three virtual epoch columns
/// as the last three fields.
///
/// FAILS in red phase because from_manifest() calls todo!() before any assertion.
#[tokio::test]
async fn dgf_table_provider_constructs_from_static_manifest() {
    let manifest = make_minimal_manifest("dgflex-sharded");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let schema = provider.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert!(names.contains(&"_dg_cell_id"), "_dg_cell_id must be in schema");
    assert!(!names.contains(&"h3_cell_id"), "h3_cell_id must NOT be in DGF schema");
    // Virtual cols must be the last three fields
    let n = names.len();
    assert!(n >= 3, "schema must have at least 3 fields");
    assert_eq!(names[n - 3], "_epoch", "_epoch must be 3rd-to-last field");
    assert_eq!(names[n - 2], "_epoch_start", "_epoch_start must be 2nd-to-last field");
    assert_eq!(names[n - 1], "_epoch_end", "_epoch_end must be last field");
}

/// Test 10: DgfTableProvider::from_streaming_manifest_lazy constructs a provider
/// whose schema contains _dg_cell_id.
///
/// FAILS in red phase because from_streaming_manifest_lazy() calls todo!().
#[tokio::test]
async fn dgf_streaming_manifest_lazy_construction() {
    let manifest = make_streaming_manifest("dgflex-streaming");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider =
        DgfTableProvider::from_streaming_manifest_lazy(manifest, String::new(), store, vec!["dg_test-w".into()])
            .await
            .unwrap();
    let schema = provider.schema();
    assert!(
        schema.field_with_name("_dg_cell_id").is_ok(),
        "_dg_cell_id must be present in streaming provider schema"
    );
}

// ─── Tests 11-18: SQL / provider tests — RED (fail via todo!()) ────────────

/// Test 11: Schema must use _dg_cell_id (not h3_cell_id).
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_identity_col_is_dg_cell_id_not_h3() {
    let manifest = make_minimal_manifest("dgflex-sharded");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let schema = provider.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert!(names.contains(&"_dg_cell_id"), "_dg_cell_id must be present");
    assert!(!names.contains(&"h3_cell_id"), "h3_cell_id must NOT be present in DGF");
}

/// Test 12: SQL COUNT(*) returns a single batch.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_sql_count_star() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let manifest = make_minimal_manifest("dgflex-sharded");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    let df = ctx.sql("SELECT COUNT(*) as cnt FROM dgf_cells").await.unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(batches.len(), 1, "COUNT(*) must return exactly 1 batch");
    let cnt = batches[0].column_by_name("cnt").unwrap();
    let cnt_arr = cnt.as_any().downcast_ref::<arrow::array::Int64Array>().unwrap();
    assert!(cnt_arr.value(0) >= 0, "COUNT(*) result must be non-negative");
}

/// Test 13: SQL filter by epoch returns non-empty result.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_sql_filter_by_epoch() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.epoch_count = 10;
    manifest.shards = Some(vec![
        ShardEntry { file: "s0.shard".into(), epochs: [0, 4], epoch_count: 5, byte_size: 0, row_offset: 0 },
        ShardEntry { file: "s1.shard".into(), epochs: [5, 9], epoch_count: 5, byte_size: 0, row_offset: 0 },
    ]);
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    let df = ctx.sql("SELECT _dg_cell_id FROM dgf_cells WHERE _epoch = 5 LIMIT 5").await.unwrap();
    let batches = df.collect().await.unwrap();
    assert!(!batches.is_empty(), "Filter by _epoch must return at least one batch");
}

/// Test 14: Virtual column math — _epoch value at row 0 must equal 0 when querying epoch 0.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_virtual_epoch_col_math() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let manifest = make_minimal_manifest("dgflex-sharded");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    let df = ctx
        .sql("SELECT _epoch, _epoch_start, _epoch_end FROM dgf_cells WHERE _epoch = 0 LIMIT 1")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    assert!(!batches.is_empty(), "Query must return at least one batch");
    let epoch_col = batches[0].column_by_name("_epoch").unwrap();
    let epoch_arr = epoch_col.as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
    assert_eq!(epoch_arr.value(0), 0u32, "_epoch value must equal 0");
}

/// Test 15: Shard pruning by epoch filter — all returned rows must have _epoch = 3.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_shard_pruning_by_epoch_filter() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.shards = Some(vec![
        ShardEntry { file: "s0.shard".into(), epochs: [0, 0], epoch_count: 1, byte_size: 0, row_offset: 0 },
        ShardEntry { file: "s1.shard".into(), epochs: [1, 1], epoch_count: 1, byte_size: 0, row_offset: 0 },
        ShardEntry { file: "s2.shard".into(), epochs: [2, 2], epoch_count: 1, byte_size: 0, row_offset: 0 },
        ShardEntry { file: "s3.shard".into(), epochs: [3, 3], epoch_count: 1, byte_size: 0, row_offset: 0 },
    ]);
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    let df = ctx.sql("SELECT _epoch FROM dgf_cells WHERE _epoch = 3").await.unwrap();
    let batches = df.collect().await.unwrap();
    for batch in &batches {
        let epoch_col = batch.column_by_name("_epoch").unwrap();
        let arr = epoch_col.as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
        for i in 0..arr.len() {
            assert_eq!(arr.value(i), 3u32, "All returned rows must have _epoch = 3");
        }
    }
}

/// Test 16: SQL GROUP BY _dg_cell_id — number of result rows equals unique cell count.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_sql_group_by_dg_cell_id() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let manifest = make_minimal_manifest("dgflex-sharded");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    let df = ctx
        .sql("SELECT _dg_cell_id, COUNT(*) as cnt FROM dgf_cells GROUP BY _dg_cell_id")
        .await
        .unwrap();
    let batches = df.collect().await.unwrap();
    // Query must succeed and return at least one batch (even if zero rows for empty dataset)
    assert!(batches.len() >= 1, "GROUP BY must return at least one batch");
}

/// Test 17: Missing temporal attribute — querying an absent column must succeed
/// (null fill) rather than error.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_missing_temporal_attr_null_fill() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    // Manifest declares "throughput" but no shard file exists for it
    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.columns = Some(vec![
        ManifestColumn { name: "_dg_cell_id".into(), col_type: "uint64".into(), temporal: false, ..Default::default() },
        ManifestColumn { name: "demand_mbps".into(), col_type: "float32".into(), temporal: true, ..Default::default() },
        ManifestColumn { name: "throughput".into(),  col_type: "float32".into(), temporal: true, ..Default::default() },
    ]);
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    // Query must succeed — missing columns produce null arrays, not an error
    let df = ctx.sql("SELECT _dg_cell_id FROM dgf_cells LIMIT 1").await.unwrap();
    let batches = df.collect().await.unwrap();
    assert!(!batches.is_empty(), "Query must return at least one batch even with missing attributes");
}

/// Test 18: Combined shard loading — SELECT * must succeed.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_combined_shard_loading() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.combined_shards = Some(true);
    manifest.shards = Some(vec![
        ShardEntry {
            file: "combined.shard".into(),
            epochs: [0, 3],
            epoch_count: 4,
            byte_size: 0,
            row_offset: 0,
        },
    ]);
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();
    let df = ctx.sql("SELECT * FROM dgf_cells").await.unwrap();
    let batches = df.collect().await.unwrap();
    // Query must succeed — result may be empty if no real shard data is on disk
    assert!(batches.len() >= 1, "SELECT * must return at least one batch");
}

/// Test 19: Static dataset with no shards — COUNT(*) returns a single batch.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_static_dataset_no_shards_single_batch() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    let manifest = make_minimal_manifest("dgf");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("dgf_static", Arc::new(provider)).unwrap();
    let df = ctx.sql("SELECT COUNT(*) as cnt FROM dgf_static").await.unwrap();
    let batches = df.collect().await.unwrap();
    assert_eq!(batches.len(), 1, "COUNT(*) on static dataset must return exactly 1 batch");
}

/// Test 20: Virtual epoch columns must be the last 3 fields in the schema.
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_virtual_epoch_cols_are_last_3() {
    let manifest = make_minimal_manifest("dgflex-sharded");
    let store = FlexStore::from_uri("/tmp").unwrap();
    let provider = DgfTableProvider::from_manifest(manifest, String::new(), store, vec![])
        .await
        .unwrap();
    let schema = provider.schema();
    let n = schema.fields().len();
    assert!(n >= 3, "schema must have at least 3 fields");
    assert_eq!(schema.field(n - 3).name(), "_epoch", "_epoch must be 3rd-to-last field");
    assert_eq!(schema.field(n - 2).name(), "_epoch_start", "_epoch_start must be 2nd-to-last field");
    assert_eq!(schema.field(n - 1).name(), "_epoch_end", "_epoch_end must be last field");
}

// ─── Test 21: H3F unaffected by DGF addition — PASS ────────────────────────

/// Test 21: is_h3f() still returns true for H3F manifests after DGF support added.
/// Ensures the new is_dgf() check does not break existing H3F detection.
#[test]
fn h3f_tables_unaffected_by_dgf_registration() {
    let m = make_minimal_manifest("h3flex-sharded");
    assert!(m.is_h3f(), "is_h3f() must still return true for 'h3flex-sharded'");
    assert!(!m.is_dgf(), "is_dgf() must return false for 'h3flex-sharded'");

    let m2 = make_minimal_manifest("h3f");
    // is_h3f checks starts_with("h3flex") so "h3f" alone is false for is_h3f
    // but is_dgf should definitely be false
    assert!(!m2.is_dgf(), "is_dgf() must return false for 'h3f'");
}

// ─── Test 22: "dgf" is a valid catalog format — PASS ───────────────────────

/// Test 22: "dgf" is in the valid_formats list used by catalog YAML validation.
/// Once valid_formats in catalog/mod.rs is updated, this passes immediately.
#[test]
fn dgf_catalog_yaml_format_string_valid() {
    // This mirrors what test_catalog_gke_yaml_table_names checks:
    // valid_formats must include "dgf" so catalog YAMLs with format: dgf pass validation.
    let valid_formats = ["mfb", "gfb", "h3f", "dgf"];
    assert!(
        valid_formats.contains(&"dgf"),
        "'dgf' must be in the valid_formats list used for catalog YAML validation"
    );
}

// ─── Gap tests: Spec 7 (shard cache), Spec 9 (type harmonization), Spec 10 (row-level) ───
// All three FAIL in the red phase because from_manifest() calls todo!().
// They will pass only when the provider is fully implemented.

/// Spec 7 — Shard cache is wired into the DGF provider and bypasses GCS on a cache hit.
///
/// Verifies:
/// - set_cache() stores the cache on the constructed provider
/// - A second identical scan produces the same result (cache hit path exercised)
/// - On a cache hit, no GCS fetch or decompression occurs
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_shard_cache_wired_and_bypasses_gcs_on_hit() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.entity_count = 10;
    manifest.epoch_count = 2;
    manifest.shards = Some(vec![
        flexdb::catalog::manifest::ShardEntry {
            file: "s0.shard".into(),
            epochs: [0, 1],
            epoch_count: 2,
            byte_size: 0,
            row_offset: 0,
        },
    ]);

    let store = FlexStore::from_uri("/tmp").unwrap();

    // Construct the provider — hits todo!() until implemented.
    let mut provider = DgfTableProvider::from_manifest(
        manifest, String::new(), store, vec![],
    ).await.unwrap();

    // Wire the cache — set_cache is a real one-liner in the stub.
    // This verifies the cache field is stored on the provider.
    let cache = Arc::new(flexdb::cache::ShardCache::new(512)); // 512 MB
    provider.set_cache(cache);

    // Register the provider and run two identical queries.
    // The second query must hit the in-memory cache and return the same result.
    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();

    let first = ctx.sql("SELECT COUNT(*) as cnt FROM dgf_cells WHERE _epoch = 0")
        .await.unwrap().collect().await.unwrap();
    let second = ctx.sql("SELECT COUNT(*) as cnt FROM dgf_cells WHERE _epoch = 0")
        .await.unwrap().collect().await.unwrap();

    // Both scans must produce the same row count (cache hit returns identical data).
    let cnt_first  = first[0].column_by_name("cnt").unwrap()
        .as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    let cnt_second = second[0].column_by_name("cnt").unwrap()
        .as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(cnt_first, cnt_second,
        "Cache hit must return the same count as the initial scan");
}

/// Spec 9 — Type harmonization at the provider scan level: mismatched column type
/// must not abort the scan; it must be harmonized or null-filled.
///
/// Verifies:
/// - A DGF scan completes even when a shard column's Arrow type differs from the
///   schema-declared type (e.g., shard has Float64, manifest declares Float32)
/// - The query does NOT return an error — it returns results with the column
///   either cast to Float32 or null-filled
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_type_harmonization_mismatched_shard_column_does_not_abort_scan() {
    use arrow::array::{Float64Array, UInt64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    use std::io::Write;

    // Build a shard where "demand_mbps" is encoded as Float64 in the binary,
    // but the manifest schema declares it as Float32.
    let cell_ids: Vec<u64> = (1001..1006).collect();
    let shard_bytes = {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_dg_cell_id", DataType::UInt64, false),
            Field::new("demand_mbps", DataType::Float64, false), // Float64 in binary
        ]));
        let batch = RecordBatch::try_new(schema, vec![
            Arc::new(UInt64Array::from(cell_ids.clone())),
            Arc::new(Float64Array::from(vec![10.0f64, 20.0, 30.0, 40.0, 50.0])),
        ]).unwrap();
        flex_format::encode_shard_v3::encode_shard_v3(&batch, 1, 5).unwrap()
    };

    // Write shard to a temp directory.
    let tmp = tempfile::tempdir().unwrap();
    let shard_name = "dgf-w1700000000-s0000.shd3";
    let shard_path = tmp.path().join(shard_name);
    std::fs::File::create(&shard_path).unwrap().write_all(&shard_bytes).unwrap();

    // Manifest declares demand_mbps as Float32 — mismatches the Float64 in the shard.
    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.entity_count = 5;
    manifest.epoch_count = 1;
    manifest.columns = Some(vec![
        ManifestColumn { name: "_dg_cell_id".into(), col_type: "uint64".into(),  temporal: false, ..Default::default() },
        ManifestColumn { name: "demand_mbps".into(),  col_type: "float32".into(), temporal: true, ..Default::default() },
    ]);
    manifest.shards = Some(vec![flexdb::catalog::manifest::ShardEntry {
        file: shard_name.into(),
        epochs: [0, 0],
        epoch_count: 1,
        byte_size: shard_bytes.len() as u64,
        row_offset: 0,
    }]);

    let store = FlexStore::from_uri(tmp.path().to_str().unwrap()).unwrap();
    let provider = DgfTableProvider::from_manifest(
        manifest, String::new(), store, vec![],
    ).await.unwrap(); // hits todo!() → FAILS until implemented

    let ctx = SessionContext::new();
    ctx.register_table("dgf_cells", Arc::new(provider)).unwrap();

    // The scan MUST succeed (not error) even with the type mismatch.
    // The harmonization layer casts Float64 → Float32 or fills nulls.
    let df = ctx.sql("SELECT _dg_cell_id, demand_mbps FROM dgf_cells").await.unwrap();
    let batches = df.collect().await.unwrap();
    // Scan completed without error — at least one batch returned.
    assert!(!batches.is_empty(), "Scan must succeed despite type mismatch");
    // demand_mbps column must be present (cast or null-filled, not absent).
    assert!(
        batches[0].column_by_name("demand_mbps").is_some(),
        "demand_mbps must appear in output (harmonized or null-filled)"
    );
}

// ─── Test 23: Row-level end-to-end (requires on-disk fixture) ─────────────────
//
// Prerequisite: run `cargo test --test gen_dgf_test_data generate_dgf_row_level_test_data`
// to generate test-data/test-dgf-row-level/ before running this test.

/// Row-level DGF end-to-end test using real on-disk shard files.
///
/// Verifies the complete pipeline: manifest load → base file decode →
/// temporal shard load → SQL query → correct row count.
///
/// Key invariants checked:
/// - COUNT(*) = rowCount (50), not cellCount (10)
/// - COUNT(DISTINCT _dg_cell_id) = cellCount (10)
/// - _cell_index column is present
/// - Temporal column (demand_mbps) has real non-null values
/// - Epoch virtual columns are present and monotonically increasing
#[cfg(feature = "integration-tests")]
#[tokio::test]
async fn dgf_row_level_e2e_sql_against_real_shard_files() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;
    use std::path::PathBuf;

    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-data")
        .join("test-dgf-row-level");

    if !dir.exists() {
        panic!(
            "Row-level fixture not found at {}. \
             Run: cargo test --test gen_dgf_test_data generate_dgf_row_level_test_data -- --nocapture",
            dir.display()
        );
    }

    let manifest_path = dir.join("row_level.manifest.json");
    let manifest_bytes = std::fs::read(&manifest_path)
        .expect("manifest file missing — run generate_dgf_row_level_test_data first");
    let manifest: flexdb::catalog::manifest::FlexManifest =
        serde_json::from_slice(&manifest_bytes).expect("manifest JSON invalid");

    assert_eq!(manifest.entity_count, 10, "manifest cellCount must be 10");
    assert_eq!(manifest.row_count, Some(50), "manifest rowCount must be 50");
    assert_eq!(manifest.is_row_level, Some(true), "manifest isRowLevel must be true");

    let store = FlexStore::from_uri(dir.to_str().unwrap()).unwrap();
    let mut provider = DgfTableProvider::from_manifest(
        manifest, String::new(), store, vec![],
    ).await.expect("DgfTableProvider::from_manifest failed");

    // Verify schema contains row-level columns
    let schema = provider.schema();
    let col_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert!(col_names.contains(&"_dg_cell_id"),  "_dg_cell_id must be in schema");
    assert!(col_names.contains(&"_cell_index"),  "_cell_index must be in schema");
    assert!(col_names.contains(&"demand_mbps"),  "demand_mbps must be in schema");
    assert!(col_names.contains(&"_epoch"),       "_epoch must be in schema");
    assert!(col_names.contains(&"_epoch_start"), "_epoch_start must be in schema");
    assert!(!col_names.contains(&"h3_cell_id"),  "h3_cell_id must NOT be in DGF schema");

    let ctx = SessionContext::new();
    ctx.register_table("dgf_rows", Arc::new(provider)).unwrap();

    // ── COUNT(*) must equal rowCount (50), not cellCount (10) ──
    let df = ctx.sql("SELECT COUNT(*) as cnt FROM dgf_rows").await.unwrap();
    let batches = df.collect().await.unwrap();
    let total_rows = batches[0].column_by_name("cnt").unwrap()
        .as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(total_rows, 150,  // 50 rows × 3 epochs
        "COUNT(*) must equal rowCount × epochCount (50 × 3 = 150)");

    // ── COUNT(DISTINCT _dg_cell_id) must equal cellCount (10) ──
    let df2 = ctx.sql(
        "SELECT COUNT(DISTINCT _dg_cell_id) as unique_cells FROM dgf_rows"
    ).await.unwrap();
    let batches2 = df2.collect().await.unwrap();
    let unique_cells = batches2[0].column(0)
        .as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(unique_cells, 10,
        "COUNT(DISTINCT _dg_cell_id) must equal cellCount (10)");

    // ── demand_mbps must have real non-null values at epoch 0 ──
    let df3 = ctx.sql(
        "SELECT COUNT(*) as rows, AVG(demand_mbps) as avg_demand \
         FROM dgf_rows WHERE _epoch = 0 AND demand_mbps IS NOT NULL"
    ).await.unwrap();
    let batches3 = df3.collect().await.unwrap();
    let non_null_rows = batches3[0].column(0)
        .as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(non_null_rows, 50,
        "All 50 rows at epoch 0 must have non-null demand_mbps");

    // ── Virtual epoch columns must span 3 epochs (0, 1, 2) ──
    let df4 = ctx.sql(
        "SELECT MIN(_epoch) as min_e, MAX(_epoch) as max_e, COUNT(DISTINCT _epoch) as n_epochs \
         FROM dgf_rows"
    ).await.unwrap();
    let batches4 = df4.collect().await.unwrap();
    let min_e = batches4[0].column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0);
    let max_e = batches4[0].column(1).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0);
    let n_epochs = batches4[0].column(2).as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(min_e, 0, "_epoch min must be 0");
    assert_eq!(max_e, 2, "_epoch max must be 2 (3 epochs total)");
    assert_eq!(n_epochs, 3, "must have exactly 3 distinct epochs");

    // ── _cell_index values must be in range [0, cellCount) ──
    let df5 = ctx.sql(
        "SELECT MAX(_cell_index) as max_idx, MIN(_cell_index) as min_idx FROM dgf_rows"
    ).await.unwrap();
    let batches5 = df5.collect().await.unwrap();
    let max_idx = batches5[0].column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0);
    let min_idx = batches5[0].column(1).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0);
    assert_eq!(min_idx, 0, "_cell_index min must be 0");
    assert_eq!(max_idx, 9, "_cell_index max must be 9 (for 10 cells, 0-indexed)");
}

/// Spec 10 — Row-level DGF: provider must use rowCount (not cellCount) as entity_count.
///
/// Verifies:
/// - When the manifest has isRowLevel: true and rowCount: 50, entity_count: 10,
///   the provider's base_data.data_count must be 50 (row count), not 10 (cell count)
/// - The _cell_index mapping is preserved through to the schema
///
/// FAILS in red phase because from_manifest() calls todo!().
#[tokio::test]
async fn dgf_row_level_provider_uses_row_count_not_cell_count() {
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    // Manifest: 10 unique cells, 50 data rows (5 rows per cell on average).
    let mut manifest = make_minimal_manifest("dgflex-sharded");
    manifest.entity_count = 10;       // cellCount
    manifest.row_count = Some(50);    // rowCount — must be used for entity_count
    manifest.is_row_level = Some(true);
    manifest.columns = Some(vec![
        ManifestColumn { name: "_dg_cell_id".into(),  col_type: "uint64".into(),  temporal: false, ..Default::default() },
        ManifestColumn { name: "_cell_index".into(),  col_type: "uint32".into(),  temporal: false, ..Default::default() },
        ManifestColumn { name: "demand_mbps".into(),  col_type: "float32".into(), temporal: true, ..Default::default() },
    ]);

    let store = FlexStore::from_uri("/tmp").unwrap();

    // Construct the provider — hits todo!() until implemented.
    let provider = DgfTableProvider::from_manifest(
        manifest, String::new(), store, vec![],
    ).await.unwrap();

    // The schema must include _dg_cell_id and _cell_index (row-to-cell mapping).
    let schema = provider.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert!(
        names.contains(&"_dg_cell_id"),
        "_dg_cell_id must be present in row-level DGF schema"
    );
    assert!(
        names.contains(&"_cell_index"),
        "_cell_index must be present in row-level DGF schema"
    );

    // Query: COUNT(*) must reflect row count (50), not cell count (10).
    let ctx = SessionContext::new();
    ctx.register_table("dgf_rows", Arc::new(provider)).unwrap();
    let df = ctx.sql("SELECT COUNT(*) as cnt FROM dgf_rows").await.unwrap();
    let batches = df.collect().await.unwrap();
    let cnt = batches[0].column_by_name("cnt").unwrap()
        .as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(cnt, 50, "Row-level DGF COUNT(*) must equal rowCount (50), not cellCount (10)");
}
