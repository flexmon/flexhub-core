#![cfg(feature = "integration-tests")]
//! View registration tests
//!
//! Run with: cargo test --test view_registration_test -- --nocapture

use std::sync::Arc;
use std::path::Path;
use datafusion::prelude::*;

use flexdb::catalog::FlexCatalog;
use flexdb::cache::ShardCache;
use flexdb::autotune::AutoTuneConfig;

/// Load test catalog with views and return (catalog, session context)
async fn setup() -> (Arc<FlexCatalog>, Arc<tokio::sync::RwLock<SessionContext>>) {
    let catalog_path = Path::new("tests/fixtures/test_view_catalog.yaml");
    assert!(
        catalog_path.exists(),
        "tests/fixtures/test_view_catalog.yaml not found — run from flexdb/"
    );

    let shard_cache = Arc::new(ShardCache::new(64));
    let tune = AutoTuneConfig::detect();

    let (catalog, ctx, _config) = flexdb::build_catalog_and_session(
        catalog_path.to_str().unwrap(),
        shard_cache,
        &tune,
    )
    .await
    .expect("Failed to build catalog and session");

    (catalog, ctx)
}

#[tokio::test]
#[ignore]  // Run with --ignored flag
async fn test_view_registration_happy_path() {
    let (_catalog, ctx) = setup().await;

    // Query the view
    let ctx_guard = ctx.read().await;
    let df = ctx_guard
        .sql("SELECT * FROM test_view")
        .await
        .expect("Failed to query test_view");

    let batches = df.collect().await.expect("Failed to collect batches");

    // Verify we got results
    assert!(!batches.is_empty(), "Expected at least one batch from test_view");

    // Verify schema has expected columns
    let schema = batches[0].schema();
    assert!(
        schema.field_with_name("table_name").is_ok(),
        "View should have table_name column"
    );
    assert!(
        schema.field_with_name("table_type").is_ok(),
        "View should have table_type column"
    );

    println!("✓ View registered and queryable");
}
