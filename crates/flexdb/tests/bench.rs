#![cfg(feature = "integration-tests")]
//! FlexDB Integration Test & Benchmark Suite
//!
//! Tests cache behavior, epoch pruning, and query performance against local sim data.
//!
//! Run with:
//!   cargo test --test bench --features integration-tests -- --nocapture
//!
//! Requires the local sim data at ../../public/data/mobile-demand-sim/

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use arrow::array::*;
use datafusion::prelude::*;
use tokio::sync::RwLock;

use flexdb::cache::ShardCache;
use flexdb::catalog::FlexCatalog;
use flexdb::catalog::dataset_config;

// ─── Test infrastructure ───

/// Boot a FlexDB SessionContext from the local catalog.yaml.
async fn boot_session() -> (
    Arc<RwLock<SessionContext>>,
    Arc<FlexCatalog>,
    Arc<ShardCache>,
) {
    let catalog_path = std::path::Path::new("catalogs/catalog.yaml");
    assert!(catalog_path.exists(), "catalogs/catalog.yaml not found — run from flexdb/");

    let base_dir = catalog_path.parent().unwrap_or_else(|| std::path::Path::new("."));
    let config = dataset_config::load_catalog_config(catalog_path.to_str().unwrap())
        .await
        .expect("Failed to load catalog config");
    let catalog = Arc::new(FlexCatalog::from_yaml(&config, base_dir).await
        .expect("Failed to build catalog"));

    let ctx = SessionContext::new();
    flexdb::spatial::register_spatial_udfs(&ctx);
    let ctx = Arc::new(RwLock::new(ctx));

    let cache = Arc::new(ShardCache::new(256)); // 256MB for tests

    for (name, entry) in &catalog.tables {
        let result: Result<Arc<dyn datafusion::datasource::TableProvider>, _> = if entry.manifest.is_streaming() {
            if entry.manifest.is_gfb() {
                use flexdb::provider::gfb_provider::GfbTableProvider;
                GfbTableProvider::from_manifest(
                    entry.manifest.clone(), entry.data_dir.clone(),
                    entry.store.clone(), entry.file_prefixes.clone(),
                ).await.map(|mut p| { p.set_cache(cache.clone()); Arc::new(p) as _ })
            } else {
                use flexdb::provider::mfb_provider::MfbTableProvider;
                MfbTableProvider::from_streaming_manifest_lazy(
                    entry.manifest.clone(), entry.data_dir.clone(),
                    entry.store.clone(), entry.file_prefixes.clone(),
                ).await.map(|mut p| { p.set_cache(cache.clone()); Arc::new(p) as _ })
            }
        } else if entry.manifest.is_mfb() {
            use flexdb::provider::mfb_provider::MfbTableProvider;
            MfbTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(),
                entry.store.clone(), vec![],
            ).await.map(|mut p| { p.set_cache(cache.clone()); Arc::new(p) as _ })
        } else if entry.manifest.is_h3f() {
            use flexdb::provider::h3f_provider::H3fTableProvider;
            H3fTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(),
                entry.store.clone(), vec![],
            ).await.map(|mut p| { p.set_cache(cache.clone()); Arc::new(p) as _ })
        } else if entry.manifest.is_gfb() {
            use flexdb::provider::gfb_provider::GfbTableProvider;
            GfbTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(),
                entry.store.clone(), vec![],
            ).await.map(|mut p| { p.set_cache(cache.clone()); Arc::new(p) as _ })
        } else {
            continue;
        };

        match result {
            Ok(provider) => {
                let ctx_guard = ctx.write().await;
                ctx_guard.register_table(name.as_str(), provider).ok();
            }
            Err(e) => panic!("Failed to load provider for table '{}': {:?}", name, e),
        }
    }

    (ctx, catalog, cache)
}

/// Execute a SQL query and return (row_count, elapsed_ms).
async fn timed_query(ctx: &SessionContext, sql: &str) -> (usize, f64) {
    let t0 = Instant::now();
    let df = ctx.sql(sql).await.expect(&format!("Query planning failed: {}", sql));
    let batches = df.collect().await.expect(&format!("Query execution failed: {}", sql));
    let elapsed = t0.elapsed().as_secs_f64() * 1000.0;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    (rows, elapsed)
}

/// Execute a COUNT(*) query and extract the scalar count value.
async fn count_query(ctx: &SessionContext, sql: &str) -> (i64, f64) {
    let t0 = Instant::now();
    let df = ctx.sql(sql).await.expect(&format!("Query planning failed: {}", sql));
    let batches = df.collect().await.expect(&format!("Query execution failed: {}", sql));
    let elapsed = t0.elapsed().as_secs_f64() * 1000.0;

    let count = if let Some(batch) = batches.first() {
        let col = batch.column(0);
        if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
            arr.value(0)
        } else if let Some(arr) = col.as_any().downcast_ref::<UInt64Array>() {
            arr.value(0) as i64
        } else {
            panic!("COUNT(*) returned unexpected type: {:?}", col.data_type());
        }
    } else {
        0
    };
    (count, elapsed)
}

// ─── Cache Verification Tests ───

#[tokio::test(flavor = "multi_thread")]
async fn test_cache_cold_then_warm() {
    let (ctx, _catalog, cache) = boot_session().await;
    let ctx = ctx.read().await;

    let sql = "SELECT COUNT(*) FROM demand_metrics WHERE _epoch = 100";

    // Cold query
    let misses_before = cache.misses.load(Ordering::Relaxed);
    let (count1, cold_ms) = count_query(&ctx, sql).await;
    let cold_misses = cache.misses.load(Ordering::Relaxed) - misses_before;
    assert!(cold_misses > 0, "Cold query should have cache misses");
    println!("COLD: count={}, {:.1}ms, {} misses", count1, cold_ms, cold_misses);

    // Warm query
    let hits_before = cache.hits.load(Ordering::Relaxed);
    let (count2, warm_ms) = count_query(&ctx, sql).await;
    let warm_hits = cache.hits.load(Ordering::Relaxed) - hits_before;

    assert_eq!(count1, count2, "Warm query should return same count");
    assert!(warm_hits > 0, "Warm query should have cache hits");
    println!("WARM: count={}, {:.1}ms, {} hits", count2, warm_ms, warm_hits);
    println!("Speedup: {:.1}x", cold_ms / warm_ms.max(0.1));
    println!("Cache: {} entries, {:.1}MB", cache.entry_count(), cache.size_bytes() as f64 / 1_048_576.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cache_same_shard_sharing() {
    let (ctx, _catalog, cache) = boot_session().await;
    let ctx = ctx.read().await;

    // Query epoch 50 (shard e0000-e0059)
    let _ = count_query(&ctx, "SELECT COUNT(*) FROM demand_metrics WHERE _epoch = 50").await;
    let misses1 = cache.misses.load(Ordering::Relaxed);

    // Query epoch 55 (same shard!) — should be cache HIT
    let hits_before = cache.hits.load(Ordering::Relaxed);
    let _ = count_query(&ctx, "SELECT COUNT(*) FROM demand_metrics WHERE _epoch = 55").await;
    let hits_after = cache.hits.load(Ordering::Relaxed);
    let new_misses = cache.misses.load(Ordering::Relaxed) - misses1;

    println!("Same-shard: {} new hits, {} new misses", hits_after - hits_before, new_misses);
    assert!(hits_after > hits_before, "Querying same shard should hit cache");
}

// ─── Epoch Pruning Tests ───

#[tokio::test(flavor = "multi_thread")]
async fn test_epoch_pruning_reduces_data() {
    let (ctx, _catalog, _cache) = boot_session().await;
    let ctx = ctx.read().await;

    let (count_single, ms_single) = count_query(
        &ctx, "SELECT COUNT(*) FROM demand_metrics WHERE _epoch = 500"
    ).await;
    let (count_full, ms_full) = count_query(
        &ctx, "SELECT COUNT(*) FROM demand_metrics"
    ).await;

    println!("Single epoch: count={}, {:.1}ms", count_single, ms_single);
    println!("Full scan:    count={}, {:.1}ms", count_full, ms_full);
    assert!(count_single < count_full, "Epoch filter should reduce count: {} vs {}", count_single, count_full);
    println!("Pruning speedup: {:.1}x", ms_full / ms_single.max(0.1));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_epoch_range_pruning() {
    let (ctx, _catalog, _cache) = boot_session().await;
    let ctx = ctx.read().await;

    let (count_10, ms_10) = count_query(
        &ctx, "SELECT COUNT(*) FROM demand_metrics WHERE _epoch BETWEEN 100 AND 109"
    ).await;
    let (count_60, ms_60) = count_query(
        &ctx, "SELECT COUNT(*) FROM demand_metrics WHERE _epoch BETWEEN 100 AND 159"
    ).await;

    println!("10-epoch: count={}, {:.1}ms", count_10, ms_10);
    println!("60-epoch: count={}, {:.1}ms", count_60, ms_60);
    assert!(count_60 > count_10, "Wider epoch range should return more data: {} vs {}", count_60, count_10);
}

// ─── Cross-Format Tests ───

#[tokio::test(flavor = "multi_thread")]
async fn test_gfb_with_cache() {
    let (ctx, _catalog, cache) = boot_session().await;
    let ctx = ctx.read().await;

    let sql = "SELECT airline, COUNT(*) AS flights \
               FROM aircraft_tracks WHERE _epoch = 100 AND demand_mbps > 0 \
               GROUP BY airline ORDER BY flights DESC LIMIT 5";

    let (rows, ms) = timed_query(&ctx, sql).await;
    println!("GFB cold: {} rows, {:.1}ms", rows, ms);
    assert!(rows > 0, "Should return airline aggregation rows");

    let hits_before = cache.hits.load(Ordering::Relaxed);
    let (_, warm_ms) = timed_query(&ctx, sql).await;
    let warm_hits = cache.hits.load(Ordering::Relaxed) - hits_before;
    println!("GFB warm: {:.1}ms, {} hits", warm_ms, warm_hits);
    assert!(warm_hits > 0, "GFB warm query should have cache hits");
}

#[tokio::test(flavor = "multi_thread")]
async fn test_h3f_query() {
    let (ctx, _catalog, _cache) = boot_session().await;
    let ctx = ctx.read().await;

    // Test H3F temporal attribute filtering — validates combined-shard decode
    let (count, ms) = count_query(
        &ctx,
        "SELECT COUNT(*) FROM demand_metrics WHERE _epoch = 500 AND demand_mbps > 0"
    ).await;
    println!("H3F: count={}, {:.1}ms", count, ms);
    assert!(count > 0, "Should return non-zero H3F cell count with demand_mbps > 0");
}

// ─── Performance Benchmark ───

#[tokio::test(flavor = "multi_thread")]
async fn benchmark_cold_vs_warm() {
    let (ctx, _catalog, cache) = boot_session().await;
    let ctx = ctx.read().await;

    let queries = vec![
        ("GFB single epoch",   "SELECT COUNT(*) FROM aircraft_tracks WHERE _epoch = 100"),
        ("GFB 10-epoch",       "SELECT COUNT(*) FROM aircraft_tracks WHERE _epoch BETWEEN 100 AND 109"),
        ("H3F single epoch",   "SELECT COUNT(*) FROM demand_metrics WHERE _epoch = 500"),
        ("H3F 60-epoch",       "SELECT COUNT(*) FROM demand_metrics WHERE _epoch BETWEEN 720 AND 779"),
    ];

    println!("\n╔═══════════════════════════════════════════════════════════╗");
    println!("║         FlexDB Cold vs Warm Benchmark                    ║");
    println!("╠════════════════════╦══════════╦══════════╦═══════════════╣");
    println!("║ Query              ║ Cold(ms) ║ Warm(ms) ║ Speedup       ║");
    println!("╠════════════════════╬══════════╬══════════╬═══════════════╣");

    for (name, sql) in &queries {
        let (_, cold_ms) = count_query(&ctx, sql).await;
        let (_, warm_ms) = count_query(&ctx, sql).await;
        let speedup = cold_ms / warm_ms.max(0.1);
        println!("║ {:<18} ║ {:>7.1} ║ {:>7.1} ║ {:>10.1}x   ║", name, cold_ms, warm_ms, speedup);
    }

    println!("╚════════════════════╩══════════╩══════════╩═══════════════╝");
    println!("\nCache: hits={} misses={} entries={} size={:.1}MB",
        cache.hits.load(Ordering::Relaxed),
        cache.misses.load(Ordering::Relaxed),
        cache.entry_count(),
        cache.size_bytes() as f64 / 1_048_576.0,
    );
}

