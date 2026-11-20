//! FlexDB library — the whole server, minus the process entry point.
//!
//! With `default-features = false` (no `server` feature) only the engine-agnostic
//! SQL surface is compiled — UDFs, schema mapping, epoch pruning, manifests — which
//! is what the browser engine (`crates/flexdb-wasm`) builds against.
//!
//! `main.rs` is a thin binary over this crate: parse flags, build the router,
//! serve. Everything else lives here, so integration tests and downstream
//! crates that wrap FlexDB with their own UDFs or routes get exactly the types
//! the binary runs on.
//!
//! This used to be split: `main.rs` re-declared the whole module tree with its
//! own `mod catalog; mod provider; …`, which made the binary and the library
//! two separate compilations of the same files. Their `FlexCatalog` types were
//! not the same type, and `AppState`, `api` and `repl` existed only on the
//! binary side where nothing else could reach them. The startup path had also
//! drifted into two near-copies that no longer agreed. One tree now.

pub mod affinity;
#[cfg(feature = "server")]
pub mod api;
#[cfg(feature = "server")]
pub mod autotune;
#[cfg(feature = "server")]
pub mod cache;
pub mod catalog;
#[cfg(feature = "server")]
pub mod cli;
pub mod format;
pub mod logflex;
pub mod math;
pub mod metrics;
pub mod provider;
#[cfg(feature = "server")]
pub mod register;
#[cfg(feature = "server")]
pub mod repl;
#[cfg(feature = "server")]
pub mod shard_format;
pub mod spatial;
#[cfg(feature = "server")]
pub mod sql_tables;
#[cfg(feature = "server")]
pub mod storage;
pub mod udfs;

/// The ENGINE version: this workspace's `[workspace.package] version`, baked in
/// at compile time. This is the number `flexdb --version` prints.
pub const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// The PRODUCT version of the distribution this binary was packaged into, if it
/// was packaged into one.
///
/// A downstream distribution can build this crate as part of a larger workspace
/// with its own release numbering. When it does, the compiler still only ever
/// sees [`ENGINE_VERSION`] — the merged build workspace roots here, so the
/// distribution's own version is not a `CARGO_PKG_*` variable of any crate that
/// gets compiled. The image build passes it in as an environment variable
/// instead, and this is where it is read back.
///
/// `None` for a plain build of this repository, which has no product version
/// and should not invent one.
pub fn product_version() -> Option<String> {
    std::env::var("FLEXHUB_PRODUCT_VERSION")
        .ok()
        .filter(|v| !v.trim().is_empty())
}

#[cfg(feature = "server")]
use std::sync::Arc;
#[cfg(feature = "server")]
use std::sync::atomic::AtomicBool;

#[cfg(feature = "server")]
use anyhow::Result;
#[cfg(feature = "server")]
use datafusion::prelude::*;
#[cfg(feature = "server")]
use tokio::sync::{RwLock, Semaphore};

#[cfg(feature = "server")]
use crate::catalog::FlexCatalog;
#[cfg(feature = "server")]
use crate::catalog::dataset_config;

/// Shared application state — initialized once, shared across all requests.
///
/// `ctx` and `catalog` are behind RwLock to support live catalog reload
/// without restarting the server.
#[cfg(feature = "server")]
pub struct AppState {
    /// Pre-registered DataFusion session — Arc<RwLock> for background streaming table registration
    pub ctx: Arc<RwLock<SessionContext>>,
    /// Catalog metadata — RwLock for live reload
    pub catalog: RwLock<Arc<FlexCatalog>>,
    /// Path to the catalog YAML for reload
    pub catalog_path: Arc<RwLock<String>>,
    /// Files the loaded catalog references — the allow-list backing
    /// /catalog/files and /catalog/source. Rebuilt on every successful reload.
    pub catalog_files: RwLock<api::query::CatalogFiles>,
    /// Root storage backend — for /data and /list-files proxy endpoints
    pub root_store: Option<storage::FlexStore>,
    /// Shard cache — decoded shard data LRU (avoids re-reads from GCS)
    pub shard_cache: Arc<cache::ShardCache>,
    /// Concurrency limiter — prevents query oversubscription
    pub query_semaphore: Semaphore,
    /// Auto-tuned configuration (for /metrics reporting)
    pub autotune_config: autotune::AutoTuneConfig,
    /// Structured Prometheus metrics (single source of truth)
    pub metrics: metrics::FlexMetrics,
    pub ready: AtomicBool,
}

/// Register every table in the catalog into a DataFusion session.
///
/// Static tables are read and registered here. Streaming tables register
/// lazily — the provider holds manifest metadata only and does no GCS I/O
/// until a query touches it.
#[cfg(feature = "server")]
pub async fn register_all_tables(
    ctx: Arc<RwLock<SessionContext>>,
    catalog: &FlexCatalog,
    shard_cache: Arc<cache::ShardCache>,
) -> Result<usize> {
    let mut count = 0;

    for (_key, entry) in &catalog.tables {
        if entry.manifest.is_streaming() {
            let schema = entry.schema.clone();
            let bare = entry.name.clone();
            let display_name = crate::catalog::qualified_name(schema.as_deref(), &bare);
            let manifest = entry.manifest.clone();
            let data_dir = entry.data_dir.clone();
            let store = entry.store.clone();
            let file_prefixes = entry.file_prefixes.clone();
            let is_gfb = manifest.is_gfb();
            let is_h3f = manifest.is_h3f();
            let is_dgf = manifest.is_dgf();
            let cache = shard_cache.clone();

            let result: Result<Arc<dyn datafusion::datasource::TableProvider>, _> = if is_gfb {
                provider::gfb_provider::GfbTableProvider::from_manifest(manifest, data_dir, store, file_prefixes)
                    .await
                    .map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
            } else if is_h3f {
                provider::h3f_provider::H3fTableProvider::from_manifest(manifest, data_dir, store, file_prefixes)
                    .await
                    .map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
            } else if is_dgf {
                provider::dgf_provider::DgfTableProvider::from_manifest(manifest, data_dir, store, file_prefixes)
                    .await
                    .map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
            } else {
                provider::mfb_provider::MfbTableProvider::from_manifest(manifest, data_dir, store, file_prefixes)
                    .await
                    .map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
            };

            match result {
                Ok(provider) => {
                    let ctx_guard = ctx.write().await;
                    register::ensure_schema(&ctx_guard, schema.as_deref().unwrap_or("")).await;
                    match ctx_guard.register_table(register::table_ref(schema.as_deref(), &bare), provider) {
                        Ok(_) => {
                            tracing::info!(
                                "  ✓ Streaming table '{}' registered (lazy, metadata-only)",
                                display_name,
                            );
                            count += 1;
                        }
                        Err(e) => {
                            tracing::error!("  ✗ Failed to register streaming table '{}': {}", display_name, e);
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("  ✗ Failed to load streaming table '{}': {}", display_name, e);
                }
            }
            continue;
        }

        let schema = entry.schema.clone();
        let bare = entry.name.clone();
        let display_name = crate::catalog::qualified_name(schema.as_deref(), &bare);

        // Static tables register immediately
        let result: Result<Arc<dyn datafusion::datasource::TableProvider>, _> = if entry.manifest.is_mfb() {
            let cache = shard_cache.clone();
            provider::mfb_provider::MfbTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(), entry.store.clone(), Vec::new(),
            ).await.map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
        } else if entry.manifest.is_h3f() {
            let cache = shard_cache.clone();
            provider::h3f_provider::H3fTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(), entry.store.clone(), Vec::new(),
            ).await.map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
        } else if entry.manifest.is_gfb() {
            let cache = shard_cache.clone();
            provider::gfb_provider::GfbTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(), entry.store.clone(), Vec::new(),
            ).await.map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
        } else if entry.manifest.is_dgf() {
            let cache = shard_cache.clone();
            provider::dgf_provider::DgfTableProvider::from_manifest(
                entry.manifest.clone(), entry.data_dir.clone(), entry.store.clone(), Vec::new(),
            ).await.map(|mut p| { p.set_cache(cache); Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider> })
        } else {
            tracing::warn!("Skipping table '{}': unsupported format '{}'", display_name, entry.manifest.format);
            continue;
        };

        match result {
            Ok(provider) => {
                let ctx_guard = ctx.write().await;
                register::ensure_schema(&ctx_guard, schema.as_deref().unwrap_or("")).await;
                ctx_guard.register_table(register::table_ref(schema.as_deref(), &bare), provider)?;
                count += 1;
                tracing::info!("  ✓ Registered table '{}' ({})", display_name, entry.manifest.format);
            }
            Err(e) => {
                tracing::error!("  ✗ Failed to load table '{}': {}", display_name, e);
            }
        }
    }

    Ok(count)
}

/// Register all views from the catalog config into the DataFusion SessionContext.
/// Returns the number of views successfully registered.
#[cfg(feature = "server")]
pub async fn register_all_views(
    ctx: Arc<RwLock<SessionContext>>,
    config: &dataset_config::DatasetCatalogConfig,
) -> Result<usize> {
    let mut count = 0;
    for view in &config.views {
        let ctx_guard = ctx.write().await;
        match register::register_view(&ctx_guard, view.schema.as_deref(), &view.name, &view.sql).await {
            Ok(_) => {
                tracing::info!("  ✓ Registered view '{}'", crate::catalog::qualified_name(view.schema.as_deref(), &view.name));
                count += 1;
            }
            Err(e) => {
                tracing::error!("  ✗ Failed to register view '{}': {}", view.name, e);
            }
        }
    }
    Ok(count)
}

/// Build a session with the UDF set FlexDB always ships.
#[cfg(feature = "server")]
fn new_session(tune: &autotune::AutoTuneConfig) -> SessionContext {
    provider::shard_pipeline::set_shard_prefetch(tune.shard_prefetch);
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_information_schema(true)
            .with_target_partitions(tune.target_partitions)
            .with_batch_size(tune.batch_size)
    );
    udfs::register_all_udfs(&ctx);
    logflex::register_log_udfs(&ctx);
    ctx
}

/// Build a catalog and DataFusion session from a YAML config file.
///
/// The config comes back alongside the catalog because callers need it after
/// the fact — the REPL renders views from it, and the server hands it to
/// `/catalog/tree`.
#[cfg(feature = "server")]
pub async fn build_catalog_and_session(
    catalog_path: &str,
    shard_cache: Arc<cache::ShardCache>,
    tune: &autotune::AutoTuneConfig,
) -> Result<(Arc<FlexCatalog>, Arc<RwLock<SessionContext>>, Arc<dataset_config::DatasetCatalogConfig>)> {
    let base_dir = if catalog_path.starts_with("gs://") {
        std::path::Path::new(".")
    } else {
        std::path::Path::new(catalog_path).parent().unwrap_or_else(|| std::path::Path::new("."))
    };

    let config = dataset_config::load_catalog_config(catalog_path).await?;
    let catalog = Arc::new(FlexCatalog::from_yaml(&config, base_dir).await?);
    let config_arc = Arc::new(config.clone());

    let ctx = Arc::new(RwLock::new(new_session(tune)));

    let t0 = std::time::Instant::now();
    let table_count = register_all_tables(ctx.clone(), &catalog, shard_cache).await?;
    let view_count = register_all_views(ctx.clone(), &config).await?;
    tracing::info!(
        "{} tables, {} views registered in {}ms (streaming tables use lazy metadata-only loading)",
        table_count, view_count, t0.elapsed().as_millis(),
    );

    Ok((catalog, ctx, config_arc))
}

/// Build a catalog by scanning `FLEXDB_DATA_DIR` for manifests, with no
/// catalog YAML. Backward compatibility; there are no views in this mode.
#[cfg(feature = "server")]
pub async fn build_catalog_legacy(
    shard_cache: Arc<cache::ShardCache>,
    tune: &autotune::AutoTuneConfig,
) -> Result<(Arc<FlexCatalog>, Arc<RwLock<SessionContext>>, Arc<dataset_config::DatasetCatalogConfig>)> {
    let data_dir = std::env::var("FLEXDB_DATA_DIR")
        .unwrap_or_else(|_| "./data".to_string());
    let store = storage::FlexStore::from_uri(&data_dir)?;
    tracing::info!("Storage backend: {:?}", store);

    let catalog = Arc::new(FlexCatalog::from_store(store).await?);
    tracing::info!("Catalog loaded: {} tables", catalog.table_count());

    let ctx = Arc::new(RwLock::new(new_session(tune)));

    let t0 = std::time::Instant::now();
    let table_count = register_all_tables(ctx.clone(), &catalog, shard_cache).await?;
    tracing::info!(
        "All {} tables pre-registered in {}ms — ready for queries",
        table_count, t0.elapsed().as_millis(),
    );

    let empty_config = Arc::new(dataset_config::DatasetCatalogConfig {
        include: vec![],
        schema: None,
        datasets: vec![],
        views: vec![],
        config: std::collections::HashMap::new(),
        templates: vec![],
        resource_types: vec![],
        relationship_types: vec![],
        view_templates: vec![],
    });

    Ok((catalog, ctx, empty_config))
}

/// Rebuild the catalog + session from `path` and swap them into `state` in
/// place (no restart). Shared by the `/catalog/reload` handler and the
/// change-detection poller so both behave identically. Returns
/// `(table_count, table_names)` on success.
#[cfg(feature = "server")]
pub async fn reload_catalog(
    state: &AppState,
    path: &str,
) -> std::result::Result<(usize, Vec<String>), String> {
    let (new_catalog, new_ctx, _config) =
        build_catalog_and_session(path, state.shard_cache.clone(), &state.autotune_config)
            .await
            .map_err(|e| e.to_string())?;
    let table_count = new_catalog.table_count();
    let table_names = new_catalog.table_names();
    {
        let new_session = new_ctx.read().await;
        let mut ctx_lock = state.ctx.write().await;
        *ctx_lock = new_session.clone();
    }
    {
        // Keep the readable-file allow-list in step with the catalog it
        // describes — a reload can add, drop or repoint includes and datasets.
        let new_files = api::query::build_catalog_files(path, &new_catalog).await;
        let mut files_lock = state.catalog_files.write().await;
        *files_lock = new_files;
    }
    {
        let mut catalog_lock = state.catalog.write().await;
        *catalog_lock = new_catalog;
    }
    Ok((table_count, table_names))
}
