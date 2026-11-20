//! The process entry point, as a library function.
//!
//! `main.rs` is `cli::run().await` and nothing else. The body lives here so a
//! downstream crate can install its own UDFs (see [`crate::udfs::register_udf_provider`])
//! or wrap the server, then run the *identical* startup path the stock binary
//! runs — rather than copying 250 lines of flag parsing, auto-tune, catalog
//! loading, reload poller and router wiring that then drift apart.
//!
//! ```no_run
//! # async fn wrapper() -> anyhow::Result<()> {
//! // Providers are read when a session is built, so register before run().
//! flexdb::udfs::register_udf_provider(|ctx| { /* ctx.register_udf(...) */ });
//! flexdb::cli::run().await
//! # }
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use anyhow::Result;
use axum::{Router, routing::{get, post}};
use clap::Parser;
use tokio::sync::{RwLock, Semaphore};
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;
use tracing_subscriber::{EnvFilter, fmt};

use crate::catalog::dataset_config;
use crate::{
    api, autotune, cache, metrics, repl, storage,
    build_catalog_and_session, build_catalog_legacy, reload_catalog, AppState,
};

#[derive(Parser)]
#[command(name = "flexdb", about = "Native SQL engine for *Flex binary formats")]
pub struct Cli {
    /// Start interactive SQL REPL instead of HTTP server
    #[arg(long)]
    pub repl: bool,

    /// Path to dataset catalog YAML (default: catalogs/catalog.yaml)
    #[arg(long, default_value = "catalogs/catalog.yaml")]
    pub catalog: String,

    /// Maximum concurrent queries (default: number of CPU cores)
    #[arg(long)]
    pub max_queries: Option<usize>,

    /// Enable query attribution tracking (table-level metrics and logging).
    /// Pass `--enable-query-attribution=false` to turn it off.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub enable_query_attribution: bool,

    /// Who a query is attributed to: "headers" (the X-User request header,
    /// else "anonymous") or "anonymous" (ignore request headers).
    #[arg(long, default_value = "headers", value_parser = ["headers", "anonymous"])]
    pub attribution_user_mode: String,

    /// Maximum unique (table, user, status) combinations to track (prevents cardinality explosion)
    #[arg(long, default_value_t = 10000)]
    pub attribution_max_cardinality: usize,
}

/// Parse the process arguments and run FlexDB to completion.
pub async fn run() -> Result<()> {
    run_with(Cli::parse()).await
}

/// Run FlexDB with an already-parsed [`Cli`].
///
/// Split out from [`run`] so a wrapper that adds its own flags can parse a
/// superset struct and hand the FlexDB subset through.
pub async fn run_with(cli: Cli) -> Result<()> {
    // Initialise tracing
    if cli.repl {
        fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| EnvFilter::new("warn")),
            )
            .init();
    } else {
        fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| EnvFilter::new("flexdb=info")),
            )
            .init();
        // Both versions on the first line, because in a packaged build they
        // differ on purpose and the image tag only tells you one of them.
        // `product` is absent for a plain build of this repository.
        match crate::product_version() {
            Some(p) => tracing::info!(engine = crate::ENGINE_VERSION, product = %p, "FlexDB starting…"),
            None => tracing::info!(engine = crate::ENGINE_VERSION, "FlexDB starting…"),
        }
    }

    // Resolve catalog path ONCE, up front. An explicit/existing --catalog wins;
    // otherwise fall back to FLEXDB_CATALOG (env), else the default. Resolving here
    // (rather than only inside the load branch) is critical: the SAME path is
    // stored in AppState.catalog_path and used by both /catalog/reload and the
    // auto-reload poller. Previously, loading from FLEXDB_CATALOG left this as the
    // default "catalogs/catalog.yaml", so reloads looked at the wrong (missing) file.
    let catalog_path_str = {
        let cli_catalog = cli.catalog.clone();
        let cli_exists = cli_catalog.starts_with("gs://") || PathBuf::from(&cli_catalog).exists();
        if cli_exists {
            cli_catalog
        } else if let Ok(env_path) = std::env::var("FLEXDB_CATALOG") {
            env_path
        } else {
            cli_catalog
        }
    };
    let catalog_yaml_exists = catalog_path_str.starts_with("gs://") || PathBuf::from(&catalog_path_str).exists();

    // ─── Auto-tune: derive config from cgroup limits / system info ───
    let tune = autotune::AutoTuneConfig::detect();
    if !cli.repl {
        tune.log_banner();
    }
    let shard_cache = Arc::new(cache::ShardCache::new(tune.cache_mb));

    // Determine catalog source
    let (catalog, ctx, config) = if catalog_yaml_exists {
        tracing::info!("Loading catalog from {}", catalog_path_str);
        build_catalog_and_session(&catalog_path_str, shard_cache.clone(), &tune).await?
    } else {
        tracing::info!("No catalog.yaml found — falling back to FLEXDB_DATA_DIR scan");
        build_catalog_legacy(shard_cache.clone(), &tune).await?
    };

    if cli.repl {
        repl::run_repl(catalog, config).await?;
    } else {
        // Concurrency limiter — auto-tuned (CLI flag overrides)
        let max_queries = cli.max_queries.unwrap_or(tune.max_queries);
        tracing::info!("Max concurrent queries: {}", max_queries);

        // Create root store from FLEXDB_DATA_DIR for the /data and /list-files proxy endpoints
        let root_store = std::env::var("FLEXDB_DATA_DIR")
            .ok()
            .and_then(|dir| {
                match storage::FlexStore::from_uri(&dir) {
                    Ok(store) => {
                        tracing::info!("Root data store initialized from FLEXDB_DATA_DIR={}", dir);
                        Some(store)
                    }
                    Err(e) => {
                        tracing::warn!("Failed to create root store from {}: {}", dir, e);
                        None
                    }
                }
            });

        // Allow-list for /catalog/files and /catalog/source. Built before the
        // server starts so the endpoints are never open on a cold state.
        let catalog_files =
            api::query::build_catalog_files(&catalog_path_str, &catalog).await;
        tracing::info!("Catalog references {} readable file(s)", catalog_files.files.len());

        let state = Arc::new(AppState {
            ctx,
            catalog: RwLock::new(catalog),
            catalog_path: Arc::new(RwLock::new(catalog_path_str)),
            catalog_files: RwLock::new(catalog_files),
            root_store,
            shard_cache,
            query_semaphore: Semaphore::new(max_queries),
            autotune_config: tune,
            metrics: if cli.enable_query_attribution {
                metrics::FlexMetrics::with_attribution_limit(
                    cli.attribution_max_cardinality,
                    cli.attribution_user_mode == "anonymous",
                )
            } else {
                metrics::FlexMetrics::new()
            },
            ready: AtomicBool::new(true),
        });

        // ─── Optional catalog auto-reload poller (change-detection) ───
        // Opt-in via FLEXDB_CATALOG_RELOAD_SECS (0/unset = disabled). Polls the
        // catalog source files (root + includes); reloads only when their
        // fingerprint changes. Data/shard changes are handled at query time.
        let reload_secs: u64 = std::env::var("FLEXDB_CATALOG_RELOAD_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if reload_secs > 0 {
            let poll_state = state.clone();
            tracing::info!("Catalog auto-reload enabled: checking every {}s for changes", reload_secs);
            tokio::spawn(async move {
                let mut last_fp: Option<u64> = None;
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(reload_secs));
                loop {
                    tick.tick().await;
                    let path = poll_state.catalog_path.read().await.clone();
                    match dataset_config::catalog_source_fingerprint(&path).await {
                        Ok(fp) => match last_fp {
                            None => last_fp = Some(fp), // baseline; already loaded at startup
                            Some(prev) if prev != fp => {
                                tracing::info!("Catalog change detected; reloading {}", path);
                                match reload_catalog(&poll_state, &path).await {
                                    Ok((n, _)) => {
                                        poll_state.metrics.catalog_reload_ok
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        last_fp = Some(fp);
                                        tracing::info!("Auto-reload OK: {} tables", n);
                                    }
                                    Err(e) => {
                                        poll_state.metrics.catalog_reload_error
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        // keep current catalog; leave last_fp unchanged to retry
                                        tracing::error!("Auto-reload failed (keeping current): {}", e);
                                    }
                                }
                            }
                            _ => {} // unchanged
                        },
                        Err(e) => tracing::warn!("Catalog fingerprint check failed: {}", e),
                    }
                }
            });
        }

        // ─── Build router ───
        let app = build_router(state);

        let port: u16 = std::env::var("PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8090);

        let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
        tracing::info!("FlexDB listening on port {}", port);

        // Graceful shutdown on SIGTERM/SIGINT
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal())
            .await?;

        tracing::info!("FlexDB shutting down gracefully");
    }

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => { tracing::info!("Received SIGINT"); },
        _ = terminate => { tracing::info!("Received SIGTERM"); },
    }
}

/// Build the standard Axum HTTP router with all endpoints and state.
///
/// When `FLEXDB_UI_DIR` is set, files in that directory are served for any
/// path the API does not claim (e.g. `/flexdb-query.html`), so browser UIs can
/// be hosted by FlexDB on the same origin as `/query` and `/data`.
pub fn build_router(state: Arc<AppState>) -> Router {
    let ui_dir = std::env::var("FLEXDB_UI_DIR").ok().filter(|d| !d.is_empty()).map(PathBuf::from);
    let api = Router::new()
        .route("/query", post(api::query::handle_query))
        .route("/tables", get(api::query::handle_tables))
        .route("/tables/{name}", get(api::query::handle_table))
        .route("/list-files", get(api::query::handle_list_files))
        .route("/data/{*path}", get(api::query::handle_data_proxy))
        .route("/catalog/reload", post(api::query::handle_catalog_reload))
        .route("/catalog/files", get(api::query::handle_catalog_files))
        .route("/catalog/files/{id}", get(api::query::handle_catalog_file))
        .route("/catalog/source", get(api::query::handle_catalog_source))
        .route("/catalog/tree", get(api::query::handle_catalog_tree))
        .route("/health", get(api::health::handle_health))
        .route("/ready", get(api::health::handle_ready))
        .route("/metrics", get(api::health::handle_metrics))
        .route("/cache", get(api::health::handle_cache_stats));
    with_static_ui(api, ui_dir)
        .layer(CorsLayer::permissive())
        .with_state(state)
}

/// Serve `dir` as static files for every path no route matches. API routes
/// always take precedence; without a directory the router is unchanged and
/// unmatched paths return 404.
fn with_static_ui<S: Clone + Send + Sync + 'static>(router: Router<S>, dir: Option<PathBuf>) -> Router<S> {
    match dir {
        Some(dir) => {
            tracing::info!("Serving static UI files from FLEXDB_UI_DIR={}", dir.display());
            router.fallback_service(ServeDir::new(dir))
        }
        None => router,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn serve(router: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        base
    }

    #[tokio::test]
    async fn static_ui_serves_files_behind_api_routes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("page.html"), "<html>ui</html>").unwrap();
        std::fs::create_dir(dir.path().join("textures")).unwrap();
        std::fs::write(dir.path().join("textures/t.jpg"), [0xFFu8, 0xD8]).unwrap();
        std::fs::write(dir.path().join("health"), "shadowed").unwrap();

        let api = Router::new().route("/health", get(|| async { "api" }));
        let base = serve(with_static_ui(api, Some(dir.path().to_path_buf()))).await;
        let client = reqwest::Client::new();

        let page = client.get(format!("{base}/page.html")).send().await.unwrap();
        assert_eq!(page.status(), reqwest::StatusCode::OK);
        assert!(page.headers()["content-type"].to_str().unwrap().starts_with("text/html"));
        assert_eq!(page.text().await.unwrap(), "<html>ui</html>");

        let tex = client.get(format!("{base}/textures/t.jpg")).send().await.unwrap();
        assert_eq!(tex.headers()["content-type"], "image/jpeg");

        // API routes win over a same-named file.
        let health = client.get(format!("{base}/health")).send().await.unwrap();
        assert_eq!(health.text().await.unwrap(), "api");

        let missing = client.get(format!("{base}/nope.html")).send().await.unwrap();
        assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn without_ui_dir_unmatched_paths_are_404() {
        let api = Router::new().route("/health", get(|| async { "api" }));
        let base = serve(with_static_ui(api, None)).await;
        let resp = reqwest::get(format!("{base}/page.html")).await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
    }

    #[test]
    fn attribution_flags_default_on_and_can_be_turned_off() {
        use clap::Parser;
        let on = Cli::try_parse_from(["flexdb", "--catalog", "c.yaml"]).unwrap();
        assert!(on.enable_query_attribution);
        assert_eq!(on.attribution_user_mode, "headers");
        let off = Cli::try_parse_from(["flexdb", "--catalog", "c.yaml", "--enable-query-attribution=false"]).unwrap();
        assert!(!off.enable_query_attribution);
    }

    #[test]
    fn attribution_user_mode_rejects_unknown_values() {
        use clap::Parser;
        assert!(Cli::try_parse_from(["flexdb", "--catalog", "c.yaml", "--attribution-user-mode", "anonymous"]).is_ok());
        assert!(Cli::try_parse_from(["flexdb", "--catalog", "c.yaml", "--attribution-user-mode", "token"]).is_err());
    }
}
