//! POST /query, GET /tables, GET /list-files, GET /data/*path, and POST /catalog/reload handlers.
//!
//! Uses shared AppState with pre-registered SessionContext for zero-overhead
//! query execution. Concurrency limited via Semaphore.
//! ctx and catalog are behind RwLock for live reload support.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow::ipc::writer::StreamWriter;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};

use crate::AppState;

/// POST /query request body.
#[derive(Debug, Deserialize)]
pub struct QueryRequest {
    pub sql: String,
    /// Response format: "arrow" (default) or "json".
    /// Can also be overridden via Accept header.
    #[serde(default = "default_format")]
    pub format: String,
    
    /// Optional Arrow IPC stream (base64 encoded) containing a single RecordBatch
    /// representing the parameters to bind to the query (e.g., `$1`, `$2`).
    #[serde(default)]
    pub params_ipc_b64: Option<String>,
}

fn default_format() -> String {
    "arrow".into()
}

/// POST /query response (JSON format).
#[derive(Debug, Serialize)]
pub struct QueryResponse {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub row_count: usize,
    pub elapsed_ms: f64,
    pub rows_scanned: usize,
    pub bytes_scanned: usize,
}

/// GET /tables response.
#[derive(Debug, Serialize)]
pub struct TablesResponse {
    pub tables: Vec<TableInfo>,
}

#[derive(Debug, Serialize)]
pub struct TableInfo {
    /// Fully-qualified name (`schema.table`, or bare `table` when no schema) —
    /// use this directly in a `FROM` clause.
    pub name: String,
    /// Bare table/view name without the schema prefix (for display/grouping).
    pub table_name: String,
    /// Schema/namespace, if any (omitted for default/public tables/views).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    pub format: String,
    /// "streaming", "static", or "view"
    pub table_type: String,
    pub entity_count: u64,
    pub epoch_count: u64,
    pub epoch_interval: u64,
    pub columns: Vec<ColumnInfo>,
    /// Streaming dataset metadata (omitted for batch datasets)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub streaming: Option<StreamingTableInfo>,
    /// Catalog YAML file that declared this table (GCS URL or local path; omitted for views).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog_file: Option<String>,
    /// GCS/local URI of the dataset root directory (where manifest.json lives).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset_path: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct StreamingTableInfo {
    pub live_interval_s: u64,
    pub merged_interval_s: u64,
    pub live_ttl: String,
    pub merged_ttl: String,
    /// Epoch bounds discovered from shard file listing
    pub min_epoch: Option<u64>,
    pub max_epoch: Option<u64>,
    /// ISO-8601 timestamp of earliest shard
    pub min_timestamp: Option<String>,
    /// ISO-8601 timestamp of latest shard
    pub max_timestamp: Option<String>,
    /// Number of shard files discovered
    pub shard_count: u64,
}

#[derive(Debug, Serialize)]
pub struct ColumnInfo {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// GET /tables — list available tables.
///
/// For streaming datasets, computes the queryable window from NOW and the
/// manifest's TTL — no GCS I/O needed.
pub async fn handle_tables(
    State(state): State<Arc<AppState>>,
) -> Json<TablesResponse> {
    Json(TablesResponse { tables: collect_table_infos(&state).await })
}

/// GET /tables/{name} — the `/tables` entry for a single table or view.
///
/// `name` is the fully-qualified name as it appears in `/tables` (`schema.table`,
/// or the bare name for tables in the default schema). A bare name also matches a
/// schema-qualified table when exactly one table carries it; if several schemas
/// define the same bare name the request is ambiguous and lists the candidates.
pub async fn handle_table(
    State(state): State<Arc<AppState>>,
    AxumPath(name): AxumPath<String>,
) -> Response {
    let tables = collect_table_infos(&state).await;

    if let Some(t) = tables.iter().find(|t| t.name == name) {
        return (StatusCode::OK, Json(t)).into_response();
    }

    let mut bare: Vec<&TableInfo> = tables.iter().filter(|t| t.table_name == name).collect();
    match bare.len() {
        1 => (StatusCode::OK, Json(bare.remove(0))).into_response(),
        0 => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": format!("no table or view named '{}'", name),
            })),
        ).into_response(),
        _ => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": format!("'{}' is ambiguous; qualify it with a schema", name),
                "candidates": bare.iter().map(|t| &t.name).collect::<Vec<_>>(),
            })),
        ).into_response(),
    }
}

/// Build the `/tables` listing: every catalog table, then every registered view.
async fn collect_table_infos(state: &AppState) -> Vec<TableInfo> {
    let catalog = state.catalog.read().await;
    let ctx = state.ctx.read().await;

    let mut tables = Vec::new();
    for (_key, entry) in &catalog.tables {

        let is_streaming = entry.streaming_info.is_some();
        let table_type = if is_streaming { "streaming" } else { "static" }.to_string();

        // Pull the full Arrow schema from the registered DataFusion table provider
        // (use the schema-qualified reference — `name` is the qualified key).
        let desc_map: std::collections::HashMap<&str, &str> = entry.manifest.columns
            .as_deref().unwrap_or(&[])
            .iter().map(|c| (c.name.as_str(), c.description.as_str()))
            .collect();
        let columns = match ctx.table_provider(
            crate::register::table_ref(entry.schema.as_deref(), &entry.name)
        ).await {
            Ok(provider) => {
                let schema = provider.schema();
                schema.fields().iter().map(|f| {
                    ColumnInfo {
                        name: f.name().clone(),
                        col_type: arrow_type_to_string(f.data_type()),
                        description: desc_map.get(f.name().as_str()).copied().unwrap_or("").to_string(),
                    }
                }).collect()
            }
            Err(_) => Vec::new(),
        };

        let streaming = if let Some(si) = &entry.streaming_info {
            // Compute queryable window from NOW - TTL
            let (min_epoch, max_epoch, min_ts, max_ts, shard_count) =
                compute_streaming_window(&entry.manifest, si);
            Some(StreamingTableInfo {
                live_interval_s: si.live_interval,
                merged_interval_s: si.merged_interval,
                live_ttl: si.live_ttl.clone(),
                merged_ttl: si.merged_ttl.clone(),
                min_epoch,
                max_epoch,
                min_timestamp: min_ts,
                max_timestamp: max_ts,
                shard_count,
            })
        } else {
            None
        };

        tables.push(TableInfo {
            name: crate::catalog::qualified_name(entry.schema.as_deref(), &entry.name),
            table_name: entry.name.clone(),
            schema: entry.schema.clone(),
            format: entry.manifest.format.clone(),
            table_type,
            entity_count: entry.manifest.entity_count,
            epoch_count: entry.manifest.epoch_count,
            epoch_interval: entry.manifest.effective_epoch_interval(),
            columns,
            streaming,
            catalog_file: entry.source_file.clone(),
            dataset_path: if entry.dataset_uri.is_empty() { None } else { Some(entry.dataset_uri.clone()) },
        });
    }

    // Append registered VIEWs. Views live in the DataFusion session (not the
    // FlexCatalog), so enumerate them from information_schema and give each the
    // same schema/qualified-name treatment as tables.
    for (view_schema, view_name) in list_views(&ctx).await {
        // `public` is the default namespace — expose it as "no schema" so the
        // qualified name is bare, matching how default-schema tables render.
        let schema_opt = if view_schema == "public" { None } else { Some(view_schema.clone()) };
        let qualified = crate::catalog::qualified_name(schema_opt.as_deref(), &view_name);

        let catalog_file = catalog.view_files.get(&qualified).cloned();

        let columns = match ctx.table_provider(
            crate::register::table_ref(schema_opt.as_deref(), &view_name)
        ).await {
            Ok(provider) => provider.schema().fields().iter().map(|f| ColumnInfo {
                name: f.name().clone(),
                col_type: arrow_type_to_string(f.data_type()),
                description: String::new(),
            }).collect(),
            Err(_) => Vec::new(),
        };

        tables.push(TableInfo {
            name: qualified,
            table_name: view_name,
            schema: schema_opt,
            format: "view".to_string(),
            table_type: "view".to_string(),
            entity_count: 0,
            epoch_count: 0,
            epoch_interval: 0,
            columns,
            streaming: None,
            catalog_file,
            dataset_path: None,
        });
    }

    tables
}

/// Enumerate user-registered views as `(schema, name)` pairs via
/// `information_schema` (excludes the built-in `information_schema` catalog).
async fn list_views(ctx: &datafusion::prelude::SessionContext) -> Vec<(String, String)> {
    let sql = "SELECT table_schema, table_name FROM information_schema.tables \
               WHERE table_type = 'VIEW' AND table_schema <> 'information_schema' \
               ORDER BY table_schema, table_name";
    let mut out = Vec::new();
    let df = match ctx.sql(sql).await {
        Ok(df) => df,
        Err(e) => { tracing::warn!("list_views: query failed: {}", e); return out; }
    };
    let batches = match df.collect().await {
        Ok(b) => b,
        Err(e) => { tracing::warn!("list_views: collect failed: {}", e); return out; }
    };
    for batch in &batches {
        let schemas = batch.column(0).as_any().downcast_ref::<arrow::array::StringArray>();
        let names = batch.column(1).as_any().downcast_ref::<arrow::array::StringArray>();
        if let (Some(schemas), Some(names)) = (schemas, names) {
            for i in 0..batch.num_rows() {
                out.push((schemas.value(i).to_string(), names.value(i).to_string()));
            }
        }
    }
    out
}

/// Compute the queryable streaming window from NOW and the manifest's TTL.
///
/// Returns (min_epoch, max_epoch, min_timestamp_iso, max_timestamp_iso, expected_shard_count).
/// Pure computation — no GCS I/O.
fn compute_streaming_window(
    manifest: &crate::catalog::manifest::FlexManifest,
    si: &crate::catalog::StreamingInfo,
) -> (Option<u64>, Option<u64>, Option<String>, Option<String>, u64) {
    let now_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let epoch_interval = manifest.effective_epoch_interval();
    if epoch_interval == 0 {
        return (None, None, None, None, 0);
    }

    // Parse TTL string (e.g. "1h", "24h", "30m") into seconds
    let ttl_secs = parse_ttl(&si.live_ttl).unwrap_or(3600);
    let start_timestamp = manifest.start_timestamp.unwrap_or(0);

    let max_ts = now_ts;
    let min_ts = now_ts.saturating_sub(ttl_secs);

    let max_epoch = if max_ts >= start_timestamp {
        Some((max_ts - start_timestamp) / epoch_interval)
    } else {
        Some(0)
    };
    let min_epoch = if min_ts >= start_timestamp {
        Some((min_ts - start_timestamp) / epoch_interval)
    } else {
        Some(0)
    };

    let shard_count = if let (Some(max_e), Some(min_e)) = (max_epoch, min_epoch) {
        max_e.saturating_sub(min_e)
    } else {
        0
    };

    fn unix_to_iso(ts: u64) -> String {
        let secs = ts as i64;
        let (y, mo, d) = crate::api::query::civil_from_days(secs / 86400);
        let h = (secs % 86400) / 3600;
        let m = (secs % 3600) / 60;
        let s = secs % 60;
        format!("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z", y, mo, d, h, m, s)
    }

    (
        min_epoch,
        max_epoch,
        Some(unix_to_iso(min_ts)),
        Some(unix_to_iso(max_ts)),
        shard_count,
    )
}

/// Parse a TTL string like "1h", "24h", "30m", "3600s" into seconds.
fn parse_ttl(ttl: &str) -> Option<u64> {
    let ttl = ttl.trim();
    if ttl.is_empty() { return None; }
    let (num_str, unit) = ttl.split_at(ttl.len() - 1);
    let num: u64 = num_str.parse().ok()?;
    match unit {
        "h" => Some(num * 3600),
        "m" => Some(num * 60),
        "s" => Some(num),
        "d" => Some(num * 86400),
        _ => num_str.parse::<u64>().ok().map(|n| n), // bare number = seconds
    }
}

#[derive(Deserialize)]
pub struct ReloadPayload {
    pub catalog: Option<String>,
}

/// POST /catalog/reload — reload the dataset catalog from YAML without restart.
///
/// Rebuilds the catalog, creates a fresh SessionContext, re-registers all tables,
/// and swaps them in under the RwLock.
pub async fn handle_catalog_reload(
    State(state): State<Arc<AppState>>,
    payload: Option<Json<ReloadPayload>>,
) -> Response {
    tracing::info!("Catalog reload requested");

    let mut path_to_reload = state.catalog_path.read().await.clone();
    if let Some(Json(ReloadPayload { catalog: Some(ref new_cat) })) = payload {
        path_to_reload = new_cat.clone();
        tracing::info!("Dynamic catalog override: {}", path_to_reload);
    }

    if !path_to_reload.starts_with("gs://") && !std::path::PathBuf::from(&path_to_reload).exists() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": format!("Catalog file not found: {}", path_to_reload),
            })),
        ).into_response();
    }

    match crate::reload_catalog(&state, &path_to_reload).await {
        Ok((table_count, table_names)) => {
            // Persist the new path so subsequent reloads default to it
            if let Some(Json(ReloadPayload { catalog: Some(_) })) = payload {
                let mut cp_lock = state.catalog_path.write().await;
                *cp_lock = path_to_reload;
            }

            state.metrics.catalog_reload_ok.fetch_add(1, Ordering::Relaxed);
            tracing::info!("Catalog reloaded: {} tables", table_count);

            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "status": "ok",
                    "tables_loaded": table_count,
                    "tables": table_names,
                })),
            ).into_response()
        }
        Err(e) => {
            state.metrics.catalog_reload_error.fetch_add(1, Ordering::Relaxed);
            tracing::error!("Catalog reload failed: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "error": format!("Catalog reload failed: {}", e),
                })),
            ).into_response()
        }
    }
}

/// The files the loaded catalog references — and therefore the only files
/// `/catalog/source` and `/catalog/files/{id}` will read.
///
/// Rebuilt at startup and after every successful catalog reload. The allow-list
/// is what makes those endpoints safe: they read with the process's own
/// credentials, and a catalog path is otherwise indistinguishable from an
/// arbitrary one, so without it any object those credentials can reach — any
/// bucket, or any absolute local path — would be readable over HTTP.
#[derive(Debug, Default)]
pub struct CatalogFiles {
    /// Catalog YAMLs from the include tree plus the datasets' manifests,
    /// deduplicated and ordered by path. Served by GET /catalog/files.
    pub files: Vec<CatalogFileInfo>,
    /// The `path` of every entry in `files`, for O(1) membership tests.
    pub allowed: std::collections::HashSet<String>,
}

/// One entry in GET /catalog/files.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogFileInfo {
    /// Opaque handle for GET /catalog/files/{id}.
    pub id: String,
    pub path: String,
    /// `catalog` for a YAML in the include tree, `manifest` for a dataset manifest.
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datasets: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub views: Option<usize>,
    /// Set when the file could not be read or parsed while walking the tree.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// FNV-1a 64, as 16 lowercase hex digits.
///
/// This only keeps caller-supplied paths out of the URL; it is not the security
/// boundary — `CatalogFiles::allowed` is. Deterministic, so an id a client
/// cached stays valid across restarts.
fn path_id(path: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in path.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{:016x}", hash)
}

/// Walk the catalog's include tree and add the datasets' manifests to produce
/// the readable-file set.
pub async fn build_catalog_files(
    root: &str,
    catalog: &crate::catalog::FlexCatalog,
) -> CatalogFiles {
    let tree = build_catalog_tree_node(root.to_string(), None, 0).await;
    let mut files = Vec::new();
    flatten_catalog_tree(&tree, &mut files);

    // The UI opens a dataset's manifest through the same endpoint, so those
    // paths belong in the set too. Mirror every name the loader's fast path
    // probes (see `catalog::probe_manifest`), not just the folder-derived ones:
    // a folder that holds several datasets names each manifest after the
    // *table*, so `data/region/` has country_geometry.manifest.json and no
    // manifest.json at all. Allow-listing only the folder-derived names left
    // the one file that exists as the one file the UI could not read.
    for (_key, entry) in &catalog.tables {
        let base = entry.dataset_uri.trim_end_matches('/');
        if base.is_empty() {
            continue;
        }
        let mut candidates = vec![
            format!("{}/{}.manifest.json", base, entry.name),
            format!("{}/manifest.json", base),
            format!("{}/{}-late.manifest.json", base, entry.name),
        ];
        if let Some(folder) = base.rsplit('/').next() {
            candidates.push(format!("{}/{}.manifest.json", base, folder));
        }
        for path in candidates {
            files.push(CatalogFileInfo {
                id: path_id(&path),
                path,
                kind: "manifest",
                schema: entry.schema.clone(),
                datasets: None,
                views: None,
                error: None,
            });
        }
    }

    files.sort_by(|a, b| a.path.cmp(&b.path));
    files.dedup_by(|a, b| a.path == b.path);

    let allowed = files.iter().map(|f| f.path.clone()).collect();
    CatalogFiles { files, allowed }
}

fn flatten_catalog_tree(node: &CatalogTreeNode, out: &mut Vec<CatalogFileInfo>) {
    out.push(CatalogFileInfo {
        id: path_id(&node.path),
        path: node.path.clone(),
        kind: "catalog",
        schema: node.schema.clone(),
        datasets: Some(node.datasets),
        views: Some(node.views),
        error: node.error.clone(),
    });
    for child in &node.children {
        flatten_catalog_tree(child, out);
    }
}

/// GET /catalog/files — the files this catalog is made of: its YAML include
/// tree plus the datasets' manifests. Exactly what /catalog/files/{id} serves.
pub async fn handle_catalog_files(State(state): State<Arc<AppState>>) -> Response {
    let guard = state.catalog_files.read().await;
    let body = serde_json::json!({ "files": &guard.files }).to_string();
    (
        StatusCode::OK,
        [("content-type", "application/json"),
         ("access-control-allow-origin", "*")],
        body,
    ).into_response()
}

/// GET /catalog/files/{id} — raw contents of one catalog file or manifest.
pub async fn handle_catalog_file(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> Response {
    let path = {
        let guard = state.catalog_files.read().await;
        guard.files.iter().find(|f| f.id == id).map(|f| f.path.clone())
    };
    match path {
        Some(p) => read_catalog_file_response(&p).await,
        None => (
            StatusCode::NOT_FOUND,
            [("content-type", "application/json"),
             ("access-control-allow-origin", "*")],
            serde_json::json!({
                "error": format!("unknown catalog file id '{}'", id),
            }).to_string(),
        ).into_response(),
    }
}

/// GET /catalog/source?path=<gs://…|local/path> — raw contents of a catalog file.
///
/// Superseded by GET /catalog/files/{id}, which takes no caller-supplied path.
/// Kept because the bundled query UI still calls it.
///
/// `path` must be one the loaded catalog references; see [`CatalogFiles`] for
/// why anything else is refused.
#[derive(Debug, Deserialize)]
pub struct CatalogSourceParams {
    pub path: String,
}

pub async fn handle_catalog_source(
    State(state): State<Arc<AppState>>,
    Query(params): Query<CatalogSourceParams>,
) -> Response {
    let path = params.path.trim();
    if !state.catalog_files.read().await.allowed.contains(path) {
        return (
            StatusCode::FORBIDDEN,
            [("content-type", "application/json"),
             ("access-control-allow-origin", "*")],
            serde_json::json!({
                "error": "path is not part of the loaded catalog; GET /catalog/files lists the readable files",
            }).to_string(),
        ).into_response();
    }
    read_catalog_file_response(path).await
}

/// Read a path that has already been checked against the allow-list.
async fn read_catalog_file_response(path: &str) -> Response {
    match crate::catalog::dataset_config::read_catalog_file(path).await {
        Ok(content) => (
            StatusCode::OK,
            [("content-type", "text/plain; charset=utf-8"),
             ("access-control-allow-origin", "*")],
            content,
        ).into_response(),
        Err(e) => (
            StatusCode::NOT_FOUND,
            [("content-type", "application/json"),
             ("access-control-allow-origin", "*")],
            serde_json::json!({"error": e.to_string()}).to_string(),
        ).into_response(),
    }
}

/// A node in the catalog include tree returned by GET /catalog/tree.
#[derive(Serialize)]
struct CatalogTreeNode {
    path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    datasets: usize,
    views: usize,
    children: Vec<CatalogTreeNode>,
}

/// Recursively read a catalog file and build a tree of its include hierarchy.
/// `schema` is the override imposed by the parent's include entry.
async fn build_catalog_tree_node(path: String, schema: Option<String>, depth: u8) -> CatalogTreeNode {
    if depth > 8 {
        return CatalogTreeNode { path, schema, error: Some("max depth exceeded".into()), datasets: 0, views: 0, children: vec![] };
    }
    let content = match crate::catalog::dataset_config::read_catalog_file(&path).await {
        Ok(c) => c,
        Err(e) => return CatalogTreeNode { path, schema, error: Some(e.to_string()), datasets: 0, views: 0, children: vec![] },
    };
    let cfg: crate::catalog::dataset_config::DatasetCatalogConfig = match serde_yaml::from_str(&content) {
        Ok(c) => c,
        Err(e) => return CatalogTreeNode { path, schema, error: Some(e.to_string()), datasets: 0, views: 0, children: vec![] },
    };
    let datasets = cfg.datasets.len();
    let views = cfg.views.len() + cfg.view_templates.len();
    let includes = cfg.include.clone();

    let mut children_futures = Vec::with_capacity(includes.len());
    for inc in &includes {
        let child_path = crate::catalog::dataset_config::resolve_include_path(&path, inc.path());
        let child_schema = inc.schema().map(str::to_string);
        children_futures.push((child_path, child_schema));
    }
    let children = futures::future::join_all(
        children_futures.into_iter().map(|(p, s)| build_catalog_tree_node(p, s, depth + 1))
    ).await;

    CatalogTreeNode { path, schema, error: None, datasets, views, children }
}

/// GET /catalog/tree — return the include hierarchy of the loaded catalog as JSON.
/// The root is the currently-loaded catalog (AppState.catalog_path).
pub async fn handle_catalog_tree(State(state): State<Arc<AppState>>) -> Response {
    let root = state.catalog_path.read().await.clone();
    let tree = build_catalog_tree_node(root, None, 0).await;
    (
        StatusCode::OK,
        [("content-type", "application/json"),
         ("access-control-allow-origin", "*")],
        serde_json::to_string(&tree).unwrap_or_default(),
    ).into_response()
}

/// Convert Arrow DataType to a user-friendly type string for the UI.
fn arrow_type_to_string(dt: &arrow::datatypes::DataType) -> String {
    use arrow::datatypes::{DataType, TimeUnit};
    match dt {
        DataType::Float32 => "FLOAT32".into(),
        DataType::Float64 => "FLOAT64".into(),
        DataType::Int32 => "INT32".into(),
        DataType::Int64 => "INT64".into(),
        DataType::UInt8 => "UINT8".into(),
        DataType::UInt16 => "UINT16".into(),
        DataType::UInt32 => "UINT32".into(),
        DataType::UInt64 => "UINT64".into(),
        DataType::Utf8 => "VARCHAR".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Timestamp(TimeUnit::Second, _) => "TIMESTAMP".into(),
        DataType::Timestamp(_, _) => "TIMESTAMP".into(),
        _ => format!("{:?}", dt),
    }
}

/// POST /query — execute a SQL query using the shared SessionContext.
///
/// The SessionContext has all tables pre-registered at startup.
/// Reads ctx through RwLock for live reload compatibility.
/// Instrumented with QueryMetricsGuard for automatic lifecycle tracking.
struct OwnedQueryMetricsGuard {
    state: Arc<AppState>,
    start: std::time::Instant,
    rows: usize,
    errored: bool,
    /// Reached the end of the result (all batches sent, or JSON built). A guard
    /// dropped without it means the client went away mid-stream.
    completed: bool,
    error: Option<String>,
    query: QueryContext,
}

/// What the `query_complete` log line says about a query. The guard is dropped
/// exactly once per query — on a planning error, at the end of a JSON response,
/// or when a streamed Arrow response finishes or is abandoned — so that is
/// where the line is written.
struct QueryContext {
    id: u64,
    sql: String,
    tables: Vec<String>,
    user: String,
}

static NEXT_QUERY_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// SQL in a log line is collapsed to one line and capped, so a pasted
/// multi-kilobyte query cannot flood the log.
const LOGGED_SQL_MAX_CHARS: usize = 2000;

fn truncate_sql(sql: &str, max_chars: usize) -> String {
    let one_line = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    match one_line.char_indices().nth(max_chars) {
        Some((cut, _)) => format!("{}…", &one_line[..cut]),
        None => one_line,
    }
}

fn completion_status(errored: bool, completed: bool) -> &'static str {
    if errored {
        "error"
    } else if completed {
        "ok"
    } else {
        "cancelled"
    }
}

impl OwnedQueryMetricsGuard {
    fn new(state: Arc<AppState>, query: QueryContext) -> Self {
        state.metrics.queries_active.fetch_add(1, Ordering::Relaxed);
        Self {
            state,
            start: std::time::Instant::now(),
            rows: 0,
            errored: false,
            completed: false,
            error: None,
            query,
        }
    }

    /// The whole result was produced. Read by `Drop` (a method rather than a
    /// field write so the lint does not flag the write as dead: the guard is
    /// dropped right after, and that drop is what reads it).
    fn mark_completed(&mut self) {
        self.completed = true;
    }

    /// Mark the query failed and keep the reason for the completion log line.
    fn fail(&mut self, message: impl Into<String>) {
        self.errored = true;
        self.error = Some(message.into());
    }

    fn record_planning(&self, duration: std::time::Duration) {
        self.state.metrics.query_planning.observe(duration.as_secs_f64());
    }

    fn record_execution(&self, duration: std::time::Duration) {
        self.state.metrics.query_execution.observe(duration.as_secs_f64());
    }

    fn elapsed(&self) -> std::time::Duration {
        self.start.elapsed()
    }
}

impl Drop for OwnedQueryMetricsGuard {
    fn drop(&mut self) {
        let duration = self.start.elapsed().as_secs_f64();
        self.state.metrics.query_duration.observe(duration);
        self.state.metrics.queries_active.fetch_sub(1, Ordering::Relaxed);
        self.state.metrics.query_rows_returned.fetch_add(self.rows as u64, Ordering::Relaxed);

        if self.errored {
            self.state.metrics.queries_total_error.fetch_add(1, Ordering::Relaxed);
        } else {
            self.state.metrics.queries_total_ok.fetch_add(1, Ordering::Relaxed);
        }

        // One line per finished query with everything needed to answer "which
        // query was slow or failed": id, status, duration, rows, who, what.
        // String fields use Debug (`?`) so they are quoted and escaped, which
        // keeps the line parseable even when the SQL contains spaces or `=`.
        tracing::info!(
            query_id = self.query.id,
            status = completion_status(self.errored, self.completed),
            duration_ms = (duration * 1000.0 * 10.0).round() / 10.0,
            rows = self.rows,
            user = ?self.query.user,
            tables = ?self.query.tables,
            error = ?self.error.as_deref().unwrap_or(""),
            sql = ?truncate_sql(&self.query.sql, LOGGED_SQL_MAX_CHARS),
            "query_complete"
        );
    }
}

pub async fn handle_query(
    State(state): State<Arc<AppState>>,
    axum::extract::Query(query_params): axum::extract::Query<std::collections::HashMap<String, String>>,
    headers: axum::http::HeaderMap,
    Json(mut req): Json<QueryRequest>,
) -> Response {
    // URL query param ?format=json takes precedence
    if let Some(fmt) = query_params.get("format") {
        req.format = fmt.clone();
    }
    if let Some(accept) = headers.get("accept").and_then(|v| v.to_str().ok()) {
        if accept.contains("application/json") && !accept.contains("apache.arrow") {
            req.format = "json".into();
        }
    }

    // Attribution: who ran the query and which tables it reads. Skipped when
    // attribution is off, because finding the tables plans the SQL a second time.
    let attribution = &state.metrics.query_attribution;
    let (user, tables) = if attribution.is_enabled() {
        let user = if attribution.anonymous_users() {
            "anonymous".to_string()
        } else {
            extract_user(&headers)
        };
        let ctx_read = state.ctx.read().await;
        let tables = crate::sql_tables::extract_tables(&req.sql, &ctx_read).await;
        drop(ctx_read);
        (user, tables)
    } else {
        ("anonymous".to_string(), Vec::new())
    };

    let query_id = NEXT_QUERY_ID.fetch_add(1, Ordering::Relaxed);
    tracing::info!(
        query_id,
        query = %req.sql,
        tables = ?tables,
        user = %user,
        "query_start"
    );

    // Acquire concurrency permit
    let _permit = match state.query_semaphore.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            state.metrics.query_rejected.fetch_add(1, Ordering::Relaxed);
            tracing::warn!("Query rejected — concurrency limit reached");
            // No guard exists yet, so write this query's completion line here.
            tracing::info!(
                query_id,
                status = "rejected",
                duration_ms = 0.0,
                rows = 0usize,
                user = ?user,
                tables = ?tables,
                error = ?"concurrency limit reached",
                sql = ?truncate_sql(&req.sql, LOGGED_SQL_MAX_CHARS),
                "query_complete"
            );
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "Server busy — too many concurrent queries. Retry shortly.",
                    "retry_after_ms": 1000,
                })),
            ).into_response();
        }
    };

    // Start metrics guard (tracks active count, duration, rows via RAII, and
    // writes the query_complete line when dropped)
    let mut guard = OwnedQueryMetricsGuard::new(state.clone(), QueryContext {
        id: query_id,
        sql: req.sql.clone(),
        tables: tables.clone(),
        user: user.clone(),
    });

    // Read ctx under RwLock — hold for the duration of query execution
    let ctx = state.ctx.read().await;

    // ─── Planning phase ───
    let plan_start = std::time::Instant::now();
    let plan_result = plan_query(&ctx, &req.sql, req.params_ipc_b64.as_ref()).await;
    guard.record_planning(plan_start.elapsed());

    let plan = match plan_result {
        Ok(p) => p,
        Err(e) => {
            guard.fail(e.clone());
            drop(ctx);
            // Record failed query attribution for planning errors
            state.metrics.query_attribution.record(&tables, &user, "error");
            tracing::error!("Query planning error: {}", e);
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            ).into_response();
        }
    };

    let exec_start = std::time::Instant::now();
    let result = execute_plan(&ctx, plan, &req, guard, exec_start).await;
    drop(ctx); // release read lock

    let affinity_key = crate::affinity::extract_affinity_key(&req.sql);
    match result {
        Ok(mut response) => {
            // Record successful query attribution
            state.metrics.query_attribution.record(&tables, &user, "success");

            if let Ok(val) = axum::http::HeaderValue::from_str(&affinity_key) {
                response.headers_mut().insert("x-flexdb-affinity-key", val);
            }
            response
        }
        Err(e) => {
            // Record failed query attribution
            state.metrics.query_attribution.record(&tables, &user, "error");

            tracing::error!("Query error: {}", e);
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": e })),
            ).into_response()
        }
    }
}

/// Identify the caller for query attribution from the `X-User` request header.
///
/// The value is client-supplied and unverified, so it is a label, not an
/// identity. It is stripped of control characters and capped at 64 characters
/// because it is written to logs and used as a Prometheus label. The
/// `Authorization` header is never read: a credential must not end up in logs or
/// on the metrics endpoint. Without `X-User` the caller is `"anonymous"`.
fn extract_user(headers: &axum::http::HeaderMap) -> String {
    headers
        .get("x-user")
        .and_then(|v| v.to_str().ok())
        .map(|raw| raw.trim().chars().filter(|c| !c.is_control()).take(64).collect::<String>())
        .filter(|user| !user.is_empty())
        .unwrap_or_else(|| "anonymous".to_string())
}

#[cfg(test)]
mod attribution_user_tests {
    use super::extract_user;
    use axum::http::{HeaderMap, HeaderValue};

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn uses_the_x_user_header_or_anonymous() {
        assert_eq!(extract_user(&headers(&[("x-user", "alice")])), "alice");
        assert_eq!(extract_user(&HeaderMap::new()), "anonymous");
        assert_eq!(extract_user(&headers(&[("x-user", "   ")])), "anonymous");
    }

    #[test]
    fn never_reads_credentials_from_authorization() {
        let bearer = headers(&[("authorization", "Bearer eyJhbGciOiJSUzI1NiJ9.secret-token-value")]);
        assert_eq!(extract_user(&bearer), "anonymous");
        let basic = headers(&[("authorization", "Basic dXNlcjpwYXNzd29yZA==")]);
        assert_eq!(extract_user(&basic), "anonymous");
    }

    #[test]
    fn x_user_is_capped_so_it_is_safe_as_a_log_and_metric_label() {
        assert_eq!(extract_user(&headers(&[("x-user", &"a".repeat(200))])).len(), 64);
        let mut h = HeaderMap::new();
        h.insert("x-user", HeaderValue::from_bytes(b"ali\tce").unwrap());
        assert_eq!(extract_user(&h), "alice");
    }
}

/// Recursively walk the physical plan tree to extract scan-level metrics
/// from leaf nodes (the actual table scan operators).
fn collect_scan_metrics(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> (usize, usize) {
    let children = plan.children();

    if children.is_empty() {
        // Leaf node = scan operator — extract its metrics
        let mut rows = 0usize;
        let mut bytes = 0usize;
        if let Some(metrics) = plan.metrics() {
            rows = metrics.output_rows().unwrap_or(0);
            // Sum all byte-related metrics from the scan
            for m in metrics.iter() {
                let name = m.value().name();
                if name == "bytes_scanned" || name == "bytes_processed" {
                    bytes += m.value().as_usize();
                }
            }
            // If no explicit bytes metric, estimate from rows × column count × 8
            if bytes == 0 && rows > 0 {
                let num_cols = plan.schema().fields().len();
                bytes = rows * num_cols * 8; // conservative estimate
            }
        }
        (rows, bytes)
    } else {
        // Non-leaf: recurse into children and sum
        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        for child in &children {
            let (r, b) = collect_scan_metrics(child);
            total_rows += r;
            total_bytes += b;
        }
        (total_rows, total_bytes)
    }
}

/// Plan phase: parse SQL and create physical plan.
async fn plan_query(
    ctx: &SessionContext,
    sql: &str,
    params_b64: Option<&String>,
) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>, String> {
    let mut df = ctx.sql(sql).await
        .map_err(|e| format!("Query planning error: {}", e))?;

    if let Some(b64) = params_b64 {
        use base64::{Engine as _, engine::general_purpose};
        use arrow::ipc::reader::StreamReader;
        use datafusion::scalar::ScalarValue;
        use datafusion::error::Result as DFResult;

        let bytes = general_purpose::STANDARD.decode(b64)
            .map_err(|e| format!("Param decode error: {}", e))?;
        let cursor = std::io::Cursor::new(bytes);
        let mut reader = StreamReader::try_new(cursor, None)
            .map_err(|e| format!("IPC reader error: {}", e))?;

        if let Some(res) = reader.next() {
            let batch = res.map_err(|e| format!("IPC batch error: {}", e))?;
            if batch.num_rows() > 0 {
                let mut params = Vec::with_capacity(batch.num_columns());
                for col in batch.columns() {
                    let scalar = ScalarValue::try_from_array(col, 0)
                        .map_err(|e| format!("Scalar conversion error: {}", e))?;
                    params.push(scalar);
                }
                df = df.with_param_values(params)
                    .map_err(|e| format!("Param binding error: {}", e))?;
            }
        }
    }

    df.create_physical_plan().await
        .map_err(|e| format!("Physical plan error: {}", e))
}

/// Execution phase: collect batches and format response.
/// Returns (Response, row_count) so the caller can feed rows into the guard.
async fn execute_plan(
    ctx: &SessionContext,
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    req: &QueryRequest,
    mut guard: OwnedQueryMetricsGuard,
    exec_start: std::time::Instant,
) -> Result<Response, String> {
    // NOTE: scan metrics (rows/bytes) are only populated AFTER the plan executes,
    // so they are collected post-execution below — not here.
    match req.format.as_str() {
        "arrow" => {
            let task_ctx = ctx.task_ctx();
            let executor_stream = match datafusion::physical_plan::execute_stream(plan.clone(), task_ctx) {
                Ok(s) => s,
                Err(e) => {
                    let msg = format!("Query execution error: {}", e);
                    guard.fail(msg.clone());
                    return Err(msg);
                }
            };
                
            guard.record_execution(exec_start.elapsed());

            #[derive(Clone)]
            struct SharedWrite(Arc<std::sync::Mutex<Vec<u8>>>);
            impl std::io::Write for SharedWrite {
                fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(buf);
                    Ok(buf.len())
                }
                fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
            }

            let buffer = Arc::new(std::sync::Mutex::new(Vec::with_capacity(8192)));
            let shared_write = SharedWrite(buffer.clone());
            let schema = plan.schema();
            let writer = match StreamWriter::try_new(shared_write, &schema) {
                Ok(w) => w,
                Err(e) => {
                    guard.fail(e.to_string());
                    return Err(e.to_string());
                }
            };

            let init_bytes = std::mem::take(&mut *buffer.lock().unwrap());

            struct PinnedState {
                stream: datafusion::execution::SendableRecordBatchStream,
                writer: StreamWriter<SharedWrite>,
                buffer: Arc<std::sync::Mutex<Vec<u8>>>,
                guard: OwnedQueryMetricsGuard,
                finished: bool,
            }

            let state = PinnedState {
                stream: executor_stream,
                writer,
                buffer,
                guard,
                finished: false,
            };

            let stream_body = futures::stream::unfold(
                (state, Some(init_bytes)),
                |(mut state, mut initial_bytes)| async move {
                    if let Some(bytes) = initial_bytes.take() {
                        if !bytes.is_empty() {
                            return Some((Ok(bytes), (state, None)));
                        }
                    }

                    loop {
                        if state.finished {
                            state.guard.mark_completed();
                            return None;
                        }

                        use futures::StreamExt;
                        match state.stream.next().await {
                            Some(Ok(batch)) => {
                                state.guard.rows += batch.num_rows();
                                if let Err(e) = state.writer.write(&batch) {
                                    state.guard.fail(format!("IPC write error: {}", e));
                                    tracing::error!("IPC write error: {}", e);
                                    return Some((Err(format!("IPC write error: {}", e)), (state, None)));
                                }
                                let bytes = std::mem::take(&mut *state.buffer.lock().unwrap());
                                if !bytes.is_empty() {
                                    return Some((Ok(bytes), (state, None)));
                                }
                                // If bytes is empty (e.g., 0-row batch wrote no IPC bytes), loop again to fetch next chunk!
                            }
                            Some(Err(e)) => {
                                state.guard.fail(format!("Stream error: {}", e));
                                tracing::error!("Stream error during DataFusion execution: {}", e);
                                return Some((Err(format!("Stream error: {}", e)), (state, None)));
                            }
                            None => {
                                state.finished = true;
                                if let Err(e) = state.writer.finish() {
                                    state.guard.fail(format!("IPC finish error: {}", e));
                                    tracing::error!("IPC finish error: {}", e);
                                    return Some((Err(format!("IPC finish error: {}", e)), (state, None)));
                                }
                                let bytes = std::mem::take(&mut *state.buffer.lock().unwrap());
                                if bytes.is_empty() {
                                    state.guard.mark_completed();
                                    return None;
                                } else {
                                    return Some((Ok(bytes), (state, None)));
                                }
                            }
                        }
                    }
                }
            );

            use bytes::Bytes;
            use futures::StreamExt;
            let byte_stream = stream_body.map(|result: Result<Vec<u8>, String>| {
                result.map(Bytes::from).map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
            });

            // Arrow is streamed lazily to the client, so the scan metrics aren't
            // final at header time; report best-effort (may be 0 for streamed results).
            let (rows_scanned, bytes_scanned) = collect_scan_metrics(&plan);
            Ok((
                StatusCode::OK,
                [
                    ("content-type", "application/vnd.apache.arrow.stream"),
                    ("x-rows-scanned", &rows_scanned.to_string()),
                    ("x-bytes-scanned", &bytes_scanned.to_string()),
                ],
                axum::body::Body::from_stream(byte_stream),
            ).into_response())
        }
        _ => {
            let task_ctx = ctx.task_ctx();
            let batches = match datafusion::physical_plan::collect(Arc::clone(&plan), task_ctx).await {
                Ok(b) => b,
                Err(e) => {
                    let msg = format!("Query execution error: {}", e);
                    guard.fail(msg.clone());
                    return Err(msg);
                }
            };

            guard.record_execution(exec_start.elapsed());

            // Plan has fully executed — scan metrics are now populated.
            let (rows_scanned, bytes_scanned) = collect_scan_metrics(&plan);

            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            guard.rows = total_rows;
            let elapsed = guard.elapsed();
            guard.mark_completed();

            let num_cols = batches.first().map_or(0, |b| b.num_columns());

            let columns: Vec<String> = batches.first().map_or_else(Vec::new, |b| {
                b.schema().fields().iter().map(|f| f.name().clone()).collect()
            });

            let mut rows = Vec::<Vec<serde_json::Value>>::with_capacity(total_rows);
            for batch in &batches {
                // Pre-resolve array types downcasting outside the row loop!
                let resolved_cols: Vec<ResolvedArray> = (0..num_cols)
                    .map(|col_idx| ResolvedArray::new(batch.column(col_idx).as_ref()))
                    .collect();

                for row_idx in 0..batch.num_rows() {
                    let mut row = Vec::with_capacity(num_cols);
                    for col in &resolved_cols {
                        row.push(col.to_json(row_idx));
                    }
                    rows.push(row);
                }
            }

            Ok(Json(QueryResponse {
                columns,
                rows,
                row_count: total_rows,
                elapsed_ms: elapsed.as_secs_f64() * 1000.0,
                rows_scanned,
                bytes_scanned,
            }).into_response())
        }
    }
}

/// Resolved Arrow array for zero-overhead per-row access (avoids per-cell dynamic downcasting).
enum ResolvedArray<'a> {
    Float32(&'a arrow::array::Float32Array),
    Float64(&'a arrow::array::Float64Array),
    Int32(&'a arrow::array::Int32Array),
    Int64(&'a arrow::array::Int64Array),
    UInt8(&'a arrow::array::UInt8Array),
    UInt16(&'a arrow::array::UInt16Array),
    UInt32(&'a arrow::array::UInt32Array),
    UInt64(&'a arrow::array::UInt64Array),
    String(&'a arrow::array::StringArray),
    TimestampSecond(&'a arrow::array::TimestampSecondArray),
    TimestampMillisecond(&'a arrow::array::TimestampMillisecondArray),
    TimestampMicrosecond(&'a arrow::array::TimestampMicrosecondArray),
    TimestampNanosecond(&'a arrow::array::TimestampNanosecondArray),
    Boolean(&'a arrow::array::BooleanArray),
    DictU8String(&'a arrow::array::DictionaryArray<arrow::datatypes::UInt8Type>),
    DictU16String(&'a arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>),
    DictU32String(&'a arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>),
    List(&'a arrow::array::ListArray),
    /// Needed for GeoArrow coordinates: a polygon bottoms out in
    /// `FixedSizeList<f64, 2>`, and without this arm every (x, y) pair
    /// serializes as null while the surrounding list nesting looks correct.
    FixedSizeList(&'a arrow::array::FixedSizeListArray),
    Other(#[allow(dead_code)] &'a dyn arrow::array::Array),
}

impl<'a> ResolvedArray<'a> {
    fn new(array: &'a dyn arrow::array::Array) -> Self {
        use arrow::datatypes::{DataType, TimeUnit};
        match array.data_type() {
            DataType::Float32 => Self::Float32(array.as_any().downcast_ref().unwrap()),
            DataType::Float64 => Self::Float64(array.as_any().downcast_ref().unwrap()),
            DataType::Int32 => Self::Int32(array.as_any().downcast_ref().unwrap()),
            DataType::Int64 => Self::Int64(array.as_any().downcast_ref().unwrap()),
            DataType::UInt8 => Self::UInt8(array.as_any().downcast_ref().unwrap()),
            DataType::UInt16 => Self::UInt16(array.as_any().downcast_ref().unwrap()),
            DataType::UInt32 => Self::UInt32(array.as_any().downcast_ref().unwrap()),
            DataType::UInt64 => Self::UInt64(array.as_any().downcast_ref().unwrap()),
            DataType::Utf8 => Self::String(array.as_any().downcast_ref().unwrap()),
            DataType::Boolean => Self::Boolean(array.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Second, _) => Self::TimestampSecond(array.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Millisecond, _) => Self::TimestampMillisecond(array.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Self::TimestampMicrosecond(array.as_any().downcast_ref().unwrap()),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => Self::TimestampNanosecond(array.as_any().downcast_ref().unwrap()),
            DataType::List(_) => Self::List(array.as_any().downcast_ref().unwrap()),
            DataType::FixedSizeList(..) => Self::FixedSizeList(array.as_any().downcast_ref().unwrap()),
            DataType::Dictionary(k, _) => {
                match k.as_ref() {
                    DataType::UInt8 => Self::DictU8String(array.as_any().downcast_ref().unwrap()),
                    DataType::UInt16 => Self::DictU16String(array.as_any().downcast_ref().unwrap()),
                    DataType::UInt32 => Self::DictU32String(array.as_any().downcast_ref().unwrap()),
                    _ => Self::Other(array),
                }
            }
            _ => Self::Other(array),
        }
    }

    fn to_json(&self, idx: usize) -> serde_json::Value {
        use arrow::array::Array;
        match self {
            Self::Float32(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::Float64(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::Int32(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::Int64(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::UInt8(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::UInt16(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::UInt32(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::UInt64(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::String(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::Boolean(a) => if a.is_null(idx) { serde_json::Value::Null } else { serde_json::json!(a.value(idx)) },
            Self::DictU8String(a) => {
                if a.is_null(idx) { 
                    serde_json::Value::Null 
                } else if let Some(values) = a.values().as_any().downcast_ref::<arrow::array::StringArray>() {
                    let key = a.keys().value(idx);
                    serde_json::json!(values.value(key as usize))
                } else {
                    serde_json::Value::Null
                }
            }
            Self::DictU16String(a) => {
                if a.is_null(idx) { 
                    serde_json::Value::Null 
                } else if let Some(values) = a.values().as_any().downcast_ref::<arrow::array::StringArray>() {
                    let key = a.keys().value(idx);
                    serde_json::json!(values.value(key as usize))
                } else {
                    serde_json::Value::Null
                }
            }
            Self::DictU32String(a) => {
                if a.is_null(idx) { 
                    serde_json::Value::Null 
                } else if let Some(values) = a.values().as_any().downcast_ref::<arrow::array::StringArray>() {
                    let key = a.keys().value(idx);
                    serde_json::json!(values.value(key as usize))
                } else {
                    // Fallback for non-string dictionary mappings (e.g. embeddings)
                    serde_json::Value::Null
                }
            }
            Self::TimestampSecond(a) => {
                if a.is_null(idx) { return serde_json::Value::Null; }
                format_ts_seconds(a.value(idx))
            }
            Self::TimestampMillisecond(a) => {
                if a.is_null(idx) { return serde_json::Value::Null; }
                format_ts_seconds(a.value(idx).div_euclid(1_000))
            }
            Self::TimestampMicrosecond(a) => {
                if a.is_null(idx) { return serde_json::Value::Null; }
                format_ts_seconds(a.value(idx).div_euclid(1_000_000))
            }
            Self::TimestampNanosecond(a) => {
                if a.is_null(idx) { return serde_json::Value::Null; }
                format_ts_seconds(a.value(idx).div_euclid(1_000_000_000))
            }
            Self::List(a) => {
                if a.is_null(idx) { return serde_json::Value::Null; }
                // Emit a JSON array; recurse element-wise so inner scalars
                // (int/float/utf8/…) serialize with their normal handling.
                let inner = a.value(idx);
                let resolved = ResolvedArray::new(inner.as_ref());
                let items: Vec<serde_json::Value> =
                    (0..inner.len()).map(|i| resolved.to_json(i)).collect();
                serde_json::Value::Array(items)
            }
            Self::FixedSizeList(a) => {
                if a.is_null(idx) { return serde_json::Value::Null; }
                let inner = a.value(idx);
                let resolved = ResolvedArray::new(inner.as_ref());
                let items: Vec<serde_json::Value> =
                    (0..inner.len()).map(|i| resolved.to_json(i)).collect();
                serde_json::Value::Array(items)
            }
            Self::Other(_) => serde_json::Value::Null,
        }
    }
}


/// Format an epoch-seconds value as "YYYY-MM-DD HH:MM:SS UTC" JSON string.
/// Shared by all Timestamp arms (sub-second units are floored to seconds).
fn format_ts_seconds(secs: i64) -> serde_json::Value {
    let days = secs.div_euclid(86400);
    let day_secs = secs.rem_euclid(86400);
    let h = day_secs / 3600;
    let m = (day_secs % 3600) / 60;
    let s = day_secs % 60;
    let (y, mo, d) = civil_from_days(days);
    serde_json::json!(format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02} UTC", y, mo, d, h, m, s))
}

/// Convert days since Unix epoch to (year, month, day).
/// Uses Howard Hinnant's algorithm from <https://howardhinnant.github.io/date_algorithms.html>
pub fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;                       // day of era
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // year of era
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);        // day of year
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as i64, d as i64)
}

// ─── GET /list-files — list files by prefix/suffix for streaming shard discovery ───

/// Query parameters for GET /list-files.
#[derive(Debug, Deserialize)]
pub struct ListFilesParams {
    /// Directory prefix to list within (relative to FLEXDB_DATA_DIR root)
    #[serde(default)]
    pub prefix: String,
    /// File suffix filter (e.g. ".gfb.gz", ".mfb.gz")
    #[serde(default = "default_suffix")]
    pub suffix: String,
}

fn default_suffix() -> String {
    ".gz".into()
}

/// GET /list-files — discover shard files in GCS for streaming datasets.
///
/// Uses the root FlexStore (from FLEXDB_DATA_DIR) to list files matching
/// the given prefix and suffix. Returns JSON array of relative file paths.
pub async fn handle_list_files(
    State(state): State<Arc<AppState>>,
    Query(params): Query<ListFilesParams>,
) -> Response {
    let store = match &state.root_store {
        Some(s) => s,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "No root data store configured (set FLEXDB_DATA_DIR)",
                })),
            ).into_response();
        }
    };

    match store.list_files(&params.prefix, &params.suffix).await {
        Ok(files) => {
            tracing::debug!(
                "list-files: prefix={}, suffix={}, found={}",
                params.prefix, params.suffix, files.len(),
            );
            Json(files).into_response()
        }
        Err(e) => {
            tracing::error!("list-files error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "error": format!("Failed to list files: {}", e),
                })),
            ).into_response()
        }
    }
}

// ─── GET /data/*path — proxy raw data files from GCS for in-browser decoding ───

/// GET /data/*path — serve raw GCS files as octet-stream.
///
/// Enables FlexQL to fetch streaming shard files for in-browser GFB/MFB decoding.
/// The path is resolved relative to FLEXDB_DATA_DIR root.
pub async fn handle_data_proxy(
    State(state): State<Arc<AppState>>,
    AxumPath(file_path): AxumPath<String>,
) -> Response {
    let store = match &state.root_store {
        Some(s) => s,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "error": "No root data store configured (set FLEXDB_DATA_DIR)",
                })),
            ).into_response();
        }
    };

    match store.read(&file_path).await {
        Ok(bytes) => {
            let len = bytes.len();
            tracing::debug!(
                "data-proxy: path={}, size={}",
                file_path, len,
            );

            // Determine Content-Type from extension
            let content_type = if file_path.ends_with(".json") {
                "application/json"
            } else {
                "application/octet-stream"
            };

            (
                StatusCode::OK,
                [
                    ("content-type", content_type),
                    ("content-length", &len.to_string()),
                    ("cache-control", "no-cache"),
                ],
                axum::body::Body::from(bytes), // zero-copy: Bytes → Body without .to_vec()
            ).into_response()
        }
        Err(e) => {
            // Return 204 (not 404) for missing files — matches the client
            // data proxy pattern so polling probes don't log red console errors
            tracing::debug!("data-proxy: not found: {} ({})", file_path, e);
            StatusCode::NO_CONTENT.into_response()
        }
    }
}



#[cfg(test)]
mod tests {
    use super::*;

    /// A query that errored reports "error" even if it also reached the end;
    /// one dropped before finishing (client went away) reports "cancelled".
    #[test]
    fn completion_status_covers_error_ok_and_cancelled() {
        assert_eq!(completion_status(true, true), "error");
        assert_eq!(completion_status(true, false), "error");
        assert_eq!(completion_status(false, true), "ok");
        assert_eq!(completion_status(false, false), "cancelled");
    }

    /// Long SQL is cut for the log line, on a character boundary.
    #[test]
    fn truncate_sql_keeps_short_sql_and_cuts_long_sql_safely() {
        assert_eq!(truncate_sql("SELECT 1", 100), "SELECT 1");
        let cut = truncate_sql(&"é".repeat(10), 5);
        assert_eq!(cut, format!("{}…", "é".repeat(5)));
        assert_eq!(truncate_sql("SELECT  *\n  FROM t", 100), "SELECT * FROM t");
    }

    fn node(path: &str, children: Vec<CatalogTreeNode>) -> CatalogTreeNode {
        CatalogTreeNode {
            path: path.to_string(),
            schema: None,
            error: None,
            datasets: 0,
            views: 0,
            children,
        }
    }

    /// Ids must not change between processes — the UI caches them from
    /// /catalog/files and uses them on a later request.
    #[test]
    fn path_id_is_stable_and_distinct() {
        assert_eq!(path_id("gs://bucket/a.yaml"), path_id("gs://bucket/a.yaml"));
        assert_ne!(path_id("gs://bucket/a.yaml"), path_id("gs://bucket/b.yaml"));
        assert_eq!(path_id("gs://bucket/a.yaml").len(), 16);
    }

    /// Every catalog file in the include tree — at any depth — must end up in
    /// the list, each addressable by its own id.
    #[test]
    fn flatten_collects_the_whole_include_tree() {
        let tree = node("gs://b/root.yaml", vec![
            node("gs://b/child-a.yaml", vec![node("gs://b/grandchild.yaml", vec![])]),
            node("gs://b/child-b.yaml", vec![]),
        ]);

        let mut files = Vec::new();
        flatten_catalog_tree(&tree, &mut files);

        let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, vec![
            "gs://b/root.yaml",
            "gs://b/child-a.yaml",
            "gs://b/grandchild.yaml",
            "gs://b/child-b.yaml",
        ]);
        assert!(files.iter().all(|f| f.kind == "catalog"));
        assert!(files.iter().all(|f| f.id == path_id(&f.path)));
    }

    /// `allowed` is the security boundary for /catalog/source: it must hold
    /// every listed path and nothing else. A path the catalog never references
    /// — another bucket, or a local file — must not be readable.
    #[test]
    fn allowed_set_matches_the_listing_exactly() {
        let mut files = Vec::new();
        flatten_catalog_tree(&node("gs://b/root.yaml", vec![node("gs://b/c.yaml", vec![])]), &mut files);
        let allowed: std::collections::HashSet<String> =
            files.iter().map(|f| f.path.clone()).collect();
        let cf = CatalogFiles { files, allowed };

        assert!(cf.allowed.contains("gs://b/root.yaml"));
        assert!(cf.allowed.contains("gs://b/c.yaml"));
        assert_eq!(cf.allowed.len(), cf.files.len());

        assert!(!cf.allowed.contains("gs://other-bucket/secrets.yaml"));
        assert!(!cf.allowed.contains("/proc/self/environ"));
        assert!(!cf.allowed.contains("/etc/passwd"));
    }
}
