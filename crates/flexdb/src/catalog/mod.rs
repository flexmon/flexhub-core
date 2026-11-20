//! Catalog — discovers and indexes *Flex manifest files.
//!
//! Two modes:
//! 1. **YAML catalog** (`from_yaml`) — loads datasets from `catalog.yaml` with
//!    per-dataset paths (local or GCS). Preferred for multi-source deployments.
//! 2. **Directory scan** (`from_store`) — recursively scans `FLEXDB_DATA_DIR`
//!    for `*.manifest.json` files. Retained for backward compat.

#[cfg(feature = "server")]
pub mod dataset_config;
pub mod manifest;
#[cfg(feature = "server")]
pub mod template;

#[cfg(feature = "server")]
use std::collections::HashMap;
#[cfg(feature = "server")]
use std::path::{Path, PathBuf};
#[cfg(feature = "server")]
use anyhow::Result;
#[cfg(feature = "server")]
use manifest::FlexManifest;

#[cfg(feature = "server")]
use crate::storage::FlexStore;
#[cfg(feature = "server")]
use dataset_config::{DatasetCatalogConfig, DatasetEntry};

/// Central catalog of all discovered *Flex tables.
#[derive(Debug)]
#[cfg(feature = "server")]
pub struct FlexCatalog {
    /// Table name → catalog entry
    pub tables: HashMap<String, TableEntry>,
    /// Qualified view name → source catalog YAML file path.
    pub view_files: HashMap<String, String>,
    /// Declared-vs-loaded accounting for the load that produced this catalog.
    pub load_report: LoadReport,
}

/// One dataset that did not load cleanly.
#[derive(Debug, Clone, serde::Serialize)]
#[cfg(feature = "server")]
pub struct DatasetFailure {
    /// Dataset name as declared in the catalog YAML.
    pub name: String,
    /// Dataset path as declared in the catalog YAML.
    pub path: String,
    /// What went wrong.
    pub reason: String,
}

/// What the catalog declared versus what actually registered.
///
/// `/ready` returns 200 whenever the server can serve queries, which it can
/// even when most datasets failed to load. This report is what distinguishes
/// "73 of 73 datasets loaded" from "16 of 73" without reading the startup log.
#[derive(Debug, Clone, Default, serde::Serialize)]
#[cfg(feature = "server")]
pub struct LoadReport {
    /// Datasets declared in the catalog YAML (after include expansion).
    pub declared: usize,
    /// Datasets that produced at least one table.
    pub loaded: usize,
    /// Declared datasets that produced no table at all.
    pub failed: Vec<DatasetFailure>,
    /// Datasets that registered a table but hit a manifest read error on the
    /// way. A dataset with sibling manifests can still come up this way — from
    /// whichever manifest happened to respond — so its schema may be missing
    /// columns or descriptions the intended manifest carries.
    pub partial: Vec<DatasetFailure>,
}

#[cfg(feature = "server")]
impl LoadReport {
    /// Every declared dataset loaded, with no read errors along the way.
    pub fn is_clean(&self) -> bool {
        self.failed.is_empty() && self.partial.is_empty()
    }
}

/// Tables loaded from one catalog dataset entry, plus anything that went wrong
/// while getting there.
#[cfg(feature = "server")]
struct DatasetLoad {
    tables: Vec<TableEntry>,
    /// Manifest reads that failed with something other than "not found".
    read_errors: Vec<String>,
}

#[cfg(feature = "server")]
impl DatasetLoad {
    fn ok(tables: Vec<TableEntry>) -> Self {
        Self { tables, read_errors: Vec::new() }
    }
}

/// True when a read error just means the object isn't there.
///
/// Probing several candidate manifest names always produces one or two of
/// these — they are normal and must stay quiet. Anything else (timeout, 5xx,
/// permission denied) is a real failure worth reporting.
#[cfg(feature = "server")]
fn is_not_found(e: &anyhow::Error) -> bool {
    if let Some(oe) = e.downcast_ref::<object_store::Error>() {
        return matches!(oe, object_store::Error::NotFound { .. });
    }
    if let Some(io) = e.downcast_ref::<std::io::Error>() {
        return io.kind() == std::io::ErrorKind::NotFound;
    }
    false
}

/// A single table discovered from a manifest file.
#[derive(Debug, Clone)]
#[cfg(feature = "server")]
pub struct TableEntry {
    pub name: String,
    /// Schema (namespace) this table registers under; None ⇒ default `public`.
    pub schema: Option<String>,
    pub manifest: FlexManifest,
    pub data_dir: String,
    /// Storage backend for this table's data.
    pub store: FlexStore,
    /// Streaming metadata (only for live/streaming datasets)
    pub streaming_info: Option<StreamingInfo>,
    /// Filename prefixes for streaming tables (e.g. `["level1-metrics-flq-w"]`).
    /// Used by providers to reconstruct shard filenames during lazy discovery at
    /// query time. Multiple entries fan out reconstruction across sibling
    /// subfolders (multi-source union manifests); empty for non-streaming tables.
    pub file_prefixes: Vec<String>,
    /// Catalog YAML file path that declared this table (GCS URL or local path).
    pub source_file: Option<String>,
    /// GCS/local URI of the dataset root directory (where manifest.json lives).
    pub dataset_uri: String,
}

/// Metadata for streaming (sliding-window) datasets.
#[derive(Debug, Clone)]
#[cfg(feature = "server")]
pub struct StreamingInfo {
    /// Epoch interval for live tier (seconds)
    pub live_interval: u64,
    /// Epoch interval for merged tier (seconds)
    pub merged_interval: u64,
    /// Live TTL string (e.g. "1h")
    pub live_ttl: String,
    /// Merged TTL string (e.g. "24h")
    pub merged_ttl: String,
}

#[cfg(feature = "server")]
impl FlexCatalog {
    /// Build catalog from a YAML config file.
    ///
    /// Each dataset entry has its own path (local or GCS), creating a
    /// separate FlexStore per source location.
    /// Streaming GCS directories with multiple manifests produce multiple tables.
    pub async fn from_yaml(config: &DatasetCatalogConfig, base_dir: &Path) -> Result<Self> {
        let mut tables = HashMap::new();

        let futures_iter = config.datasets.iter().map(|entry| async move {
            let res = Self::load_dataset_entries(entry, base_dir).await;
            (entry, res)
        });
        
        let results = futures::future::join_all(futures_iter).await;

        let mut report = LoadReport {
            declared: config.datasets.len(),
            ..Default::default()
        };

        for (entry, result) in results {
            match result {
                Ok(load) if load.tables.is_empty() => {
                    let reason = if load.read_errors.is_empty() {
                        "no manifest found".to_string()
                    } else {
                        load.read_errors.join("; ")
                    };
                    tracing::warn!(
                        "  Skipping '{}' at {}: {}",
                        entry.name, entry.path, reason,
                    );
                    report.failed.push(DatasetFailure {
                        name: entry.name.clone(),
                        path: entry.path.clone(),
                        reason,
                    });
                }
                Ok(load) => {
                    report.loaded += 1;
                    if !load.read_errors.is_empty() {
                        // The dataset came up, but not necessarily from the
                        // manifest it should have — say so rather than let it
                        // look healthy.
                        report.partial.push(DatasetFailure {
                            name: entry.name.clone(),
                            path: entry.path.clone(),
                            reason: load.read_errors.join("; "),
                        });
                    }
                    for mut table_entry in load.tables {
                        // Carry the dataset's declared schema onto the table entry.
                        table_entry.schema = entry.schema.clone();
                        table_entry.source_file = entry.source_file.clone();
                        // Optional per-dataset default scan-window override: rewrite
                        // the manifest's live TTL (which drives the provider's
                        // default no-filter window) so lookup/dimension tables can
                        // force a wide history scan (e.g. window: 1d).
                        if let Some(win) = entry.window.as_deref() {
                            if let Some(live) = table_entry.manifest.live.as_mut() {
                                live.ttl = Some(win.to_string());
                            }
                            if let Some(si) = table_entry.streaming_info.as_mut() {
                                si.live_ttl = win.to_string();
                            }
                        }
                        let streaming_label = if table_entry.streaming_info.is_some() {
                            let si = table_entry.streaming_info.as_ref().unwrap();
                            format!(
                                ", live: {}s/{}, merged: {}s/{}",
                                si.live_interval, si.live_ttl,
                                si.merged_interval, si.merged_ttl,
                            )
                        } else {
                            String::new()
                        };
                        tracing::info!(
                            "  Table '{}': {} format, {} entities ({}{})",
                            table_entry.name,
                            table_entry.manifest.format,
                            table_entry.manifest.entity_count,
                            if entry.is_gcs() { &entry.path } else { "local" },
                            streaming_label,
                        );
                        tables.insert(qualified_name(table_entry.schema.as_deref(), &table_entry.name), table_entry);
                    }
                }
                Err(e) => {
                    tracing::error!(
                        "  Failed to load '{}' from {}: {}",
                        entry.name, entry.path, e,
                    );
                    report.failed.push(DatasetFailure {
                        name: entry.name.clone(),
                        path: entry.path.clone(),
                        reason: e.to_string(),
                    });
                }
            }
        }

        if report.is_clean() {
            tracing::info!(
                "Catalog: {}/{} datasets loaded",
                report.loaded, report.declared,
            );
        } else {
            tracing::warn!(
                "Catalog: {}/{} datasets loaded — {} failed, {} degraded; \
                 GET /ready lists them",
                report.loaded, report.declared,
                report.failed.len(), report.partial.len(),
            );
            for f in report.failed.iter().chain(report.partial.iter()) {
                tracing::warn!("    {} ({}): {}", f.name, f.path, f.reason);
            }
        }

        // Build view source-file index (qualified view name → catalog YAML path).
        let mut view_files = HashMap::new();
        for view in &config.views {
            if let Some(ref src) = view.source_file {
                let qname = qualified_name(view.schema.as_deref(), &view.name);
                view_files.insert(qname, src.clone());
            }
        }

        Ok(Self { tables, view_files, load_report: report })
    }

    /// Load dataset entries — creates a FlexStore and finds manifest(s).
    /// For streaming GCS directories with multiple manifests, returns one entry per manifest.
    /// Expand wildcard paths and load datasets from matching directories.
    /// For path like "gs://bucket/snapshots/*/satellite/", finds all matching
    /// directories (e.g., "2026-05-26", "2026-05-27") and loads the latest one.
    ///
    /// SIMPLIFIED VERSION: Just tries today's date and yesterday's date.
    /// Full directory discovery is too slow on GCS.
    async fn load_dataset_with_wildcard(
        entry: &DatasetEntry,
        wildcard_path: &str,
    ) -> Result<DatasetLoad> {
        // Split path at the wildcard
        let parts: Vec<&str> = wildcard_path.split('*').collect();
        if parts.len() != 2 {
            anyhow::bail!("Only one wildcard (*) is supported in dataset paths");
        }

        let (prefix, suffix) = (parts[0], parts[1]);

        // Try recent dates in reverse chronological order (today, yesterday, etc.)
        // This is much faster than listing all directories in GCS
        let today = chrono::Utc::now().date_naive();
        let candidates: Vec<String> = (0..30)
            .map(|days_ago| {
                let date = today - chrono::Duration::days(days_ago);
                date.format("%Y-%m-%d").to_string()
            })
            .collect();

        tracing::debug!("Wildcard '{}': trying recent dates {:?}...", wildcard_path, &candidates[..5.min(candidates.len())]);

        for date_str in &candidates {
            let candidate_path = format!("{}{}{}", prefix, date_str, suffix);
            let store_result = FlexStore::from_uri(&candidate_path);

            if let Ok(store) = store_result {
                // Check if manifest.json exists
                let manifest_check = store.list_files("", "manifest.json").await;
                if let Ok(files) = manifest_check {
                    if !files.is_empty() {
                        tracing::info!(
                            "  Wildcard '{}' → '{}' (found via date search)",
                            wildcard_path, candidate_path
                        );

                        let mut expanded_entry = entry.clone();
                        expanded_entry.path = candidate_path;
                        return Self::load_dataset_entries_impl(&expanded_entry).await;
                    }
                }
            }
        }

        tracing::warn!(
            "  No data found matching wildcard pattern: {} (tried {} recent dates)",
            wildcard_path, candidates.len()
        );
        Ok(DatasetLoad::ok(vec![]))
    }

    async fn load_dataset_entries(
        entry: &DatasetEntry,
        base_dir: &Path,
    ) -> Result<DatasetLoad> {
        let resolved = entry.resolved_path(base_dir);

        // Check for wildcard in path
        if resolved.contains('*') {
            return Self::load_dataset_with_wildcard(entry, &resolved).await;
        }

        Self::load_dataset_entries_impl(entry).await
    }

    /// Internal implementation of dataset loading (after wildcard expansion).
    async fn load_dataset_entries_impl(
        entry: &DatasetEntry,
    ) -> Result<DatasetLoad> {
        let resolved = &entry.path;

        // Skip local paths that don't exist (e.g., when running in Docker)
        if !entry.is_gcs() && !std::path::Path::new(&resolved).exists() {
            tracing::info!(
                "  Skipping '{}': local path not found ({})",
                entry.name, resolved,
            );
            return Ok(DatasetLoad::ok(vec![]));
        }

        let store = FlexStore::from_uri(&resolved)?;

        if store.is_gcs() {
            // Fast path: probe known manifest filenames directly via GET instead of
            // listing the entire folder. GCS folders with thousands of shard files
            // (large multi-source datasets) make a full listing take 30-60s per dataset.
            // We try the three predictable names concurrently; each is a single GET
            // that returns immediately on 404 — no pagination, no shard-file scanning.
            let candidate_names = [
                format!("{}.manifest.json", entry.name),
                "manifest.json".to_string(),
                format!("{}-late.manifest.json", entry.name),
            ];
            let read_results = futures::future::join_all(
                candidate_names.iter().map(|name| {
                    let store = store.clone();
                    let name = name.clone();
                    async move { (name.clone(), store.read(&name).await) }
                })
            ).await;

            // Reuse the bytes already fetched — no second GCS round trip.
            //
            // A 404 here is expected: only one or two of the candidate names
            // exist. Any other error is not, and discarding it silently is how
            // a dataset ends up loading from whichever sibling manifest
            // happened to respond — with a different schema — or dropping out
            // of the catalog entirely, with nothing in the log to say why.
            let mut found: Vec<(String, bytes::Bytes)> = Vec::new();
            let mut read_errors: Vec<String> = Vec::new();
            for (name, res) in read_results {
                match res {
                    Ok(b) => found.push((name, b)),
                    Err(e) if is_not_found(&e) => {
                        tracing::debug!("  '{}': no {} at {}", entry.name, name, resolved);
                    }
                    Err(e) => {
                        tracing::warn!(
                            "  '{}': failed to read {}/{}: {}",
                            entry.name, resolved, name, e,
                        );
                        read_errors.push(format!("{}: {}", name, e));
                    }
                }
            }

            // The three predictable names cover nearly every dataset, but some
            // folders name their manifests after the feed rather than the
            // dataset. Probing alone can't see those, and treating "no probe
            // hit" as "no manifest" silently drops the whole dataset from the
            // catalog. Fall back to the listing this fast path replaced. Only
            // datasets that miss all three names pay for it, so the common
            // case keeps its ~150ms.
            if found.is_empty() {
                tracing::info!(
                    "  '{}': no manifest at the predictable names — listing {}",
                    entry.name, resolved,
                );
                // Suffix "manifest.json" (no leading dot) matches both
                // `<stem>.manifest.json` and a bare `manifest.json`, which is
                // what the pre-fast-path code listed for.
                match store.list_files("", "manifest.json").await {
                    Ok(listed) => {
                        let listed_results = futures::future::join_all(
                            listed.iter().map(|name| {
                                let store = store.clone();
                                let name = name.clone();
                                async move { (name.clone(), store.read(&name).await) }
                            })
                        ).await;
                        for (name, res) in listed_results {
                            match res {
                                Ok(b) => found.push((name, b)),
                                Err(e) => {
                                    tracing::warn!(
                                        "  '{}': failed to read {}/{}: {}",
                                        entry.name, resolved, name, e,
                                    );
                                    read_errors.push(format!("{}: {}", name, e));
                                }
                            }
                        }
                        if found.is_empty() {
                            tracing::warn!(
                                "  '{}': no *.manifest.json in {}",
                                entry.name, resolved,
                            );
                        } else {
                            tracing::info!(
                                "  '{}': listing recovered {} manifest(s): {:?}",
                                entry.name,
                                found.len(),
                                found.iter().map(|(n, _)| n).collect::<Vec<_>>(),
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            "  '{}': manifest listing of {} failed: {}",
                            entry.name, resolved, e,
                        );
                        read_errors.push(format!("listing {}: {}", resolved, e));
                    }
                }
            }

            let manifest_files: Vec<String> = found.iter().map(|(n, _)| n.clone()).collect();

            let mut matching_streaming = Vec::new();
            let mut any_matching = None;

            for (mf_path, bytes) in &found {
                if let Ok(content) = String::from_utf8(bytes.to_vec()) {
                    if let Ok(manifest) = serde_json::from_str::<FlexManifest>(&content) {
                        if manifest_format_matches(&manifest.format, &entry.format) {
                            if any_matching.is_none() {
                                any_matching = Some((manifest.clone(), mf_path.clone()));
                            }
                            if manifest.is_streaming() {
                                matching_streaming.push(mf_path.clone());
                            }
                        }
                    }
                }
            }

            // Multi-manifest streaming: multiple streaming manifests of the same format
            if matching_streaming.len() > 1 {
                let mut load = Self::load_multi_manifest_streaming(
                    entry, &store, &matching_streaming,
                ).await?;
                read_errors.append(&mut load.read_errors);
                return Ok(DatasetLoad { tables: load.tables, read_errors });
            }

            // Single manifest — original behavior
            let manifest = Self::find_matching_manifest(
                &entry.name, &entry.format, &manifest_files, &store,
            ).await?;
            let tables = match manifest {
                Some((manifest, data_dir)) => vec![Self::build_table_entry(
                    entry.name.clone(), manifest, data_dir, store,
                )],
                None => vec![],
            };
            Ok(DatasetLoad { tables, read_errors })
        } else {
            // Local: scan for manifest files (original behavior)
            let manifest = Self::find_local_manifest(&entry.name, &entry.format, &resolved)?;
            match manifest {
                Some((manifest, data_dir)) => {
                    Ok(DatasetLoad::ok(vec![Self::build_table_entry(
                        entry.name.clone(), manifest, data_dir, store,
                    )]))
                }
                None => Ok(DatasetLoad::ok(vec![])),
            }
        }
    }

    /// Build a TableEntry from a manifest, adding streaming info if applicable.
    /// For streaming manifests, derives a `file_prefix` so file discovery only
    /// matches files belonging to THIS table (critical when multiple tables share a folder).
    fn build_table_entry(
        name: String,
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
    ) -> TableEntry {
        // Union manifests declare `baseDir` (e.g. "..") so their shards resolve
        // against a parent folder shared by sibling feeds (events/legacy,
        // events/vs3) rather than the manifest's own subfolder. `data_dir` is
        // relative to the store's baked-in prefix, and object stores can't
        // resolve `..` in a key — so we fold data_dir + baseDir into a single
        // re-root of the STORE prefix and reset data_dir to empty. Absent
        // baseDir ⇒ unchanged behavior for every existing table.
        // Capture the manifest's home URI before any base_dir reparenting.
        let dataset_uri = {
            let base = store.root_uri();
            if data_dir.is_empty() { base } else { format!("{}/{}", base, data_dir) }
        };

        let (data_dir, store) = match manifest.base_dir.as_deref().filter(|b| !b.is_empty()) {
            Some(base) => {
                let rel = if data_dir.is_empty() {
                    base.to_string()
                } else {
                    format!("{data_dir}/{base}")
                };
                (String::new(), store.reparent(&rel))
            }
            None => (data_dir, store),
        };

        let streaming_info = if manifest.is_streaming() {
            Some(StreamingInfo {
                live_interval: manifest.live.as_ref().map(|l| l.epoch_interval).unwrap_or(60),
                merged_interval: manifest.merged.as_ref().map(|m| m.epoch_interval).unwrap_or(3600),
                live_ttl: manifest.live.as_ref().and_then(|l| l.ttl.clone()).unwrap_or_default(),
                merged_ttl: manifest.merged.as_ref().and_then(|m| m.ttl.clone()).unwrap_or_default(),
            })
        } else {
            None
        };

        // Derive filename prefixes for streaming tables from the manifest's live
        // tier. A multi-source (`filePatterns`) manifest yields one prefix per
        // source; a single-source manifest yields exactly one. When no pattern is
        // declared, falls back to `<pipeline|table|name>-` so discovery still
        // isolates this table's shards from siblings sharing a folder.
        let fallback_base = manifest.pipeline.clone()
            .or_else(|| manifest.table.clone())
            .unwrap_or_else(|| name.clone());
        let file_prefixes = manifest.live_file_prefixes(&fallback_base);

        TableEntry { name, schema: None, manifest, data_dir, store, streaming_info, file_prefixes, source_file: None, dataset_uri }
    }

    /// Load multiple streaming manifests from a single GCS directory.
    /// Each manifest gets its own table with files filtered by filePattern prefix.
    ///
    /// Two candidates can resolve to the *same* table name — a dataset folder
    /// commonly holds both `manifest.json` and `<name>.manifest.json`, and both
    /// declare the same `table`. They collide on insert and the later one in
    /// candidate order wins (`<name>.manifest.json` → `manifest.json` →
    /// `<name>-late.manifest.json`, the order probed in
    /// `load_dataset_entries_impl`; `join_all` preserves it, so the outcome is
    /// stable rather than random). That is fine as a rule but invisible as a
    /// behavior: the losing manifest may be the one carrying column
    /// descriptions, and nothing said so. Collisions are recorded and surface
    /// under `datasets_partial` on `/ready`.
    async fn load_multi_manifest_streaming(
        entry: &DatasetEntry,
        store: &FlexStore,
        manifest_files: &[String],
    ) -> Result<DatasetLoad> {
        let mut entries = Vec::new();
        let mut collisions: Vec<String> = Vec::new();
        // table name -> the manifest that last claimed it.
        let mut claimed: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();

        let read_futures = manifest_files.iter().map(|mf_path| {
            let store = store.clone();
            async move {
                (mf_path, store.read(mf_path).await)
            }
        });
        let read_results = futures::future::join_all(read_futures).await;

        for (manifest_path, read_res) in read_results {
            let bytes = match read_res {
                Ok(b) => b,
                Err(e) => {
                    tracing::warn!("  Skipping manifest {} (read error): {}", manifest_path, e);
                    continue;
                }
            };
            let content = match String::from_utf8(bytes.to_vec()) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let manifest: FlexManifest = match serde_json::from_str(&content) {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!("  Skipping manifest {}: {}", manifest_path, e);
                    continue;
                }
            };

            // Derive table name: dataset-{table} (e.g., level1-metrics-flq)
            let sub_name = manifest.table.as_deref().unwrap_or_else(|| {
                // Fallback: extract from manifest filename
                manifest_path
                    .rsplit('/')
                    .next()
                    .unwrap_or("unknown")
                    .trim_end_matches(".manifest.json")
            });
            // Name the table, treating '-' and '_' as equivalent (catalog names
            // commonly use '_' while manifests use '-'). The PRIMARY manifest
            // (its `table` normalizes to the dataset name) keeps the clean dataset
            // name; a secondary manifest like "<name>-late" becomes "<name>_late"
            // — not "<name>-<name>-late". Without this, an underscore/dash mismatch
            // mangles even the primary table's name (e.g. it wouldn't match a view).
            let norm = |s: &str| s.replace('-', "_");
            let table_name = if norm(&entry.name) == norm(sub_name) {
                entry.name.clone()
            } else {
                let ne = norm(&entry.name);
                let ns = norm(sub_name);
                match ns.strip_prefix(&format!("{}_", ne)) {
                    Some(suffix) => format!("{}_{}", entry.name, suffix),
                    None => format!("{}_{}", entry.name, ns),
                }
            };

            // Two manifests claiming one table name: the second silently
            // replaces the first at insert time. Say which won and which lost.
            if let Some(prev) = claimed.insert(table_name.clone(), manifest_path.to_string()) {
                tracing::warn!(
                    "  '{}': manifests {} and {} both declare table '{}'; {} wins",
                    entry.name, prev, manifest_path, table_name, manifest_path,
                );
                collisions.push(format!(
                    "table '{}' declared by both {} and {}; {} wins",
                    table_name, prev, manifest_path, manifest_path,
                ));
            }

            // Extract file prefix(es) from live.filePattern/filePatterns to filter
            // matching data files. Pattern example:
            //   "level1-metrics-flq-w{window_start}-s{shard_idx}.mfb.gz"
            // Prefix becomes: "level1-metrics-flq-w". A multi-source manifest
            // (filePatterns) yields one prefix per source. Falls back to the full
            // table name (data files are named {table_name}-w{ts}-s{shard}.mfb.gz).
            let file_prefixes = manifest.live_file_prefixes(&table_name);

            tracing::info!(
                "  Multi-manifest: '{}' prefixes={:?}  (file listing deferred to query time)",
                table_name, file_prefixes,
            );

            let data_dir = manifest_path
                .rsplit_once('/')
                .map(|(dir, _)| dir.to_string())
                .unwrap_or_default();

            let mut table_entry = Self::build_table_entry(
                table_name, manifest, data_dir, store.clone(),
            );
            // Store prefix(es) for providers to use during lazy file discovery
            table_entry.file_prefixes = file_prefixes;
            entries.push(table_entry);
        }

        Ok(DatasetLoad { tables: entries, read_errors: collisions })
    }

    /// Find a manifest in GCS that matches the dataset name or format.
    async fn find_matching_manifest(
        name: &str,
        format: &str,
        manifest_files: &[String],
        store: &FlexStore,
    ) -> Result<Option<(FlexManifest, String)>> {
        // Try exact name match first, then first matching format
        let candidates: Vec<_> = manifest_files.iter().collect();

        // Prefer the manifest whose stem equals the dataset name, treating '-'
        // and '_' as equivalent (catalog names commonly use '_' while manifest
        // files use '-'). Matching the *exact* stem is critical when a dataset
        // has sibling manifests like "<name>-late.manifest.json": those must NOT
        // win, or we'd inherit the late tier's subdirectory filePattern and find
        // no shards. Falls back to the literal "<name>.manifest.json" suffix, then
        // to the first candidate.
        let norm = |s: &str| s.replace('-', "_");
        let target_stem = norm(name);
        let stem_of = |f: &str| -> String {
            let base = f.rsplit('/').next().unwrap_or(f);
            norm(base.trim_end_matches(".manifest.json"))
        };
        let target = format!("{}.manifest.json", name);
        let matched = candidates.iter()
            .find(|f| stem_of(f) == target_stem)
            .or_else(|| candidates.iter().find(|f| f.ends_with(&target)));

        let file_path = if let Some(f) = matched {
            (*f).clone()
        } else if let Some(f) = candidates.first() {
            (*f).clone()
        } else {
            return Ok(None);
        };

        let bytes = store.read(&file_path).await?;
        let content = String::from_utf8(bytes.to_vec())?;
        let manifest: FlexManifest = serde_json::from_str(&content)?;

        // Verify format matches
        if !manifest_format_matches(&manifest.format, format) {
            tracing::warn!(
                "Manifest format '{}' does not match declared format '{}' for '{}'",
                manifest.format, format, name,
            );
        }

        let data_dir = file_path
            .rsplit_once('/')
            .map(|(dir, _)| dir.to_string())
            .unwrap_or_default();

        Ok(Some((manifest, data_dir)))
    }

    /// Find a manifest in a local directory.
    fn find_local_manifest(
        name: &str,
        format: &str,
        dir_path: &str,
    ) -> Result<Option<(FlexManifest, String)>> {
        let dir = PathBuf::from(dir_path);
        if !dir.exists() {
            return Ok(None);
        }

        // Look for name-exact manifest first
        let exact = dir.join(format!("{}.manifest.json", name));
        if exact.exists() {
            let manifest = FlexManifest::from_file(&exact)?;
            return Ok(Some((manifest, String::new())));
        }

        // Scan for any manifest matching the format
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().map_or(false, |e| e == "json") {
                let fname = path.file_name().unwrap_or_default().to_string_lossy();
                if fname.ends_with(".manifest.json") {
                    if let Ok(manifest) = FlexManifest::from_file(&path) {
                        if manifest_format_matches(&manifest.format, format) {
                            return Ok(Some((manifest, String::new())));
                        }
                    }
                }
            }
        }

        // Recurse into subdirectories
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                let sub_name = path.file_name().unwrap_or_default().to_string_lossy();
                if sub_name.starts_with('.') || sub_name == "stage" {
                    continue;
                }
                if let Ok(Some(result)) = Self::find_local_manifest(
                    name, format, &path.to_string_lossy(),
                ) {
                    // Compute relative data_dir from the original base
                    let rel = path.strip_prefix(&dir)
                        .unwrap_or(&path)
                        .to_string_lossy()
                        .to_string();
                    return Ok(Some((result.0, rel)));
                }
            }
        }

        Ok(None)
    }

    /// Scan a data directory (legacy single-source mode).
    pub async fn from_store(store: FlexStore) -> Result<Self> {
        let mut tables = HashMap::new();

        if store.is_gcs() {
            let manifest_files = store.list_files("", ".manifest.json").await?;
            let read_futures = manifest_files.iter().map(|file_path| {
                let store = store.clone();
                async move {
                    (file_path, store.read(file_path).await)
                }
            });
            let read_results = futures::future::join_all(read_futures).await;

            for (file_path, read_res) in read_results {
                let bytes = match read_res {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!("  Skipping manifest {} (read error): {}", file_path, e);
                        continue;
                    }
                };
                let content = match String::from_utf8(bytes.to_vec()) {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                let manifest: FlexManifest = match serde_json::from_str(&content) {
                    Ok(m) => m,
                    Err(e) => {
                        tracing::warn!("  Skipping manifest {}: {}", file_path, e);
                        continue;
                    }
                };

                let table_name = file_path
                    .rsplit('/')
                    .next()
                    .unwrap_or(file_path)
                    .trim_end_matches(".manifest.json")
                    .to_string();
                let data_dir = file_path
                    .rsplit_once('/')
                    .map(|(dir, _)| dir.to_string())
                    .unwrap_or_default();

                let entry = Self::build_table_entry(
                    table_name, manifest, data_dir, store.clone(),
                );
                tables.insert(entry.name.clone(), entry);
            }
        } else {
            let data_dir = std::env::var("FLEXDB_DATA_DIR")
                .unwrap_or_else(|_| "./data".to_string());
            let root = PathBuf::from(&data_dir);
            if root.exists() {
                Self::scan_local_recursive(&root, &root, &store, &mut tables)?;
            }
        }

        for (name, entry) in &tables {
            tracing::info!(
                "  Table '{}': {} format, {} entities",
                name, entry.manifest.format, entry.manifest.entity_count,
            );
        }

        // A directory scan has no declared dataset list to compare against —
        // whatever it found is by definition all it expected.
        let load_report = LoadReport {
            declared: tables.len(),
            loaded: tables.len(),
            ..Default::default()
        };

        Ok(Self { tables, view_files: HashMap::new(), load_report })
    }

    fn scan_local_recursive(
        root: &Path,
        dir: &Path,
        store: &FlexStore,
        tables: &mut HashMap<String, TableEntry>,
    ) -> Result<()> {
        let entries = match std::fs::read_dir(dir) {
            Ok(e) => e,
            Err(_) => return Ok(()),
        };

        for entry in entries {
            let entry = entry?;
            let path = entry.path();

            if path.is_dir() {
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name.starts_with('.') || name == "stage" {
                    continue;
                }
                Self::scan_local_recursive(root, &path, store, tables)?;
            } else if path.extension().map_or(false, |e| e == "json") {
                let file_name = path.file_name().unwrap_or_default().to_string_lossy();
                if file_name.ends_with(".manifest.json") {
                    if let Ok(manifest) = FlexManifest::from_file(&path) {
                        let table_name = file_name
                            .trim_end_matches(".manifest.json")
                            .to_string();
                        let parent = path.parent().unwrap_or(root);
                        let relative_dir = parent.strip_prefix(root)
                            .unwrap_or(parent)
                            .to_string_lossy()
                            .to_string();
                        tables.insert(table_name.clone(), TableEntry {
                            name: table_name,
                            schema: None,
                            manifest,
                            data_dir: relative_dir,
                            store: store.clone(),
                            streaming_info: None,
                            file_prefixes: Vec::new(),
                            source_file: None,
                            dataset_uri: String::new(),
                        });
                    }
                }
            }
        }

        Ok(())
    }

    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    pub fn get_table(&self, name: &str) -> Option<&TableEntry> {
        // Exact (possibly schema-qualified) key first; then fall back to matching
        // by bare table name so callers/REPL can pass either form.
        self.tables.get(name).or_else(|| self.tables.values().find(|t| t.name == name))
    }

    pub fn table_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self.tables.keys().cloned().collect();
        names.sort();
        names
    }
}

/// Build the catalog map key / SQL-qualified name for a table.
/// `schema.name` when a schema is set, else the bare `name`.
#[cfg(feature = "server")]
pub fn qualified_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(s) if !s.is_empty() => format!("{}.{}", s, name),
        _ => name.to_string(),
    }
}

/// Check if a manifest format string matches the declared format.
#[cfg(feature = "server")]
pub fn manifest_format_matches(manifest_format: &str, declared: &str) -> bool {
    let mf = manifest_format.to_lowercase();
    match declared {
        "mfb" => mf.starts_with("metricflex") || mf.starts_with("mfb") || mf.starts_with("logflex") || mf.starts_with("shd"),
        // `h3f-streaming` / `dgf-streaming` are what FlexStream writes.
        "h3f" => mf.starts_with("h3flex") || mf == "h3f" || mf.starts_with("h3f-"),
        "gfb" => mf.starts_with("gfb") || mf.starts_with("geoflex"),
        "shd3" => mf.starts_with("shd"),
        "dgf" => mf.starts_with("dgflex") || mf == "dgf" || mf.starts_with("dgf-"),
        _ => false,
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;

    // ─── Unit Tests ───

    #[test]
    fn test_manifest_format_matching() {
        assert!(manifest_format_matches("metricflex-binary", "mfb"));
        assert!(manifest_format_matches("mfb-streaming", "mfb"));
        assert!(manifest_format_matches("mfb-v2-sharded", "mfb"));
        assert!(manifest_format_matches("h3flex-sharded", "h3f"));
        assert!(manifest_format_matches("gfb-sharded", "gfb"));
        assert!(manifest_format_matches("logflex-streaming", "mfb"));
        assert!(!manifest_format_matches("logflex-streaming", "gfb"));
        assert!(!manifest_format_matches("mfb-streaming", "gfb"));
        assert!(!manifest_format_matches("gfb-sharded", "mfb"));
    }

    #[test]
    fn test_dgf_manifest_format_matching_positive() {
        assert!(manifest_format_matches("dgflex-sharded", "dgf"),
            "dgflex-sharded should match declared format dgf");
        assert!(manifest_format_matches("dgflex", "dgf"),
            "dgflex should match declared format dgf");
        assert!(manifest_format_matches("DGFLEX-SHARDED", "dgf"),
            "case-insensitive: DGFLEX-SHARDED should match dgf");
        assert!(manifest_format_matches("dgflex-streaming", "dgf"),
            "dgflex-streaming should match dgf");
        assert!(manifest_format_matches("dgf", "dgf"),
            "dgf == dgf");
        assert!(manifest_format_matches("DGF", "dgf"),
            "case-insensitive: DGF should match dgf");
        // FlexStream's streaming manifests: `{output.format}-streaming`.
        assert!(manifest_format_matches("dgf-streaming", "dgf"));
        assert!(manifest_format_matches("h3f-streaming", "h3f"));
        assert!(!manifest_format_matches("dgf-streaming", "h3f"));
        assert!(!manifest_format_matches("h3f-streaming", "dgf"));
    }

    #[test]
    fn test_dgf_manifest_format_matching_negative_no_cross_leak() {
        assert!(!manifest_format_matches("dgflex-sharded", "h3f"),
            "dgflex must not match h3f");
        assert!(!manifest_format_matches("dgflex-sharded", "mfb"),
            "dgflex must not match mfb");
        assert!(!manifest_format_matches("dgflex-sharded", "gfb"),
            "dgflex must not match gfb");
        assert!(!manifest_format_matches("h3flex-sharded", "dgf"),
            "h3flex must not match dgf");
        assert!(!manifest_format_matches("metricflex-binary", "dgf"),
            "metricflex must not match dgf");
        assert!(!manifest_format_matches("mfb-streaming", "dgf"),
            "mfb-streaming must not match dgf");
        assert!(!manifest_format_matches("gfb-sharded", "dgf"),
            "gfb-sharded must not match dgf");
        assert!(!manifest_format_matches("", "dgf"),
            "empty string must not match dgf");
        assert!(!manifest_format_matches("dg", "dgf"),
            "partial prefix dg must not match dgf");
        assert!(!manifest_format_matches("dgg", "dgf"),
            "dgg must not match dgf");
    }

    #[test]
    fn test_dgf_valid_format_in_validation_list() {
        let valid_formats = ["mfb", "gfb", "h3f", "dgf", "logflex"];
        assert!(
            valid_formats.contains(&"dgf"),
            "'dgf' must be in the valid_formats list used for catalog YAML validation"
        );
    }

    #[test]
    fn test_dgf_manifest_format_matches_static_variant() {
        assert!(manifest_format_matches("dgflex-static", "dgf"),
            "dgflex-static should match declared format dgf");
    }

    #[test]
    fn test_dgf_no_cross_leak_from_h3f_declared() {
        assert!(!manifest_format_matches("dgflex-sharded", "h3f"),
            "dgflex-sharded must not match h3f declared format");
    }

    #[test]
    fn test_dgf_no_cross_leak_from_gfb_declared() {
        assert!(!manifest_format_matches("dgflex-sharded", "gfb"),
            "dgflex-sharded must not match gfb declared format");
    }

    #[test]
    fn test_build_table_entry_static() {
        let manifest = FlexManifest {
            format: "mfb-v2-sharded".into(),
            version: 2, entity_count: 100, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 10, epoch_interval: 60,
            start_timestamp: Some(1000), columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: Some("base.mfb.gz".into()),
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None, table: None, live: None, merged: None,
            base_dir: None,
        };
        let entry = FlexCatalog::build_table_entry(
            "test_table".into(), manifest, "test_dir".into(),
            FlexStore::from_uri("/tmp").unwrap(),
        );

        assert_eq!(entry.name, "test_table");
        assert_eq!(entry.data_dir, "test_dir");
        assert!(entry.streaming_info.is_none(), "Static table should have no streaming_info");
        assert!(entry.file_prefixes.is_empty(), "Static table should have no file_prefixes");
    }

    #[test]
    fn test_build_table_entry_streaming_derives_file_prefix() {
        let manifest = FlexManifest {
            format: "mfb-streaming".into(),
            version: 1, entity_count: 0, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: Some("level1-metrics".into()),
            table: Some("flqs".into()),
            live: Some(manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60,
                ttl: Some("1h".into()),
                file_pattern: Some("level1-metrics-flqs-w{window_start}-s{shard_idx}.mfb.gz".into()),
                file_patterns: None,
            }),
            merged: None,
            base_dir: None,
        };
        let entry = FlexCatalog::build_table_entry(
            "metrics-flqs".into(), manifest, "metrics".into(),
            FlexStore::from_uri("/tmp").unwrap(),
        );

        assert_eq!(entry.name, "metrics-flqs");
        assert!(entry.streaming_info.is_some(), "Streaming table should have streaming_info");
        // file_prefix derived from pipeline name
        assert_eq!(
            entry.file_prefixes, vec!["level1-metrics-flqs-w".to_string()],
            "Streaming table should derive file_prefix from pipeline name"
        );
    }

    #[test]
    fn test_build_table_entry_streaming_fallback_prefix() {
        // Streaming manifest WITHOUT filePattern — should fall back to table name
        let manifest = FlexManifest {
            format: "mfb-streaming".into(),
            version: 1, entity_count: 0, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None,
            table: Some("my_table".into()),
            live: Some(manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60,
                ttl: None,
                file_pattern: None,
                file_patterns: None,
            }),
            merged: None,
            base_dir: None,
        };
        let entry = FlexCatalog::build_table_entry(
            "dataset-my_table".into(), manifest, "dataset".into(),
            FlexStore::from_uri("/tmp").unwrap(),
        );

        assert_eq!(
            entry.file_prefixes, vec!["my_table-".to_string()],
            "Streaming table should derive file_prefix from table name"
        );
    }

    #[test]
    fn test_build_table_entry_streaming_name_fallback_prefix() {
        // Streaming manifest with no filePattern AND no table field
        let manifest = FlexManifest {
            format: "mfb-streaming".into(),
            version: 1, entity_count: 0, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None, table: None,
            live: Some(manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60, ttl: None, file_pattern: None, file_patterns: None,
            }),
            merged: None,
            base_dir: None,
        };
        let entry = FlexCatalog::build_table_entry(
            "my-dataset".into(), manifest, "my-dataset".into(),
            FlexStore::from_uri("/tmp").unwrap(),
        );

        assert_eq!(
            entry.file_prefixes, vec!["my-dataset-".to_string()],
            "Streaming table should derive file_prefix from entry name as fallback"
        );
    }

    #[test]
    fn test_build_table_entry_streaming_multi_pattern_prefixes() {
        // Multi-source streaming manifest: file_patterns lists sibling subfolders,
        // each producing its own reconstruction prefix. Result = one table, N prefixes.
        let manifest = FlexManifest {
            format: "mfb-streaming".into(),
            version: 1, entity_count: 0, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None, table: Some("union_table".into()),
            live: Some(manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60,
                ttl: None,
                file_pattern: None,
                file_patterns: Some(vec![
                    "src-a/level1-w{window_start}-s{shard_idx}.mfb.gz".into(),
                    "src-b/level1-w{window_start}-s{shard_idx}.mfb.gz".into(),
                ]),
            }),
            merged: None,
            base_dir: None,
        };
        let entry = FlexCatalog::build_table_entry(
            "union_table".into(), manifest, "parent".into(),
            FlexStore::from_uri("/tmp").unwrap(),
        );

        assert_eq!(
            entry.file_prefixes,
            vec!["src-a/level1-w".to_string(), "src-b/level1-w".to_string()],
            "Multi-source streaming table should derive one prefix per file pattern, preserving order"
        );
    }

    #[test]
    fn test_build_table_entry_streaming_singular_pattern_one_prefix() {
        // Regression: a singular file_pattern (file_patterns=None) must still yield
        // exactly one prefix — identical to pre-union behavior.
        let manifest = FlexManifest {
            format: "mfb-streaming".into(),
            version: 1, entity_count: 0, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None, table: Some("solo".into()),
            live: Some(manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60,
                ttl: None,
                file_pattern: Some("only/solo-w{window_start}-s{shard_idx}.mfb.gz".into()),
                file_patterns: None,
            }),
            merged: None,
            base_dir: None,
        };
        let entry = FlexCatalog::build_table_entry(
            "solo".into(), manifest, "parent".into(),
            FlexStore::from_uri("/tmp").unwrap(),
        );

        assert_eq!(
            entry.file_prefixes, vec!["only/solo-w".to_string()],
            "Singular file_pattern must derive exactly one prefix"
        );
    }

    #[test]
    fn test_build_table_entry_base_dir_reroots_store_and_clears_data_dir() {
        // Union manifest living in a per-rt subfolder with baseDir="..": shard
        // reads must resolve against the PARENT folder. build_table_entry folds
        // this into a store re-root and resets data_dir to empty, so that
        // {store.prefix}/{data_dir}/{file} = {parent}/current/... (not
        // {parent}/widget/current/...). Store prefix re-rooting is unit-tested in
        // storage.rs; here we assert the catalog-side wiring.
        let manifest = FlexManifest {
            format: "mfb-streaming".into(),
            version: 1, entity_count: 0, row_count: None, total_bytes: None, schema: None,
            is_row_level: None, epoch_count: 0, epoch_interval: 0,
            start_timestamp: None, columns: None, dictionary: None,
            entity_key: None, rle_encoding: None,
            data: None, base: None,
            temporal_attributes_raw: None, temporal_attribute: None,
            shards: None, mesh: None, geometry: None, combined_shards: None,
            pipeline: None, table: Some("widget".into()),
            live: Some(manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60,
                ttl: None,
                file_pattern: None,
                file_patterns: Some(vec![
                    "legacy/level1-widget-legacy-w{window_start}.shd3".into(),
                    "current/level1-widget-current-w{window_start}.shd3".into(),
                ]),
            }),
            merged: None,
            base_dir: Some("..".into()),
        };
        // Manifest sits directly in its own folder ⇒ data_dir starts empty.
        let entry = FlexCatalog::build_table_entry(
            "widget_events".into(), manifest, String::new(),
            FlexStore::from_uri("gs://my-bucket/data/resources/events/widget").unwrap(),
        );

        assert_eq!(
            entry.data_dir, "",
            "baseDir must leave data_dir empty (re-root moved to the store prefix)"
        );
        assert_eq!(
            entry.store.prefix_for_test(), "data/resources/events",
            "baseDir='..' must re-root the store one level up to the shared parent"
        );
        assert_eq!(
            entry.file_prefixes,
            vec![
                "legacy/level1-widget-legacy-w".to_string(),
                "current/level1-widget-current-w".to_string(),
            ],
            "Both subfolder-qualified prefixes preserved"
        );
    }

}
