//! Dataset catalog configuration — YAML-based dataset declarations.
//!
//! Each dataset entry specifies a name, path (local or GCS), and format.
//! The catalog can be reloaded at runtime without restarting FlexDB.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use anyhow::Result;
use serde::Deserialize;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;

/// Root config structure matching `catalog.yaml`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct DatasetCatalogConfig {
    /// Other catalog files to merge in (local path or `gs://`, absolute or
    /// relative to THIS catalog's directory). Included catalogs are merged
    /// before this file's own entries, so this file overrides included ones
    /// on name conflict. Defaults to empty (single-file load, unchanged).
    /// Each entry is either a bare path string or `{ path, schema }` where the
    /// optional `schema` namespaces every table/view from that included file.
    #[serde(default)]
    pub include: Vec<IncludeEntry>,
    /// Default schema (namespace) for all datasets/views declared in THIS file.
    /// Overridden by an include-level schema and by a per-entry `schema`.
    /// None ⇒ the default `public` schema (flat, backward compatible).
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default)]
    pub datasets: Vec<DatasetEntry>,
    #[serde(default)]
    pub views: Vec<ViewEntry>,
    /// Configuration key-value pairs (accessible as {{config.key}}).
    #[serde(default)]
    pub config: HashMap<String, String>,
    /// SQL template definitions.
    #[serde(default)]
    pub templates: Vec<TemplateEntry>,
    /// List of resource types for pattern expansion.
    #[serde(default)]
    pub resource_types: Vec<String>,
    /// List of relationship types for relationship view expansion.
    #[serde(default)]
    pub relationship_types: Vec<String>,
    /// Views that use templates (with optional for_each expansion).
    #[serde(default)]
    pub view_templates: Vec<ViewTemplateEntry>,
}

/// An `include:` entry — either a bare path string or `{ path, schema }`.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum IncludeEntry {
    /// Bare path (no schema override) — unchanged legacy form.
    Path(String),
    /// Path plus an optional schema override for all of the file's entries.
    Full {
        path: String,
        #[serde(default)]
        schema: Option<String>,
    },
}

impl IncludeEntry {
    pub fn path(&self) -> &str {
        match self {
            IncludeEntry::Path(p) => p,
            IncludeEntry::Full { path, .. } => path,
        }
    }
    pub fn schema(&self) -> Option<&str> {
        match self {
            IncludeEntry::Path(_) => None,
            IncludeEntry::Full { schema, .. } => schema.as_deref(),
        }
    }
}

/// A single dataset declaration.
#[derive(Debug, Clone, Deserialize)]
pub struct DatasetEntry {
    /// Table name for SQL queries (e.g., "aircraft_tracks").
    pub name: String,
    /// Data path — local filesystem or `gs://bucket/prefix`.
    pub path: String,
    /// Format: "mfb", "h3f", or "gfb" (compulsory).
    pub format: String,
    /// Schema (namespace) this table registers under. Resolved during load from
    /// per-entry / include / file precedence. None ⇒ default `public`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Default scan window for filter-less queries, as a TTL string ("1d", "6h",
    /// "30m", "3600s"). Overrides the manifest's live TTL. Use for dimension /
    /// lookup tables that must scan a wide history by default (newest-per-key
    /// views). None ⇒ use the manifest's live TTL (or the built-in 5-min default).
    #[serde(default)]
    pub window: Option<String>,
    /// Path of the catalog YAML file that declared this entry (stamped at load time, not in YAML).
    #[serde(skip)]
    pub source_file: Option<String>,
}

/// A view declaration to register in DataFusion at startup.
#[derive(Debug, Clone, Deserialize)]
pub struct ViewEntry {
    /// View name for SQL queries (e.g., "dim_bfc_current").
    pub name: String,
    /// SQL definition (the body of CREATE VIEW <name> AS <sql>).
    pub sql: String,
    /// Schema (namespace) this view registers under; also the default schema its
    /// unqualified table references resolve against. None ⇒ default `public`.
    #[serde(default)]
    pub schema: Option<String>,
    /// Path of the catalog YAML file that declared this view (stamped at load time, not in YAML).
    #[serde(skip)]
    pub source_file: Option<String>,
}

/// Template definition for SQL views with variable substitution.
#[derive(Debug, Clone, Deserialize)]
pub struct TemplateEntry {
    /// Template name (referenced by view definitions).
    pub name: String,
    /// Path to SQL template file, relative to catalog file.
    pub path: String,
    /// Description of what this template does.
    #[serde(default)]
    pub description: String,
    /// Variables to substitute in the template.
    #[serde(default)]
    pub variables: HashMap<String, String>,
}

/// View definition that uses a template with pattern expansion.
#[derive(Debug, Clone, Deserialize)]
pub struct ViewTemplateEntry {
    /// View name (can be a pattern like "{{resource_type}}").
    #[serde(default)]
    pub name: String,
    /// View name pattern (alternative to name, used with for_each).
    #[serde(default)]
    pub pattern: String,
    /// Template name to use.
    pub template: String,
    /// Expand this view for each item in this list (from resource_types).
    #[serde(default)]
    pub for_each: String,
    /// Additional variables specific to this view.
    #[serde(default)]
    pub variables: HashMap<String, String>,
}

impl DatasetEntry {
    /// Whether this dataset is stored on GCS.
    pub fn is_gcs(&self) -> bool {
        self.path.starts_with("gs://")
    }

    /// Resolve the path relative to a base directory (for local paths).
    pub fn resolved_path(&self, base: &Path) -> String {
        if self.is_gcs() {
            self.path.clone()
        } else {
            let p = PathBuf::from(&self.path);
            if p.is_absolute() {
                self.path.clone()
            } else {
                base.join(&self.path)
                    .canonicalize()
                    .unwrap_or_else(|_| base.join(&self.path))
                    .to_string_lossy()
                    .to_string()
            }
        }
    }
}

use crate::catalog::template::{load_template, substitute_variables};

/// Expand view_templates into views by loading SQL templates and substituting variables.
///
/// For each ViewTemplateEntry:
/// - If for_each is specified, expand once per resource_type
/// - Load the template SQL from the template path
/// - Substitute variables (config.*, template variables, and pattern variables)
/// - Create ViewEntry for each expanded view
pub async fn expand_view_templates(
    config: &mut DatasetCatalogConfig,
    base_dir: &Path,
) -> Result<()> {
    let mut expanded_views = Vec::new();

    for view_template in &config.view_templates {
        // Find the template definition
        let template_def = config.templates.iter()
            .find(|t| t.name == view_template.template)
            .ok_or_else(|| anyhow::anyhow!("Template '{}' not found", view_template.template))?;

        // Resolve template path relative to catalog base directory
        let template_path = base_dir.join(&template_def.path);
        let template_sql = load_template(template_path.to_str().unwrap()).await?;

        // Determine expansion list
        let (expansion_list, iteration_var_name) = if !view_template.for_each.is_empty() {
            // Expand for each resource type or relationship type
            if view_template.for_each == "resource_types" {
                (config.resource_types.clone(), "resource_type")
            } else if view_template.for_each == "relationship_types" {
                (config.relationship_types.clone(), "relationship_type")
            } else {
                (vec![view_template.for_each.clone()], "")
            }
        } else {
            // Single view, no expansion
            (vec![String::new()], "")
        };

        for item in expansion_list {
            // Build variable map: config.* + template variables + item variables
            let mut variables = HashMap::new();

            // Add config variables with "config." prefix
            for (key, value) in &config.config {
                variables.insert(format!("config.{}", key), value.clone());
            }

            // Add template variables
            for (key, value) in &template_def.variables {
                variables.insert(key.clone(), value.clone());
            }

            // Add view-specific variables
            for (key, value) in &view_template.variables {
                variables.insert(key.clone(), value.clone());
            }

            // Add iteration variable (resource_type, relationship_type, table_name, etc.)
            if !item.is_empty() {
                if iteration_var_name == "resource_type" {
                    variables.insert("resource_type".to_string(), item.clone());
                    variables.insert("table_name".to_string(), item.clone());
                } else if iteration_var_name == "relationship_type" {
                    variables.insert("relationship_type".to_string(), item.clone());
                    variables.insert("relationship_name".to_string(), item.clone());
                }
            }

            // Determine view name
            let view_name = if !view_template.pattern.is_empty() {
                substitute_variables(&view_template.pattern, &variables)
            } else if !view_template.name.is_empty() {
                substitute_variables(&view_template.name, &variables)
            } else {
                return Err(anyhow::anyhow!("View template must have either 'name' or 'pattern'"));
            };

            // Substitute variables in template SQL
            let view_sql = substitute_variables(&template_sql, &variables);

            // Create ViewEntry
            expanded_views.push(ViewEntry {
                name: view_name,
                sql: view_sql,
                schema: None,
                source_file: None,
            });
        }
    }

    // Append expanded views to existing views
    config.views.extend(expanded_views);

    Ok(())
}

/// Read a catalog file's raw contents (local path or `gs://`).
pub(crate) async fn read_catalog_file(path_str: &str) -> Result<String> {
    if path_str.starts_with("gs://") {
        let trimmed = path_str.trim_start_matches("gs://");
        let (bucket, object_path) = match trimmed.find('/') {
            Some(idx) => (&trimmed[..idx], &trimmed[idx + 1..]),
            None => (trimmed, ""),
        };
        let store = std::sync::Arc::new(object_store::gcp::GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(bucket)
            .build()?) as std::sync::Arc<dyn object_store::ObjectStore>;
        let path = object_store::path::Path::from(object_path);

        let result = store.get(&path).await?;
        let bytes: bytes::Bytes = result.bytes().await?;
        Ok(String::from_utf8(bytes.to_vec())?)
    } else {
        Ok(std::fs::read_to_string(path_str)?)
    }
}

/// Resolve an `include:` entry relative to the parent catalog's location.
/// Absolute (`gs://…` or an absolute local path) entries are returned as-is;
/// relative entries are joined to the parent's directory. This works for both
/// `gs://bucket/dir/file.yaml` and `/local/dir/file.yaml` parents.
pub(crate) fn resolve_include_path(parent: &str, inc: &str) -> String {
    if inc.starts_with("gs://") || Path::new(inc).is_absolute() {
        return inc.to_string();
    }
    match parent.rfind('/') {
        Some(idx) => format!("{}/{}", &parent[..idx], inc),
        None => inc.to_string(),
    }
}

/// Merge `other` into `acc`. Named collections (`datasets`, `views`,
/// `templates`) merge by name with later-wins semantics and first-seen order
/// preserved; `config` and the type lists extend. `view_templates` are ignored
/// here because they are expanded per-file before merging.
fn merge_into(acc: &mut DatasetCatalogConfig, other: DatasetCatalogConfig) {
    // Dedup key is (schema, name): the same table name can live in two schemas.
    fn merge_named<T>(acc: &mut Vec<T>, incoming: Vec<T>, key_of: impl Fn(&T) -> (Option<String>, String), kind: &str) {
        for item in incoming {
            let key = key_of(&item);
            if let Some(existing) = acc.iter_mut().find(|e| key_of(e) == key) {
                tracing::warn!("Catalog include: {} '{}' overridden by a later definition", kind, key.1);
                *existing = item;
            } else {
                acc.push(item);
            }
        }
    }
    merge_named(&mut acc.datasets, other.datasets, |d| (d.schema.clone(), d.name.clone()), "dataset");
    merge_named(&mut acc.views, other.views, |v| (v.schema.clone(), v.name.clone()), "view");
    merge_named(&mut acc.templates, other.templates, |t| (None, t.name.clone()), "template");
    for (k, v) in other.config { acc.config.insert(k, v); }
    for rt in other.resource_types {
        if !acc.resource_types.contains(&rt) { acc.resource_types.push(rt); }
    }
    for rt in other.relationship_types {
        if !acc.relationship_types.contains(&rt) { acc.relationship_types.push(rt); }
    }
}

/// Recursively load a catalog and all of its `include:` files, merged into one
/// config. `visited` guards against circular includes.
fn load_and_merge<'a>(
    path_str: String,
    override_schema: Option<String>,
    visited: &'a mut HashSet<String>,
) -> futures::future::BoxFuture<'a, Result<DatasetCatalogConfig>> {
    Box::pin(async move {
        if !visited.insert(path_str.clone()) {
            anyhow::bail!("circular catalog include detected: {}", path_str);
        }

        let content = read_catalog_file(&path_str).await?;
        let mut cfg: DatasetCatalogConfig = serde_yaml::from_str(&content)?;
        tracing::info!(
            "Loaded catalog config: {} datasets, {} views, {} view templates, {} includes from {}",
            cfg.datasets.len(), cfg.views.len(), cfg.view_templates.len(), cfg.include.len(), path_str,
        );

        // Effective schema for entries in THIS file: an include-level override
        // (from the parent) wins over the file's own top-level `schema:`.
        let effective_schema = override_schema.or_else(|| cfg.schema.clone());

        // Expand THIS file's view templates with THIS file's base_dir, so the
        // template `path`s resolve relative to the file that declared them.
        if !cfg.view_templates.is_empty() {
            let base_dir: PathBuf = if path_str.starts_with("gs://") {
                PathBuf::from(".")
            } else {
                Path::new(&path_str).parent().unwrap_or_else(|| Path::new(".")).to_path_buf()
            };
            expand_view_templates(&mut cfg, &base_dir).await?;
            cfg.view_templates.clear();
        }

        // Stamp the effective schema onto this file's own entries (a per-entry
        // `schema:` already set takes precedence and is left untouched).
        if let Some(ref sch) = effective_schema {
            for d in &mut cfg.datasets {
                if d.schema.is_none() { d.schema = Some(sch.clone()); }
            }
            for v in &mut cfg.views {
                if v.schema.is_none() { v.schema = Some(sch.clone()); }
            }
        }

        // Stamp the source catalog file path onto every entry so callers can
        // trace which YAML file declared a given table or view.
        for d in &mut cfg.datasets {
            if d.source_file.is_none() { d.source_file = Some(path_str.clone()); }
        }
        for v in &mut cfg.views {
            if v.source_file.is_none() { v.source_file = Some(path_str.clone()); }
        }

        // Load includes in listed order, then merge this file's own entries
        // LAST so the parent overrides included definitions on name conflict.
        //
        // A failing include is NON-FATAL: it is logged and skipped so that one
        // broken/missing included catalog cannot take down the whole instance
        // (e.g. a shared catalog edited by another user). The remaining includes
        // and this file's own entries still load. The root catalog's own
        // read/parse errors (above) remain fatal — there is nothing to serve
        // without it.
        let includes = std::mem::take(&mut cfg.include);
        let mut acc = DatasetCatalogConfig::default();
        for inc in includes {
            let inc_path = resolve_include_path(&path_str, inc.path());
            match load_and_merge(inc_path.clone(), inc.schema().map(str::to_string), visited).await {
                Ok(child) => merge_into(&mut acc, child),
                Err(e) if e.to_string().contains("circular catalog include") => return Err(e),
                Err(e) => tracing::error!(
                    "Catalog include '{}' failed to load — skipping it and continuing: {}",
                    inc_path, e,
                ),
            }
        }
        merge_into(&mut acc, cfg);
        Ok(acc)
    })
}

/// Load a dataset catalog from a YAML file (local or GCS), recursively
/// resolving and merging any `include:` references.
pub async fn load_catalog_config(path_str: &str) -> Result<DatasetCatalogConfig> {
    let mut visited = HashSet::new();
    let config = load_and_merge(path_str.to_string(), None, &mut visited).await?;
    tracing::info!(
        "Catalog fully resolved: {} datasets, {} views (root: {})",
        config.datasets.len(), config.views.len(), path_str,
    );
    Ok(config)
}

/// Recursively collect `(path, contents)` for the root catalog and every file
/// it `include:`s. `visited` dedupes and breaks cycles. Used to fingerprint the
/// catalog source for change detection (only the YAML files, not manifests).
fn collect_sources<'a>(
    path_str: String,
    visited: &'a mut HashSet<String>,
    out: &'a mut Vec<(String, String)>,
) -> futures::future::BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if !visited.insert(path_str.clone()) {
            return Ok(()); // already seen (dedupe / cycle-safe)
        }
        let content = read_catalog_file(&path_str).await?;
        let cfg: DatasetCatalogConfig = serde_yaml::from_str(&content)?;
        let includes = cfg.include.clone();
        out.push((path_str.clone(), content));
        // Mirror load_and_merge: a broken/unreadable include is skipped (not
        // fatal) so change-detection keeps fingerprinting the healthy catalogs.
        // While an include is broken it is simply absent from the fingerprint;
        // once it is fixed it reappears, the fingerprint changes, and the poller
        // reloads and picks it up.
        for inc in includes {
            let inc_path = resolve_include_path(&path_str, inc.path());
            if let Err(e) = collect_sources(inc_path.clone(), visited, out).await {
                tracing::warn!(
                    "Catalog include '{}' unreadable for change-detection — skipping: {}",
                    inc_path, e,
                );
            }
        }
        Ok(())
    })
}

/// Stable hash over all catalog source files (root + includes). The value
/// changes if and only if a catalog YAML's path set or contents change, so a
/// poller can reload only when the catalog actually changed. Manifests/shards
/// are intentionally NOT included (data is discovered at query time).
pub async fn catalog_source_fingerprint(path_str: &str) -> Result<u64> {
    use std::hash::{Hash, Hasher};
    let mut visited = HashSet::new();
    let mut sources: Vec<(String, String)> = Vec::new();
    collect_sources(path_str.to_string(), &mut visited, &mut sources).await?;
    sources.sort_by(|a, b| a.0.cmp(&b.0));
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for (p, c) in &sources {
        p.hash(&mut hasher);
        c.hash(&mut hasher);
    }
    Ok(hasher.finish())
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    fn schema_of<'a>(cfg: &'a DatasetCatalogConfig, name: &str) -> Option<&'a str> {
        cfg.datasets.iter().find(|d| d.name == name).and_then(|d| d.schema.as_deref())
    }

    #[tokio::test]
    async fn include_override_and_precedence() {
        let dir = std::env::temp_dir().join(format!("flexdb_sctest_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let child = dir.join("child.yaml");
        let parent = dir.join("parent.yaml");

        std::fs::write(&child, r#"
schema: childdefault
datasets:
  - name: c_ds
    path: /tmp/x
    format: mfb
  - name: c_ds2
    path: /tmp/x
    format: mfb
    schema: explicit
"#).unwrap();

        std::fs::write(&parent, format!(r#"
schema: pdefault
include:
  - path: {}
    schema: parentoverride
datasets:
  - name: p_ds
    path: /tmp/x
    format: mfb
"#, child.display())).unwrap();

        let cfg = load_catalog_config(parent.to_str().unwrap()).await.unwrap();

        // include-level override beats the child file's own top-level schema
        assert_eq!(schema_of(&cfg, "c_ds"), Some("parentoverride"));
        // per-entry schema beats include override and file default
        assert_eq!(schema_of(&cfg, "c_ds2"), Some("explicit"));
        // parent's own dataset takes the parent file's top-level default
        assert_eq!(schema_of(&cfg, "p_ds"), Some("pdefault"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn broken_include_is_skipped_others_load() {
        let dir = std::env::temp_dir().join(format!("flexdb_sctest_broken_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let good = dir.join("good.yaml");
        let bad = dir.join("bad.yaml");
        let parent = dir.join("parent.yaml");
        let missing = dir.join("does_not_exist.yaml");

        std::fs::write(&good, r#"
datasets:
  - name: good_ds
    path: /tmp/x
    format: mfb
"#).unwrap();

        // Malformed YAML (unterminated / not a mapping the config expects).
        std::fs::write(&bad, "this: is: not: valid: catalog: yaml: [[[\n").unwrap();

        std::fs::write(&parent, format!(r#"
include:
  - path: {missing}
  - path: {bad}
  - path: {good}
datasets:
  - name: parent_ds
    path: /tmp/x
    format: mfb
"#, missing = missing.display(), bad = bad.display(), good = good.display())).unwrap();

        // Must NOT error out despite a missing include and a malformed include.
        let cfg = load_catalog_config(parent.to_str().unwrap()).await.unwrap();
        let names: std::collections::HashSet<_> =
            cfg.datasets.iter().map(|d| d.name.as_str()).collect();

        // Parent's own dataset and the healthy include both survive.
        assert!(names.contains("parent_ds"), "parent dataset should load");
        assert!(names.contains("good_ds"), "healthy include should load");

        // Fingerprint must also succeed (resilient collect_sources), not bail on
        // the broken/missing includes.
        assert!(catalog_source_fingerprint(parent.to_str().unwrap()).await.is_ok());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn no_schema_stays_none() {
        let dir = std::env::temp_dir().join(format!("flexdb_sctest_none_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("flat.yaml");
        std::fs::write(&f, r#"
datasets:
  - name: plain
    path: /tmp/x
    format: mfb
"#).unwrap();
        let cfg = load_catalog_config(f.to_str().unwrap()).await.unwrap();
        assert_eq!(schema_of(&cfg, "plain"), None);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
