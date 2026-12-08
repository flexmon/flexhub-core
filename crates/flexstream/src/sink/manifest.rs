//! Streaming Flex manifest writer.
//!
//! Generates per-table `{table}.manifest.json` files that describe
//! the streaming data contract: live / merged time grains, TTL,
//! optional spatial base file, and dynamic shard discovery.

use anyhow::Result;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::path::Path;
use tracing::{debug, info};

use crate::config::pipeline::{ManifestConfig, OutputConfig, parse_duration_secs, DGF_CELL_ID};
use crate::sink::gcs_writer::GcsWriter;
use crate::engine::stage::StageConfig;

// ────────────────────────────────────────────────────────────
// Streaming Manifest — the reader-facing data contract
// ────────────────────────────────────────────────────────────

/// Per-table streaming manifest written to the output directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamingManifest {
    pub format: String,
    pub version: u32,
    pub pipeline: String,
    pub table: String,

    pub live: TimeGrain,
    pub merged: TimeGrain,

    /// Column schema — static and temporal columns with types.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<ManifestColumn>,

    /// Base file for spatial formats (H3F, GFB). `null` for MFB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,

    // ─── GFB-streaming geometry fields ───
    /// Geometry type code: 1=point (only for gfb-streaming format).
    #[serde(rename = "geometryType", skip_serializing_if = "Option::is_none")]
    pub geometry_type: Option<u8>,

    /// Whether altitude is included in positions (lon, lat, alt).
    #[serde(rename = "hasAltitude", skip_serializing_if = "Option::is_none")]
    pub has_altitude: Option<bool>,

    /// Entity identity key (e.g., {"name": "macaddress", "type": "string"};
    /// DGF: {"name": "_dg_cell_id", "type": "uint64"}).
    #[serde(rename = "entityKey", skip_serializing_if = "Option::is_none")]
    pub entity_key: Option<EntityKeySpec>,

    // ─── Cell geometry (H3F, DGF; FlexDB ignores these) ───
    /// H3F/DGF dataset manifest with the cells' base and mesh
    /// (`output.dgf.grid` / `output.h3f.grid`): a viewer's default cell geometry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid: Option<String>,
    /// H3F: tiled H3 mesh directory (`output.h3f.mesh`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mesh: Option<String>,

    #[serde(rename = "createdAt")]
    pub created_at: String,
    #[serde(rename = "updatedAt")]
    pub updated_at: String,
}

/// Entity key descriptor for GFB-streaming manifests.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityKeySpec {
    pub name: String,
    #[serde(rename = "type")]
    pub key_type: String,
}

// Re-export ManifestColumn from flex-format (single source of truth).
pub use flex_format::schema::{ManifestColumn, ManifestStructField};

/// Describes one temporal resolution tier (live or merged).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeGrain {
    /// Seconds per epoch — the time step of one row set, which FlexDB uses to
    /// map epoch indices to time and to prune. Equals the file cadence only
    /// when a file holds one epoch; see `shard_interval`.
    #[serde(rename = "epochInterval")]
    pub epoch_interval: u64,
    /// How long files at this grain are expected to exist (e.g. "1h").
    pub ttl: String,
    /// File naming pattern for shard discovery.
    #[serde(rename = "filePattern")]
    pub file_pattern: String,
    /// Number of data epochs per shard file (only when files hold several
    /// epochs — `OutputConfig::multi_epoch_shards`).
    #[serde(rename = "shardEpochs", skip_serializing_if = "Option::is_none")]
    pub shard_epochs: Option<u64>,
    /// Seconds per shard file (written with `shardEpochs`): `epochInterval ×
    /// shardEpochs`. Stated explicitly so a streaming loader that locates
    /// files by time need not infer the shard cadence from other fields.
    #[serde(rename = "shardInterval", default, skip_serializing_if = "Option::is_none")]
    pub shard_interval: Option<u64>,
}

impl StreamingManifest {
    /// Build a new streaming manifest from the pipeline config.
    ///
    /// Column schema is derived from `FlexSchema` — the single source of truth.
    /// The output config's `static_columns` + `temporal_columns` are authoritative.
    /// `override_columns` is supported for backward compatibility but should be avoided.
    pub fn from_config(
        pipeline_name: &str,
        table: &str,
        output: &OutputConfig,
        manifest_cfg: &ManifestConfig,
        override_columns: Option<Vec<ManifestColumn>>,
    ) -> Self {
        let format = format!("{}-streaming", output.format);
        let now = Utc::now().to_rfc3339();

        // Live grain = shard_period from output config
        // All streaming outputs use a uniform naming convention:
        //   {prefix}-w{window_start}-s{shard_idx}.shd3
        // No partition prefix — enables deterministic shard discovery in FlexDB.
        let live_interval = output.epoch_interval_secs();
        let live_pattern = format!(
            "{prefix}-w{{window_start}}.{ext}",
            prefix = Self::file_prefix(pipeline_name, table),
            ext = Self::file_extension(output),
        );

        // Merged grain = merged_interval from manifest config
        let merged_interval = parse_duration_secs(&manifest_cfg.merged_interval);
        let merged_pattern = format!(
            "{prefix}-merged-w{{window_start}}.{ext}",
            prefix = Self::file_prefix(pipeline_name, table),
            ext = Self::file_extension(output),
        );

        // Build column schema via FlexSchema — single source of truth.
        // FlexSchema handles structural column exclusion for GFB automatically.
        // DGF's `_dg_cell_id` (uint64) is listed with the static columns.
        let static_columns = output.output_static_columns();
        let columns = if let Some(cols) = override_columns {
            cols
        } else {
            let schema = flex_format::schema::FlexSchema::from_output_config(
                &output.format,
                &static_columns,
                &output.temporal_columns,
                output.entity_key.as_deref(),
                output.geometry.as_ref(),
            );
            schema.manifest_columns()
        };

        let entity_key_spec = || output.entity_key.as_ref().map(|name| {
            let schema = flex_format::schema::FlexSchema::from_output_config(
                &output.format,
                &output.static_columns,
                &output.temporal_columns,
                Some(name),
                None,
            );
            EntityKeySpec {
                name: name.clone(),
                key_type: schema.entity_key.map(|k| k.key_type).unwrap_or_else(|| "string".to_string()),
            }
        });

        // GFB-streaming geometry fields
        let (geometry_type, has_altitude, entity_key) = if output.format == "gfb" {
            let geom = output.geometry.as_ref();
            let gt = geom.map(|g| match g.geom_type.as_str() {
                "point" => 1u8,
                _ => 1u8,
            });
            let ha = geom.map(|g| g.has_altitude);
            (gt, ha, entity_key_spec())
        } else if output.format == "mfb" && output.multi_epoch_shards() {
            // Multi-epoch MFB files each have their own entity order; readers
            // join adjacent files by this key.
            (None, None, entity_key_spec())
        } else if output.format == "dgf" {
            // DGF always keys on its cell id, single- or multi-epoch.
            let key = EntityKeySpec { name: DGF_CELL_ID.to_string(), key_type: "uint64".to_string() };
            (None, None, Some(key))
        } else {
            (None, None, None)
        };

        // Cell geometry for viewers: the grid dataset (H3F/DGF) or H3 mesh tiles.
        let (grid, mesh) = match output.format.as_str() {
            "dgf" => (output.dgf.as_ref().and_then(|d| d.grid.clone()), None),
            "h3f" => output.h3f.as_ref().map_or((None, None), |h| (h.grid.clone(), h.mesh.clone())),
            _ => (None, None),
        };

        // Epochs per file — only when the multi-epoch assembler writes them.
        // Otherwise each file is one epoch and the fields are omitted.
        let live_shard_epochs = output.multi_epoch_shards().then(|| output.epochs_per_shard());

        Self {
            format,
            version: 2,
            pipeline: pipeline_name.to_string(),
            table: table.to_string(),
            live: TimeGrain {
                epoch_interval: live_interval,
                ttl: manifest_cfg.live_ttl.clone(),
                file_pattern: live_pattern,
                shard_epochs: live_shard_epochs,
                shard_interval: live_shard_epochs.map(|_| output.shard_period_secs()),
            },
            merged: TimeGrain {
                epoch_interval: merged_interval,
                ttl: manifest_cfg.merged_ttl.clone(),
                file_pattern: merged_pattern,
                shard_epochs: None,
                shard_interval: None,
            },
            columns,
            base: manifest_cfg.base.clone(),
            geometry_type,
            has_altitude,
            entity_key,
            grid,
            mesh,
            created_at: now.clone(),
            updated_at: now,
        }
    }

    /// The shard file extension (`shd4`, or `shd3` for internal datasets written
    /// with `shard_format: shd3`). An invalid value is rejected when the pipeline
    /// starts; here it falls back to the default.
    fn file_extension(output: &OutputConfig) -> String {
        output.shard_version().unwrap_or_default().extension().to_string()
    }

    /// Derive the filename prefix: `{pipeline}-{table}` unless they're identical,
    /// in which case just `{pipeline}` to avoid the doubled-name bug
    /// (e.g. `level1-ndr-flight-tracks-level1-ndr-flight-tracks`).
    fn file_prefix(pipeline: &str, table: &str) -> String {
        if pipeline == table {
            pipeline.to_string()
        } else {
            format!("{}-{}", pipeline, table)
        }
    }

    /// Point this manifest at `table` of its pipeline: set the table name and make
    /// the live and merged file patterns name that table's files, exactly as
    /// `from_config` would for it. A manifest cloned from the pipeline-level one
    /// carries `{pipeline}-w…`, which matches no file when the pipeline writes one
    /// table per `json_unnest` entry (`{pipeline}-{table}-w…`), so readers find no
    /// shards. Idempotent. A pattern in a sub-directory (a `-late` manifest) is
    /// left as it is.
    pub fn retarget_table(&mut self, table: &str) {
        self.table = table.to_string();
        let prefix = Self::file_prefix(&self.pipeline, table);
        for (grain, infix) in [(&mut self.live, ""), (&mut self.merged, "-merged")] {
            if grain.file_pattern.contains('/') {
                continue;
            }
            let ext = grain.file_pattern.rsplit('.').next().unwrap_or("shd3").to_string();
            grain.file_pattern = format!("{prefix}{infix}-w{{window_start}}.{ext}");
        }
    }

    /// Create a late data manifest from a primary manifest.
    pub fn late_from_primary(primary: &StreamingManifest) -> Self {
        let mut late = primary.clone();
        late.table = format!("{}-late", primary.table);
        let prefix = Self::file_prefix(&primary.pipeline, &primary.table);
        // Same shard format (extension) as the primary's live files.
        let ext = primary.live.file_pattern.rsplit('.').next().unwrap_or("shd3");
        late.live.file_pattern = format!("{}-late/{}-w{{window_start}}-late.{}", prefix, prefix, ext);
        late.merged.file_pattern = format!("{}-late/{}-merged-w{{window_start}}-late.{}", prefix, prefix, ext);
        late
    }
}

/// Helper to derive column schema for a specific table from resolved stages.
pub fn derive_columns_for_table(table_name: &str, resolved_stages: &[StageConfig]) -> Option<Vec<ManifestColumn>> {
    // This is a simplified version for tests/startup.
    // In production, populate_columns_from_schema is the authoritative path.
    let mut columns = Vec::new();
    
    // 1. Static columns from AvroDecode (global)
    columns.push(ManifestColumn { name: "msid".to_string(), col_type: "string".to_string(), temporal: false, fields: None });
    columns.push(ManifestColumn { name: "record_ts".to_string(), col_type: "i64".to_string(), temporal: false, fields: None });

    // 2. Scan stages to find columns relevant to this table
    for stage in resolved_stages {
        match stage {
            StageConfig::AvroDecode { avro_fields } => {
                for field in avro_fields {
                    columns.push(ManifestColumn {
                        name: field.output.clone(),
                        col_type: field.field_type.clone(),
                        temporal: false,
                        fields: None,
                    });
                }
            }
            StageConfig::MapExtract { columns: map_cols, .. } => {
                for col in map_cols {
                    columns.push(ManifestColumn {
                        name: col.output.clone(),
                        col_type: col.field_type.clone(),
                        temporal: false,
                        fields: None,
                    });
                }
            }
            StageConfig::JsonUnnest { unnests } => {
                if let Some(unnest) = unnests.iter().find(|u| u.name == table_name) {
                    for col in &unnest.columns {
                        columns.push(ManifestColumn {
                            name: col.output.clone(),
                            col_type: col.field_type.clone(),
                            temporal: true,
                            fields: None,
                        });
                    }
                }
            }
            StageConfig::Lag { config } => {
                if config.table.as_deref() == Some(table_name) || config.table.is_none() {
                    for col in &config.columns {
                        columns.push(ManifestColumn {
                            name: col.output.clone(),
                            col_type: "i64".to_string(), // Delta is typically i64
                            temporal: true,
                            fields: None,
                        });
                    }
                }
            }
            StageConfig::Derive { columns: derive_cols, .. } => {
                // Derive is usually global, or applies after tables are selected.
                for col in derive_cols {
                    columns.push(ManifestColumn {
                        name: col.output.clone(),
                        col_type: "f64".to_string(), // Assume floats for derived values
                        temporal: true,
                        fields: None,
                    });
                }
            }
            _ => {}
        }
    }

    if columns.is_empty() {
        None
    } else {
        let mut unique = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for col in columns {
            if seen.insert(col.name.clone()) {
                unique.push(col);
            }
        }
        Some(unique)
    }
}

impl StreamingManifest {
    /// Load an existing manifest from disk, or create a new one if it doesn't exist.
    pub fn load_or_create(
        path: &str,
        pipeline_name: &str,
        table: &str,
        output: &OutputConfig,
        manifest_cfg: &ManifestConfig,
    ) -> Result<Self> {
        if Path::new(path).exists() {
            let content = std::fs::read_to_string(path)?;
            let mut manifest: StreamingManifest = serde_json::from_str(&content)?;
            info!(table = %table, path = %path, "Loaded existing streaming manifest");
            // Update the updatedAt on load so the pipeline marks its start
            manifest.touch();
            Ok(manifest)
        } else {
            let manifest = Self::from_config(pipeline_name, table, output, manifest_cfg, None);
            info!(table = %table, path = %path, "Created new streaming manifest");
            Ok(manifest)
        }
    }

    /// Update the `updatedAt` timestamp to now.
    pub fn touch(&mut self) {
        self.updated_at = Utc::now().to_rfc3339();
    }

    /// Serialize to pretty JSON bytes.
    pub fn to_json(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec_pretty(self)?)
    }

    /// Write the manifest to a local file path.
    /// Populate `columns` from an Arrow RecordBatch schema.
    /// Uses `static_col_names` to mark static vs. temporal columns.
    /// Only populates if columns are currently empty (idempotent).
    pub fn populate_columns_from_schema(
        &mut self,
        schema: &arrow::datatypes::Schema,
        static_col_names: &[String],
    ) {
        if self.columns.is_empty() {
            self.columns = schema.fields().iter().map(|f| {
                let is_static = static_col_names.iter().any(|s| s == f.name());
                ManifestColumn {
                    name: f.name().clone(),
                    col_type: Self::arrow_type_to_flex(f.data_type()),
                    temporal: !is_static,
                    fields: Self::struct_fields_for(f.data_type()),
                }
            }).collect();
        } else {
            // Update configured columns to strictly bind mirroring runtime DataFusion schema allocations.
            // E.g. catching GROUP BY String `enum32`/`Dictionary(UInt32, Utf8)` upcasts correctly mapping dictionary pointers! 
            for col in &mut self.columns {
                if let Ok(idx) = schema.index_of(&col.name) {
                    let dt = schema.field(idx).data_type();
                    let runtime_type = Self::arrow_type_to_flex(dt);
                    if col.col_type == "enum32" && runtime_type == "string" {
                        continue; // Prevent DataFusion grouping from stripping explicit dictionary mapping
                    }
                    col.col_type = runtime_type;
                    // The config cannot name struct members, so the runtime
                    // schema is the only place they come from.
                    if let Some(members) = Self::struct_fields_for(dt) {
                        col.fields = Some(members);
                    }
                }
            }
        }
    }

    pub fn write_to_file(&self, path: &str) -> Result<()> {
        let json = self.to_json()?;
        if let Some(parent) = Path::new(path).parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, json)?;
        debug!(path = %path, "Manifest written");
        Ok(())
    }

    /// Write the manifest to GCS via the GcsWriter.
    /// Updates existing manifests if they lack column metadata.
    pub async fn write_to_gcs(&self, gcs: &GcsWriter, table: &str) -> Result<()> {
        let manifest_path = format!("{}.manifest.json", table);

        // Check if existing manifest needs a column update
        if gcs.exists(&manifest_path).await? {
            if self.columns.is_empty() {
                // New manifest also has no columns — skip
                info!(table = %table, path = %manifest_path, "Manifest already exists in GCS, skipping write");
                return Ok(());
            }
            // Read existing and check if it has columns
            match gcs.read_bytes(&manifest_path).await {
                Ok(existing_bytes) => {
                    if let Ok(existing) = serde_json::from_slice::<Self>(&existing_bytes) {
                        if !existing.columns.is_empty() {
                            if existing.columns == self.columns && existing.grid == self.grid && existing.mesh == self.mesh {
                                info!(table = %table, "Manifest already exists with identical runtime columns, skipping");
                                return Ok(());
                            } else {
                                info!(table = %table, "Manifest column schema structurally mutated at runtime — updating GCS");
                            }
                        } else {
                            info!(table = %table, "Existing manifest lacks columns — updating with {} columns", self.columns.len());
                        }
                    }
                }
                Err(e) => {
                    debug!(table = %table, error = %e, "Could not read existing manifest, overwriting");
                }
            }
        }

        let json = self.to_json()?;
        gcs.write(&manifest_path, bytes::Bytes::from(json)).await?;
        info!(table = %table, path = %manifest_path, columns = self.columns.len(), "Manifest written to GCS");
        Ok(())
    }

    fn arrow_type_to_flex(dt: &arrow::datatypes::DataType) -> String {
        use arrow::datatypes::DataType::*;
        match dt {
            Boolean => "bool".to_string(),
            Int8 => "i8".to_string(), Int16 => "i16".to_string(), Int32 => "i32".to_string(), Int64 => "i64".to_string(),
            UInt8 => "u8".to_string(), UInt16 => "u16".to_string(), UInt32 => "u32".to_string(), UInt64 => "u64".to_string(),
            Float16 | Float32 => "f32".to_string(),
            Float64 => "f64".to_string(),
            Utf8 | LargeUtf8 => "string".to_string(),
            Timestamp(_, _) => "timestamp_s".to_string(),
            Dictionary(key_type, _) => match **key_type {
                UInt32 => "enum32".to_string(),
                _ => "enum16".to_string(),
            },
            // Lists must map to the canonical `list_<inner>` strings that
            // flex_format::schema::type_from_str round-trips (list_int32,
            // list_float64, list_string, ...). Without this arm a List fell
            // through to "string", silently corrupting every array column when
            // the merge column-backfill "refreshed" its type from the runtime
            // arrow schema.
            // List<Struct> is declared structurally: the member list travels in
            // ManifestColumn::fields, not in this string. Must precede the
            // general List arm.
            List(f) | LargeList(f) | FixedSizeList(f, _) if matches!(f.data_type(), Struct(_)) => {
                "list_struct".to_string()
            }
            List(field) | LargeList(field) | FixedSizeList(field, _) => {
                format!("list_{}", Self::arrow_list_inner_to_flex(field.data_type()))
            }
            _ => "string".to_string(),
        }
    }

    /// Member descriptors for a `List<Struct>` column; `None` for anything else.
    fn struct_fields_for(dt: &arrow::datatypes::DataType) -> Option<Vec<ManifestStructField>> {
        use arrow::datatypes::DataType::*;
        let item = match dt {
            List(f) | LargeList(f) | FixedSizeList(f, _) => f,
            _ => return None,
        };
        let Struct(members) = item.data_type() else {
            return None;
        };
        Some(
            members
                .iter()
                .map(|m| ManifestStructField {
                    name: m.name().clone(),
                    col_type: Self::arrow_list_inner_to_flex(m.data_type()),
                })
                .collect(),
        )
    }

    /// Inner-element type names for `list_*` manifest strings. These use the
    /// full arrow-style names (int32/float64/string), NOT the scalar flex
    /// abbreviations (i32/f64) — matching the `list_*` arms in
    /// `flex_format::schema::type_from_str`.
    fn arrow_list_inner_to_flex(dt: &arrow::datatypes::DataType) -> String {
        use arrow::datatypes::DataType::*;
        match dt {
            Boolean => "boolean".to_string(),
            Int8 => "int8".to_string(), Int16 => "int16".to_string(), Int32 => "int32".to_string(), Int64 => "int64".to_string(),
            UInt8 => "uint8".to_string(), UInt16 => "uint16".to_string(), UInt32 => "uint32".to_string(), UInt64 => "uint64".to_string(),
            Float16 | Float32 => "float32".to_string(),
            Float64 => "float64".to_string(),
            Utf8 | LargeUtf8 => "string".to_string(),
            Timestamp(unit, _) => match unit {
                arrow::datatypes::TimeUnit::Second => "timestamp_s".to_string(),
                arrow::datatypes::TimeUnit::Millisecond => "timestamp_ms".to_string(),
                arrow::datatypes::TimeUnit::Microsecond => "timestamp_us".to_string(),
                arrow::datatypes::TimeUnit::Nanosecond => "timestamp_ns".to_string(),
            },
            // This used to fall through to "string", so a struct array was
            // declared list_string — the same silent-corruption class the
            // comment at the List arm above documents. The encoder already
            // refuses to write these element types, so no working pipeline can
            // reach here; emitting a name no reader accepts keeps it that way
            // instead of handing FlexDB a plausible-looking wrong type.
            other => {
                tracing::error!(
                    ?other,
                    "manifest: unsupported list inner type; declaring it unsupported \
                     rather than guessing"
                );
                format!("unsupported_{}", format!("{other:?}").to_lowercase())
            }
        }
    }
}



/// Derive per-table manifest columns from resolved pipeline stages.
///
/// Walks the stage configs to build the column list for `table_name`:
/// - AvroDecode fields → static columns
/// - MapExtract fields → static columns
/// - JsonUnnest columns for this table → temporal columns
/// - Lag columns scoped to this table → temporal columns
/// - Derive columns → temporal columns
///
/// Returns `None` if no columns could be derived (caller should fall back
/// to schema-based population on first flush).
// derive_columns_for_table() has been REMOVED.
// The output config's static_columns + temporal_columns are the single authoritative
// source of truth for column definitions. FlexSchema centralizes structural column
// exclusion and type mapping. See flex_format::schema::FlexSchema.

// ────────────────────────────────────────────────────────────
// Internal shard tracking (used by the pipeline writer)
// ────────────────────────────────────────────────────────────

/// Internal tracker for shards written during a pipeline run.
/// Not serialized into the streaming manifest — used for write-side bookkeeping.
#[derive(Debug, Clone)]
pub struct ShardTracker {
    pub pipeline: String,
    pub shards_written: u64,
    pub total_rows: u64,
    pub total_bytes: u64,
}

impl ShardTracker {
    pub fn new(pipeline: &str) -> Self {
        Self {
            pipeline: pipeline.to_string(),
            shards_written: 0,
            total_rows: 0,
            total_bytes: 0,
        }
    }

    pub fn record_shard(&mut self, row_count: u32, size_bytes: u64) {
        self.shards_written += 1;
        self.total_rows += row_count as u64;
        self.total_bytes += size_bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::pipeline::{ManifestConfig, OutputConfig};
    use flex_format::encode::ColumnTypeSpec;

    fn test_manifest_config() -> ManifestConfig {
        ManifestConfig {
            live_ttl: "1h".into(),
            merged_interval: "1h".into(),
            merged_ttl: "24h".into(),
            base: None,
        }
    }

    fn test_output_config() -> OutputConfig {
        OutputConfig {
            format: "mfb".into(),
            gcs_bucket: None,
            compress: "gzip".into(),
            shard_format: None,
            base_name: None,
            static_columns: vec![
                ColumnTypeSpec { name: "entity_id".into(), col_type: "string".into(), source: None },
                ColumnTypeSpec { name: "region".into(), col_type: "string".into(), source: None },
            ],
            temporal_columns: vec![
                ColumnTypeSpec { name: "bytes_in".into(), col_type: "int64".into(), source: None },
                ColumnTypeSpec { name: "bytes_out".into(), col_type: "int64".into(), source: None },
            ],
            shard_period: "60s".into(),
            epoch_interval: "10s".into(),
            flush_mode: "on_close".into(),
            allowed_lateness: "10s".into(),
            manifest: None,
            merge_partitions: false,
            derived_columns: vec![],
            geometry: None,
            entity_key: None,
            bq_sink: None,
            late_records: None,
            dgf: None,
            h3f: None,
        }
    }

    /// GFB with several epochs per shard states both grains: epochInterval is
    /// the epoch (what FlexDB maps time with), shardInterval the file cadence
    /// (what a time-based file locator needs). Single-grain outputs omit it.
    #[test]
    fn test_gfb_multi_epoch_manifest_states_shard_interval() {
        let gfb: OutputConfig = serde_yaml::from_str(r#"
format: gfb
gcs_bucket: /unused
shard_period: 60s
epoch_interval: 10s
merge_partitions: true
entity_key: id
geometry:
  type: point
  has_altitude: true
  geom_is_temporal: true
  position_columns: { lon: lon, lat: lat, alt: alt }
static_columns: []
temporal_columns: []
"#).unwrap();
        let m = StreamingManifest::from_config("geo", "geo", &gfb, &test_manifest_config(), None);
        assert_eq!(m.live.epoch_interval, 10);
        assert_eq!(m.live.shard_epochs, Some(6));
        assert_eq!(m.live.shard_interval, Some(60));
        let json: serde_json::Value = serde_json::from_slice(&m.to_json().unwrap()).unwrap();
        assert_eq!(json["live"]["shardInterval"], 60);

        let mfb = StreamingManifest::from_config("t", "t", &test_output_config(), &test_manifest_config(), None);
        assert_eq!(mfb.live.shard_interval, None);
        let json: serde_json::Value = serde_json::from_slice(&mfb.to_json().unwrap()).unwrap();
        assert!(json["live"].get("shardInterval").is_none());
    }

    /// `shardEpochs`/`shardInterval` are written exactly when the multi-epoch
    /// assembler runs, for any format it supports. Otherwise each file is one
    /// epoch and saying `shardEpochs: 6` would mis-describe it.
    #[test]
    fn test_shard_epochs_written_only_when_assembler_active() {
        let base = "gcs_bucket: /unused\nentity_key: id\nstatic_columns: [{ name: id, type: string }]\n\
                    temporal_columns: [{ name: n, type: int64 }]\n";
        for (yaml, active) in [
            ("format: gfb\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: mfb\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: h3f\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: gfb\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: false\n", false),
            ("format: mfb\nshard_period: 60s\nepoch_interval: 10s\n", false),
            ("format: h3f\nshard_period: 10s\nepoch_interval: 10s\nmerge_partitions: true\n", false),
            ("format: dgf\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n", true),
            ("format: dgf\nshard_period: 10s\nepoch_interval: 10s\nmerge_partitions: true\n", false),
        ] {
            let output: OutputConfig = serde_yaml::from_str(&format!("{yaml}{base}")).unwrap();
            let m = StreamingManifest::from_config("p", "t", &output, &test_manifest_config(), None);
            let json: serde_json::Value = serde_json::from_slice(&m.to_json().unwrap()).unwrap();
            assert_eq!(json["live"]["epochInterval"], 10, "{yaml}");
            if yaml.starts_with("format: mfb") {
                // Multi-epoch MFB names its entity key (files join by it).
                assert_eq!(json.get("entityKey").is_some(), active, "{yaml}");
            }
            if active {
                assert_eq!((json["live"]["shardEpochs"].as_u64(), json["live"]["shardInterval"].as_u64()), (Some(6), Some(60)), "{yaml}");
            } else {
                assert!(json["live"].get("shardEpochs").is_none() && json["live"].get("shardInterval").is_none(), "{yaml}");
            }
        }
    }

    /// `dgf-streaming`: keyed on `_dg_cell_id` (uint64, listed as a static
    /// column) single- or multi-epoch, with the grid dataset passed through.
    #[test]
    fn test_dgf_streaming_manifest() {
        let yaml = "format: dgf\ngcs_bucket: /unused\nshard_period: 60s\nepoch_interval: 10s\nmerge_partitions: true\n\
                    dgf: { cell_id_column: dg_cell_id, grid: /data/grid/pressure_grid.manifest.json }\n\
                    temporal_columns: [{ name: pressure, type: float32 }]\n";
        let output: OutputConfig = serde_yaml::from_str(yaml).unwrap();
        output.validate().unwrap();
        let m = StreamingManifest::from_config("wx", "wx", &output, &test_manifest_config(), None);
        let json: serde_json::Value = serde_json::from_slice(&m.to_json().unwrap()).unwrap();
        assert_eq!(json["format"], "dgf-streaming");
        assert_eq!(json["entityKey"], serde_json::json!({ "name": "_dg_cell_id", "type": "uint64" }));
        assert_eq!(json["grid"], "/data/grid/pressure_grid.manifest.json");
        assert!(json.get("mesh").is_none() && json.get("base").is_none());
        assert_eq!(json["live"]["filePattern"], "wx-w{window_start}.shd4");
        assert_eq!((json["live"]["shardEpochs"].as_u64(), json["live"]["shardInterval"].as_u64()), (Some(6), Some(60)));
        let cols: Vec<(String, String, bool)> = m.columns.iter().map(|c| (c.name.clone(), c.col_type.clone(), c.temporal)).collect();
        assert_eq!(cols, vec![
            ("_dg_cell_id".into(), "uint64".into(), false),
            ("pressure".into(), "float32".into(), true),
        ]);
        // The manifest FlexDB parses: streaming, epochs per file, the key.
        let flex: flexdb::catalog::manifest::FlexManifest = serde_json::from_value(json).unwrap();
        assert!(flex.is_streaming());
        assert_eq!(flex.entity_key.unwrap().name, "_dg_cell_id");

        // Single-epoch: same key, no shardEpochs/shardInterval.
        let single: OutputConfig = serde_yaml::from_str(&yaml.replace("shard_period: 60s", "shard_period: 10s")).unwrap();
        let json: serde_json::Value =
            serde_json::from_slice(&StreamingManifest::from_config("wx", "wx", &single, &test_manifest_config(), None).to_json().unwrap()).unwrap();
        assert_eq!(json["entityKey"]["name"], "_dg_cell_id");
        assert!(json["live"].get("shardEpochs").is_none());
    }

    #[test]
    fn test_h3f_manifest_grid_and_mesh_passthrough() {
        let output: OutputConfig = serde_yaml::from_str(
            "format: h3f\nh3f: { grid: grid/cells.manifest.json, mesh: mesh/h3-r5/ }\n\
             temporal_columns: [{ name: n, type: int64 }]\n",
        ).unwrap();
        let json: serde_json::Value = serde_json::from_slice(
            &StreamingManifest::from_config("p", "t", &output, &test_manifest_config(), None).to_json().unwrap(),
        ).unwrap();
        assert_eq!((json["grid"].as_str(), json["mesh"].as_str()), (Some("grid/cells.manifest.json"), Some("mesh/h3-r5/")));
        let plain = StreamingManifest::from_config("p", "t", &test_output_config(), &test_manifest_config(), None);
        let json: serde_json::Value = serde_json::from_slice(&plain.to_json().unwrap()).unwrap();
        assert!(json.get("grid").is_none() && json.get("mesh").is_none());
    }

    #[test]
    fn test_manifest_from_config_includes_columns() {
        let output = test_output_config();
        let manifest_cfg = test_manifest_config();

        let manifest = StreamingManifest::from_config(
            "test-pipeline", "test-table", &output, &manifest_cfg, None,
        );

        assert!(!manifest.columns.is_empty(), "Manifest must include columns");
        assert_eq!(manifest.columns.len(), 4, "Expected 2 static + 2 temporal columns");

        // Verify static columns
        assert!(!manifest.columns[0].temporal);
        assert!(!manifest.columns[1].temporal);
        assert_eq!(manifest.columns[0].name, "entity_id");
        assert_eq!(manifest.columns[1].name, "region");

        // Verify temporal columns
        assert!(manifest.columns[2].temporal);
        assert!(manifest.columns[3].temporal);
        assert_eq!(manifest.columns[2].name, "bytes_in");
        assert_eq!(manifest.columns[3].name, "bytes_out");
    }

    #[test]
    fn test_manifest_override_columns_takes_precedence() {
        let output = test_output_config();
        let manifest_cfg = test_manifest_config();

        let override_cols = vec![
            ManifestColumn { name: "msid".into(), col_type: "string".into(), temporal: false, fields: None },
            ManifestColumn { name: "packets".into(), col_type: "int64".into(), temporal: true, fields: None },
            ManifestColumn { name: "bytes".into(), col_type: "int64".into(), temporal: true, fields: None },
        ];

        let manifest = StreamingManifest::from_config(
            "test-pipeline", "test-table", &output, &manifest_cfg, Some(override_cols),
        );

        // Override should take precedence over output.static_columns/temporal_columns
        assert_eq!(manifest.columns.len(), 3);
        assert_eq!(manifest.columns[0].name, "msid");
        assert_eq!(manifest.columns[1].name, "packets");
        assert_eq!(manifest.columns[2].name, "bytes");
    }

    #[test]
    fn test_manifest_empty_output_columns_produces_empty() {
        let mut output = test_output_config();
        output.static_columns = vec![];
        output.temporal_columns = vec![];
        let manifest_cfg = test_manifest_config();

        let manifest = StreamingManifest::from_config(
            "test-pipeline", "test-table", &output, &manifest_cfg, None,
        );

        assert!(manifest.columns.is_empty(), "Empty output columns should produce empty manifest columns");
    }

    #[test]
    fn test_manifest_json_includes_columns_when_present() {
        let output = test_output_config();
        let manifest_cfg = test_manifest_config();

        let manifest = StreamingManifest::from_config(
            "test-pipeline", "test-table", &output, &manifest_cfg, None,
        );

        let json = manifest.to_json().unwrap();
        let json_str = String::from_utf8(json).unwrap();

        assert!(json_str.contains("\"columns\""), "JSON must contain 'columns' key when columns are present");
        assert!(json_str.contains("\"entity_id\""), "JSON must contain column names");
        assert!(json_str.contains("\"bytes_in\""), "JSON must contain temporal column names");
    }

    #[test]
    fn test_manifest_json_omits_columns_when_empty() {
        let mut output = test_output_config();
        output.static_columns = vec![];
        output.temporal_columns = vec![];
        let manifest_cfg = test_manifest_config();

        let manifest = StreamingManifest::from_config(
            "test-pipeline", "test-table", &output, &manifest_cfg, None,
        );

        let json = manifest.to_json().unwrap();
        let json_str = String::from_utf8(json).unwrap();

        // skip_serializing_if = "Vec::is_empty" should omit columns
        assert!(!json_str.contains("\"columns\""), "JSON should omit 'columns' key when empty");
    }

    #[test]
    fn test_file_prefix_dedup_single_table() {
        // When pipeline == table (single-table pipeline), no doubling
        assert_eq!(
            StreamingManifest::file_prefix("level1-ndr-flight-tracks", "level1-ndr-flight-tracks"),
            "level1-ndr-flight-tracks",
            "Should NOT double the name when pipeline == table"
        );
    }

    #[test]
    fn test_file_prefix_dedup_multi_table() {
        // When pipeline != table (multi-table pipeline), use both
        assert_eq!(
            StreamingManifest::file_prefix("level1-statpush-mmlb", "flq"),
            "level1-statpush-mmlb-flq",
            "Should use pipeline-table when they differ"
        );
    }

    #[test]
    fn shd4_output_names_shd4_files_in_every_pattern() {
        let output = test_output_config(); // shard_format unset: SHD4
        let manifest = StreamingManifest::from_config("iot", "iot", &output, &test_manifest_config(), None);
        assert_eq!(manifest.live.file_pattern, "iot-w{window_start}.shd4");
        assert_eq!(manifest.merged.file_pattern, "iot-merged-w{window_start}.shd4");
        let late = StreamingManifest::late_from_primary(&manifest);
        assert_eq!(late.live.file_pattern, "iot-late/iot-w{window_start}-late.shd4");
        assert_eq!(late.merged.file_pattern, "iot-late/iot-merged-w{window_start}-late.shd4");
        // shard_format: shd3 (internal datasets) names .shd3 files.
        let mut v3_output = test_output_config();
        v3_output.shard_format = Some("shd3".into());
        let v3 = StreamingManifest::from_config("iot", "iot", &v3_output, &test_manifest_config(), None);
        assert_eq!(v3.live.file_pattern, "iot-w{window_start}.shd3");
        assert!(StreamingManifest::late_from_primary(&v3).live.file_pattern.ends_with("-late.shd3"));
    }

    #[test]
    fn test_manifest_filepattern_no_doubled_prefix_single_table() {
        // Regression: single-table pipeline should NOT produce doubled filePattern
        let output = test_output_config();
        let manifest_cfg = test_manifest_config();

        let manifest = StreamingManifest::from_config(
            "level1-ndr-flight-tracks", "level1-ndr-flight-tracks",
            &output, &manifest_cfg, None,
        );

        // Live pattern: {pipeline}-w{window_start}.shd4
        assert_eq!(
            manifest.live.file_pattern,
            "level1-ndr-flight-tracks-w{window_start}.shd4",
            "Live pattern should use uniform naming"
        );
        assert!(
            !manifest.live.file_pattern.contains("level1-ndr-flight-tracks-level1-ndr-flight-tracks"),
            "Live pattern '{}' must NOT have doubled prefix",
            manifest.live.file_pattern
        );

        // Merged pattern too
        assert!(
            manifest.merged.file_pattern.starts_with("level1-ndr-flight-tracks-merged"),
            "Merged pattern '{}' should start with single pipeline name",
            manifest.merged.file_pattern
        );
    }

    #[test]
    fn test_retarget_table_names_the_sub_table_files() {
        // A sub-table manifest cloned from the pipeline-level one carries
        // `{pipeline}-w…`, which matches no file when the pipeline writes one
        // table per json_unnest entry (`{pipeline}-{table}-w…`).
        let pipeline_level = StreamingManifest::from_config(
            "site-flat", "site-flat",
            &test_output_config(), &test_manifest_config(), None,
        );
        assert_eq!(pipeline_level.live.file_pattern, "site-flat-w{window_start}.shd4");

        let mut sub = pipeline_level.clone();
        sub.retarget_table("east");
        assert_eq!(sub.table, "east");
        assert_eq!(sub.live.file_pattern, "site-flat-east-w{window_start}.shd4");
        assert_eq!(sub.merged.file_pattern, "site-flat-east-merged-w{window_start}.shd4");

        // Same result as building the table's manifest directly.
        let direct = StreamingManifest::from_config(
            "site-flat", "east",
            &test_output_config(), &test_manifest_config(), None,
        );
        assert_eq!(sub.live.file_pattern, direct.live.file_pattern);
        assert_eq!(sub.merged.file_pattern, direct.merged.file_pattern);

        // Idempotent, and a table that is the pipeline stays un-doubled.
        sub.retarget_table("east");
        assert_eq!(sub.live.file_pattern, direct.live.file_pattern);
        let mut same = pipeline_level.clone();
        same.retarget_table("site-flat");
        assert_eq!(same.live.file_pattern, "site-flat-w{window_start}.shd4");
    }

    #[test]
    fn test_retarget_table_leaves_late_manifest_alone() {
        let primary = StreamingManifest::from_config(
            "iot", "iot", &test_output_config(), &test_manifest_config(), None,
        );
        let mut late = StreamingManifest::late_from_primary(&primary);
        let before = (late.live.file_pattern.clone(), late.merged.file_pattern.clone());
        late.retarget_table("iot-late");
        assert_eq!((late.live.file_pattern, late.merged.file_pattern), before);
    }

    #[test]
    fn test_manifest_filepattern_multi_table_preserves_both() {
        // Multi-table pipelines should still use pipeline-table
        let output = test_output_config();
        let manifest_cfg = test_manifest_config();

        let manifest = StreamingManifest::from_config(
            "level1-statpush-mmlb", "flq",
            &output, &manifest_cfg, None,
        );

        assert_eq!(
            manifest.live.file_pattern,
            "level1-statpush-mmlb-flq-w{window_start}.shd4",
            "Multi-table live pattern should have pipeline-table prefix"
        );
    }

    #[test]
    fn test_arrow_type_to_flex_lists_roundtrip() {
        use arrow::datatypes::{DataType, Field, TimeUnit};
        use std::sync::Arc;
        let li = |dt: DataType| DataType::List(Arc::new(Field::new("item", dt, true)));

        // Regression: List types must map to the canonical `list_<inner>` strings
        // that flex_format::schema::type_from_str round-trips — NOT fall through to
        // "string" (which silently corrupted every array column on merge backfill).
        assert_eq!(StreamingManifest::arrow_type_to_flex(&li(DataType::Int32)), "list_int32");
        assert_eq!(StreamingManifest::arrow_type_to_flex(&li(DataType::Int64)), "list_int64");
        assert_eq!(StreamingManifest::arrow_type_to_flex(&li(DataType::Float64)), "list_float64");
        assert_eq!(StreamingManifest::arrow_type_to_flex(&li(DataType::Float32)), "list_float32");
        assert_eq!(StreamingManifest::arrow_type_to_flex(&li(DataType::Utf8)), "list_string");
        assert_eq!(StreamingManifest::arrow_type_to_flex(&li(DataType::Boolean)), "list_boolean");
        assert_eq!(
            StreamingManifest::arrow_type_to_flex(&li(DataType::Timestamp(TimeUnit::Second, None))),
            "list_timestamp_s"
        );
        // Scalars unchanged.
        assert_eq!(StreamingManifest::arrow_type_to_flex(&DataType::Int32), "i32");
        assert_eq!(StreamingManifest::arrow_type_to_flex(&DataType::Float64), "f64");
    }

    #[test]
    fn list_of_struct_is_declared_as_list_struct() {
        use arrow::datatypes::{DataType, Field, Fields};
        use std::sync::Arc;
        let fields: Fields = vec![Field::new("a", DataType::Float64, true)].into();
        let dt = DataType::List(Arc::new(Field::new("item", DataType::Struct(fields), false)));
        assert_eq!(StreamingManifest::arrow_type_to_flex(&dt), "list_struct");

        let members = StreamingManifest::struct_fields_for(&dt).unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].name, "a");
        assert_eq!(members[0].col_type, "float64");
    }

    #[test]
    fn unrecognised_list_inner_type_is_not_silently_called_string() {
        use arrow::datatypes::DataType;
        // Regression for the `_ => "string"` fallthrough: a type we cannot name
        // must be visible, not quietly mistyped.
        let out = StreamingManifest::arrow_list_inner_to_flex(&DataType::Binary);
        assert_ne!(
            out, "string",
            "unknown inner types must not masquerade as string"
        );
    }
}
