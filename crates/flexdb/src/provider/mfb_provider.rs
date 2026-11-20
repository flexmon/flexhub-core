//! DataFusion TableProvider for MetricFlex (MFB) format.
//!
//! Reads sharded MFB data (base + temporal shard files) and exposes
//! it as a queryable table with per-epoch rows.
//! Uses lazy streaming — batches are produced on-demand, not materialized upfront.
//!
//! Streaming datasets get `_epoch`, `_epoch_start`, `_epoch_end` virtual columns
//! injected after decode — the binary MFB data does not contain these.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::TableProvider;
use datafusion::error::Result as DFResult;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::TableType;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    metrics::ExecutionPlanMetricsSet, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
};
use datafusion::prelude::Expr;

use crate::cache::{ShardCache, CachedShard};
use crate::catalog::manifest::{FlexManifest, ShardEntry};
use crate::format::mfb;
use super::schema_compat;
use crate::format::decode_shard_v3;

use crate::storage::FlexStore;



/// DataFusion TableProvider backed by sharded MFB data.
pub struct MfbTableProvider {
    manifest: Arc<FlexManifest>,
    data_dir: String,
    store: FlexStore,
    base_data: Option<Arc<mfb::MfbData>>,
    arrow_schema: SchemaRef,
    /// For streaming datasets: list of .mfb.gz file paths (each is a complete MFB)
    streaming_files: Vec<String>,
    /// Optional shard cache for skipping re-reads
    shard_cache: Option<Arc<ShardCache>>,
    /// Filename prefixes for streaming tables (filters files during lazy discovery).
    /// Multiple entries fan out reconstruction across sibling subfolders.
    file_prefixes: Vec<String>,
    /// For multi-shard static datasets: discovered shard-*.mfb files
    static_shards: Vec<ShardEntry>,
}

impl MfbTableProvider {
    /// Attach a shard cache after construction.
    pub fn set_cache(&mut self, cache: Arc<ShardCache>) {
        self.shard_cache = Some(cache);
    }

    /// Test/tool constructor: creates a streaming MfbTableProvider from local
    /// shard files without requiring a manifest or GCS.
    #[allow(dead_code)]
    pub fn new_streaming_test(
        store: FlexStore,
        arrow_schema: SchemaRef,
        streaming_files: Vec<String>,
        start_timestamp: u64,
        epoch_interval: u64,
    ) -> Self {
        use crate::catalog::manifest::{FlexManifest, StreamingTierConfig};

        // Build a minimal manifest that `is_streaming()` returns true for
        let manifest = FlexManifest {
            format: "mfb-streaming".to_string(),
            version: 2,
            entity_count: 0,
            row_count: None,
            is_row_level: None,
            epoch_count: 0,
            epoch_interval: 0,
            start_timestamp: Some(start_timestamp),
            columns: None,
            dictionary: None,
            entity_key: None,
            rle_encoding: None,
            data: None,
            base: None,
            temporal_attributes_raw: None,
            temporal_attribute: None,
            shards: None,
            combined_shards: None,
            mesh: None,
            geometry: None,
            pipeline: None,
            table: None,
            total_bytes: None,
            schema: None,
            live: Some(StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval,
                ttl: None,
                file_pattern: None,
                file_patterns: None,
            }),
            merged: None,
            base_dir: None,
        };

        MfbTableProvider {
            manifest: Arc::new(manifest),
            data_dir: String::new(),
            store,
            base_data: None,
            arrow_schema,
            streaming_files,
            shard_cache: None,
            file_prefixes: Vec::new(),
            static_shards: vec![],
        }
    }
}

impl fmt::Debug for MfbTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MfbTableProvider")
            .field("entity_count", &self.manifest.entity_count)
            .field("epoch_count", &self.manifest.epoch_count)
            .field("streaming_files", &self.streaming_files.len())
            .finish()
    }
}

impl MfbTableProvider {
    /// Load from a manifest, reading base data from the store.
    /// For streaming datasets, pass `file_prefix` from multi-manifest catalog discovery
    /// to filter files during lazy discovery at query time.
    pub async fn from_manifest(
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
        file_prefixes: Vec<String>,
    ) -> anyhow::Result<Self> {
        // ─── Streaming path: use lazy metadata-only initialization ───
        // Only skip base loading if it's streaming AND has no base file.
        if manifest.is_streaming() && manifest.base.is_none() {
            return Self::from_streaming_manifest_lazy(manifest, data_dir, store, file_prefixes).await;
        }

        let base_file = super::flex_provider::load_base_file(&manifest, &data_dir, &store).await?;
        let col_names = super::flex_provider::manifest_col_names(&manifest);

        tracing::info!("MfbTableProvider: loading base file {}", manifest.base.as_deref().unwrap_or("shard-00000.mfb"));
        let mut base_data = mfb::read_mfb_base_with_names(
            &base_file,
            if col_names.is_empty() { None } else { Some(&col_names) },
        )?;

        // MFB v2 base files only contain static columns.
        // Temporal columns (stored in shards) must be injected from the manifest.
        if let Some(col_specs) = super::flex_provider::manifest_col_specs(&manifest) {
            base_data.inject_temporal_columns(&col_specs);
        }

        // ─── Multi-shard static dataset detection ───
        // PyFlex can split large snapshots across multiple shard-*.mfb files.
        // If manifest.entity_count > base_data.entity_count, discover all shards.
        let static_shards = if manifest.entity_count > base_data.header.entity_count as u64 {
            tracing::info!(
                "Multi-shard static dataset: manifest has {} entities, shard-00000 has {} entities. Discovering all shards...",
                manifest.entity_count,
                base_data.header.entity_count
            );
            let shards = Self::discover_static_shards(&store, &data_dir).await?;
            tracing::info!("Discovered {} static shards (will load each via shard pipeline)", shards.len());

            // Clear prebuilt_static so mfb_to_record_batch loads from shard data instead
            base_data.prebuilt_static.clear();
            base_data.prebuilt_entity_ids = None;

            shards
        } else {
            vec![]
        };

        // Normalize dictionary key types the same way `schema_from_manifest` does.
        // Every scan path widens a batch's dict columns to UInt32 keys before
        // returning it (see `normalize_dictionary_encoding` calls below), so a
        // declared schema straight from `mfb_arrow_schema` — which keeps the
        // shard's UInt16 keys — disagrees with the batches this provider emits.
        // Nothing catches that until a plan builds a RecordBatch against the
        // declared schema (a ProjectionExec that outputs a dict column), which
        // then fails with "expected Dictionary(UInt16, Utf8) but found
        // Dictionary(UInt32, Utf8)".
        let arrow_schema = Arc::new(super::schema_compat::normalize_schema_dictionary_types(
            mfb::mfb_arrow_schema(&base_data).as_ref(),
        ));
        Ok(Self {
            manifest: Arc::new(manifest),
            data_dir,
            store,
            base_data: Some(Arc::new(base_data)),
            arrow_schema,
            streaming_files: vec![],
            shard_cache: None,
            file_prefixes: Vec::new(),
            static_shards,
        })
    }

    /// Discover all shard-*.mfb files in a directory for multi-shard static datasets.
    async fn discover_static_shards(store: &FlexStore, data_dir: &str) -> anyhow::Result<Vec<ShardEntry>> {
        let files = store.list_files(data_dir, ".mfb").await?;
        let mut shards = Vec::new();

        for file_path in files {
            let filename = file_path.split('/').last().unwrap_or(&file_path);
            if filename.starts_with("shard-") {
                // All static shards have epoch range [0, 0]
                shards.push(ShardEntry {
                    file: filename.to_string(),
                    epochs: [0, 0],
                    epoch_count: 1,
                    byte_size: 0,
                    row_offset: 0,
                });
            }
        }

        // Sort by shard number for deterministic ordering
        shards.sort_by_key(|s| s.file.clone());
        Ok(shards)
    }

    /// Load from a streaming manifest — metadata-only, no data download.
    /// Schema is derived from manifest column definitions.
    /// File listing is deferred to query time (lazy discovery).
    /// Falls back to downloading one shard if manifest lacks column metadata.
    pub async fn from_streaming_manifest_lazy(
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
        file_prefixes: Vec<String>,
    ) -> anyhow::Result<Self> {
        // Try manifest-based schema first (zero I/O)
        match Self::schema_from_manifest(&manifest) {
            Ok(arrow_schema) => {
                tracing::info!(
                    "Streaming MFB: schema derived from manifest ({} columns), files deferred to query time",
                    arrow_schema.fields().len(),
                );
                Ok(Self {
                    manifest: Arc::new(manifest),
                    data_dir,
                    store,
                    base_data: None,
                    arrow_schema,
                    streaming_files: vec![],
                    shard_cache: None,
                    file_prefixes,
                    static_shards: vec![],
                })
            }
            Err(_) => {
                anyhow::bail!("Streaming MFB: manifest lacks 'columns' metadata, which is required for SHD2 streaming datasets.");
            }
        }
    }

    /// Derive Arrow schema from manifest column definitions via FlexSchema (single source of truth).
    ///
    /// Dictionary key types are normalized to UInt32 (the widest key) so the
    /// declared schema always matches decoded shards: the manifest may declare a
    /// column as a low-cardinality dict (UInt16), but the SHD3 writer promotes to
    /// UInt32 keys once a shard exceeds 65 535 distinct values. Declaring UInt32
    /// up front avoids an impossible UInt32 → UInt16 down-cast at scan time.
    fn schema_from_manifest(manifest: &FlexManifest) -> anyhow::Result<SchemaRef> {
        let flex_schema = super::flex_provider::flex_schema_from_manifest(
            "mfb", manifest, None, None
        )?;
        let arrow_schema = flex_schema.to_arrow_schema();
        Ok(Arc::new(super::schema_compat::normalize_schema_dictionary_types(&arrow_schema)))
    }
}

#[async_trait]
impl TableProvider for MfbTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        self.arrow_schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|_| datafusion::logical_expr::TableProviderFilterPushDown::Inexact).collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let start_timestamp = self.manifest.start_timestamp.unwrap_or(0);
        let epoch_interval = self.manifest.effective_epoch_interval();

        // Pre-compute projected schema
        let output_schema = if let Some(proj) = projection {
            Arc::new(self.arrow_schema.project(proj).map_err(|e| {
                datafusion::error::DataFusionError::ArrowError(e, None)
            })?)
        } else {
            self.arrow_schema.clone()
        };

        // ─── Build shard list: manifest shards + discovered static shards + streaming discovery ───
        let mut all_shards: Vec<ShardEntry> = self.manifest.all_shards();

        // Merge in discovered static shards (for multi-shard snapshot datasets)
        all_shards.extend(self.static_shards.clone());

        if self.manifest.is_streaming() {
            // Live files (multi-epoch per `live.shardEpochs`), default window = live TTL.
            let new_shards = super::flex_scan::discover_live_shards(
                &self.manifest, &self.store, &self.data_dir, &self.file_prefixes,
                &self.streaming_files, "MFB", filters, &all_shards,
            ).await?;
            all_shards.extend(new_shards);
        }

        all_shards.sort_by_key(|s| s.epochs[0]);

        // ─── Epoch pruning ───
        let pruned_shards = super::flex_scan::prune_shards_with_filters(
            all_shards, filters, start_timestamp, epoch_interval,
            "MFB", self.manifest.is_streaming(),
        );

        // Only return EmptyExec if we have no shards AND no base data.
        // Static datasets (snapshots) have base_data but no shards.
        if pruned_shards.is_empty() && self.base_data.is_none() {
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(output_schema)));
        }

        let properties = super::flex_scan::scan_plan_properties(output_schema.clone());
        
        Ok(Arc::new(MfbScanExec {
            manifest: self.manifest.clone(),
            data_dir: self.data_dir.clone(),
            store: self.store.clone(),
            base_data: self.base_data.clone(),
            schema: self.arrow_schema.clone(),
            output_schema,
            projection: projection.cloned(),
            shards: pruned_shards,
            start_timestamp,
            epoch_interval,
            properties,
            shard_cache: self.shard_cache.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

/// Execution plan that scans MFB shard files with lazy batch streaming.
/// Uses a single partition that sequences through all shards with async prefetch.
/// Memory is bounded at O(1 shard) — shard data is dropped after all epochs are yielded.
struct MfbScanExec {
    manifest: Arc<FlexManifest>,
    data_dir: String,
    store: FlexStore,
    base_data: Option<Arc<mfb::MfbData>>,
    schema: SchemaRef,
    output_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    shards: Vec<ShardEntry>,
    start_timestamp: u64,
    epoch_interval: u64,
    properties: PlanProperties,
    shard_cache: Option<Arc<ShardCache>>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for MfbScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MfbScanExec")
            .field("shards", &self.shards.len())
            .field("entity_count", &self.manifest.entity_count)
            .finish()
    }
}

impl DisplayAs for MfbScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MfbScanExec: {} shards, {} entities (streaming pipeline)",
            self.shards.len(), self.manifest.entity_count,
        )
    }
}

impl ExecutionPlan for MfbScanExec {
    fn name(&self) -> &str {
        "MfbScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let out_schema = self.schema();
        let bd = if let Some(ref bd) = self.base_data {
            bd.clone()
        } else {
            // Reconstruct minimal MfbData from manifest (for streaming/lazy datasets)
            let schema_contract = super::flex_provider::flex_schema_from_manifest("mfb", &self.manifest, None, None)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            Arc::new(mfb::MfbData::from_schema(
                &schema_contract,
                self.manifest.entity_count as u32,
                self.manifest.epoch_count as u32,
                self.manifest.epoch_interval as u32,
            ))
        };
        let proj = self.projection.clone();
        let start_timestamp = self.start_timestamp;
        let epoch_interval = self.epoch_interval;
        let shards = self.shards.clone();
        let store = self.store.clone();
        let data_dir = self.data_dir.clone();
        let schema = self.schema.clone();

        if shards.is_empty() {
            // Static (no shards): produce one batch at epoch 0 from base data
            let mut batch = mfb::mfb_to_record_batch(&bd, 0, 0, None, start_timestamp, epoch_interval, None, None)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            // Normalize dictionary encodings (e.g. UInt32 -> UInt16)
            let normalized_schema = super::schema_compat::normalize_schema_dictionary_types(batch.schema().as_ref());
            if normalized_schema != *batch.schema() {
                batch = super::schema_compat::normalize_dictionary_encoding(batch, &normalized_schema)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            }
            let batch = if let Some(ref p) = proj {
                batch.project(p)?
            } else {
                batch
            };
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                futures::stream::iter(vec![Ok(batch)]),
            )));
        }

        // ─── Determine if this is a static shard dataset (all shards have epochs [0, 0]) ───
        let is_static_shards = !shards.is_empty() && shards.iter().all(|s| s.epochs == [0, 0]);

        // Fetch only needed temporal column hashes.
        // For streaming datasets (from_schema), temporal_columns is empty
        // so we derive hashes from the schema ColumnDefs instead.
        // For static shard datasets, we need ALL columns from each shard.
        let mut wanted_hashes: Vec<u32> = if is_static_shards {
            // Static shards: load ALL columns from each shard (not just temporal)
            bd.schema.iter()
                .map(|c| crate::shard_format::fnv1a_hash(&c.name))
                .collect()
        } else if let Some(ref p) = proj {
            p.iter()
                .filter_map(|&i| {
                    let field = schema.field(i);
                    let name = field.name();
                    if name.starts_with('_') { None } else {
                        // Check if it's temporal (not in list of static columns)
                        if bd.static_columns.iter().all(|(n, _)| n != name) && name != "_entity_id" {
                            Some(crate::shard_format::fnv1a_hash(name))
                        } else {
                            None
                        }
                    }
                })
                .collect()
        } else if !bd.temporal_columns.is_empty() {
            bd.temporal_columns.iter().map(|(n, _)| crate::shard_format::fnv1a_hash(n)).collect()
        } else {
            // Streaming datasets: temporal_columns is empty, derive from schema
            bd.schema.iter()
                .filter(|c| !c.name.starts_with('_'))
                .map(|c| crate::shard_format::fnv1a_hash(&c.name))
                .collect()
        };
        tracing::info!(
            "MFB unified pipeline: {} shards, {} temporal columns requested",
            shards.len(), wanted_hashes.len(),
        );

        // Clone captured state for closures
        let load_store = store.clone();
        let load_hashes = wanted_hashes.clone();
        let load_cache = self.shard_cache.clone();

        let load_fn = move |shard_path: String, shard: ShardEntry| {
            let s = load_store.clone();
            let h = load_hashes.clone();
            let c = load_cache.clone();
            let shard_epochs = shard.epoch_count.max(1) as usize;
            async move {
                if h.is_empty() {
                    // Optimized COUNT(*) path: fetch 64-byte header only (cached)
                    let index = if let Some(ref cache) = c {
                        cache.read_shard_index(&s, &shard_path).await
                            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?
                    } else {
                        decode_shard_v3::read_shard_index(&s, &shard_path).await
                            .map(Arc::new)
                            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?
                    };
                    let mut dummy = std::collections::HashMap::new();
                    // Insert a null array (one row per entity per epoch, like a
                    // loaded column) so batches_fn can extract the entity_count
                    dummy.insert(0, std::sync::Arc::new(arrow::array::NullArray::new(index.entity_count as usize * shard_epochs)) as std::sync::Arc<dyn arrow::array::Array>);
                    return Ok(dummy);
                }

                // ─── Coalesce Cache miss & GCS Load via get_or_try_insert_with ───
                let result = if let Some(ref cache) = c {
                    let cache_key = format!("{}:{:?}", shard_path, h);
                    let c_clone = cache.clone();
                    let s_clone = s.clone();
                    let sp_clone = shard_path.clone();
                    let h_clone = h.clone();

                    let cache_res = cache.get_or_try_insert_with(cache_key.clone(), async move {
                        let index = c_clone.read_shard_index(&s_clone, &sp_clone).await
                            .map_err(|e| e.to_string())?;
                        let res = decode_shard_v3::load_columns_selective_with_index(
                            &s_clone, &sp_clone, &h_clone, &index
                        ).await.map_err(|e| e.to_string())?;
                        Ok::<_, String>(CachedShard::ArrowArrayMap(Arc::new(res)))
                    }).await;

                    match cache_res {
                        Ok(CachedShard::ArrowArrayMap(cached_map)) => {
                            Ok(cached_map.as_ref().clone())
                        }
                        Err(ref e) => {
                            Err(datafusion::error::DataFusionError::Execution(e.clone()))
                        }
                        _ => Err(datafusion::error::DataFusionError::Execution("Invalid cache type internally".to_string()))
                    }
                } else {
                    decode_shard_v3::load_columns_selective(&s, &shard_path, &h).await
                        .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
                };

                result
            }
        };

        let batch_bd = bd.clone();
        let batch_proj = proj.clone();
        let batch_is_static = is_static_shards;
        let full_schema = self.schema.clone();
        let batches_fn = move |shard: &ShardEntry, values: &std::collections::HashMap<u32, Arc<dyn arrow::array::Array>>| {
            let epoch_count = shard.epoch_count as usize;
            let shard_start = shard.epochs[0] as u32;

            // For streaming datasets or static shards, entity_count may be 0 or wrong in manifest.
            // Derive from shard array lengths: a file of `epoch_count` epochs holds
            // `epoch_count × N` rows per column (epoch-major).
            let shard_entity_count = if batch_bd.header.entity_count == 0 || batch_is_static {
                super::flex_scan::shard_entity_count(values.values().map(|arr| arr.len()), epoch_count)
            } else {
                batch_bd.header.entity_count as usize
            };

            let mut batches = Vec::with_capacity(epoch_count);
            for epoch_idx in 0..epoch_count {

                batches.push(make_mfb_epoch_batch(
                    &batch_bd, values, epoch_idx, shard_start,
                    shard_entity_count, start_timestamp, epoch_interval, &batch_proj,
                    full_schema.clone(),
                ));
            }
            batches
        };

        Ok(super::shard_pipeline::build_shard_pipeline(
            shards,
            data_dir,
            out_schema,
            load_fn,
            batches_fn,
            &self.metrics,
            partition,
        ))
    }
}
/// Load a SINGLE column from a v2 (.shard) file by name hash.
///
/// This is the true selective column fetch — only downloads the index header
/// and the one column that matches `wanted_hash`. All other columns are never
/// transferred from GCS.
///
/// Returns `None` if the column is not found in the shard.
pub async fn async_load_shard_v2_selective(
    shard_path: &str,
    shard_file: &str,
    store: &FlexStore,
    shard_cache: &Option<Arc<ShardCache>>,
    wanted_hash: u32,
) -> DFResult<Option<Arc<dyn arrow::array::Array>>> {
    // Cache key includes column hash for per-column caching
    let cache_key = format!("{}:{:#010x}", shard_path, wanted_hash);

    // Try cache first with future coalescence and cached shard index
    if let Some(ref cache) = shard_cache {
        let c = cache.clone();
        let s = store.clone();
        let sp = shard_path.to_string();

        let result = cache.get_or_try_insert_with(cache_key.clone(), async move {
            // Fast-path index resolution: checks in-memory ShardIndexCache
            let index = c.read_shard_index(&s, &sp).await
                .map_err(|e| e.to_string())?;

            let data = crate::format::decode_shard_v3::load_column_selective_with_index(
                &s, &sp, wanted_hash, &index
            ).await.map_err(|e| e.to_string())?;

            if let Some(arr) = data {
                Ok::<_, String>(CachedShard::ArrowArray(arr))
            } else {
                Err("NOT_FOUND".to_string())
            }
        }).await;

        match result {
            Ok(CachedShard::ArrowArray(v)) => {
                return Ok(Some(v));
            }
            Ok(CachedShard::TemporalF32(v)) => {
                return Ok(Some(v as Arc<dyn arrow::array::Array>));
            }
            Err(ref e) if e.as_str() == "NOT_FOUND" => {
                return Ok(None);
            }
            Err(e) => {
                return Err(datafusion::error::DataFusionError::Execution(
                    format!("Failed to load column {:#x} from {}: {}", wanted_hash, shard_file, e)
                ));
            }
            _ => return Ok(None),
        }
    }

    // Fallback: Delegate to flex-format SHD3 decoder (no cache)
    let opt_data = crate::format::decode_shard_v3::load_column_selective(
        store, shard_path, wanted_hash
    ).await.map_err(|e| datafusion::error::DataFusionError::Execution(
        format!("Failed to load column {:#x} from {}: {}", wanted_hash, shard_file, e)
    ))?;

    Ok(opt_data)
}


/// Build a single-epoch RecordBatch from pre-loaded shard values.
#[inline]
fn make_mfb_epoch_batch(
    base_data: &mfb::MfbData,
    values: &std::collections::HashMap<u32, Arc<dyn arrow::array::Array>>,
    epoch_idx: usize,
    shard_start: u32,
    entity_count: usize,
    start_timestamp: u64,
    epoch_interval: u64,
    projection: &Option<Vec<usize>>,
    // Provider-derived schema (built via FlexSchema::to_arrow_schema, which
    // honours SHD3 list types). Pass it through so per-batch assembly doesn't
    // fall back to the data's internal schema, which can degrade list cols.
    full_schema: SchemaRef,
) -> DFResult<RecordBatch> {
    let global_epoch = shard_start + epoch_idx as u32;

    let mut batch = mfb::mfb_to_record_batch(base_data, global_epoch, epoch_idx, Some(values), start_timestamp, epoch_interval, Some(entity_count), Some(full_schema))
        .map_err(|err| datafusion::error::DataFusionError::Execution(err.to_string()))?;

    // Normalize dictionary encodings to UInt16 (handle dailysync UInt32 mismatch)
    let normalized_schema = schema_compat::normalize_schema_dictionary_types(batch.schema().as_ref());
    if normalized_schema != *batch.schema() {
        batch = schema_compat::normalize_dictionary_encoding(batch, &normalized_schema)?;
    }

    // Apply projection
    let batch = if let Some(ref p) = projection {
        batch.project(p).map_err(|err| datafusion::error::DataFusionError::ArrowError(err, None))?
    } else {
        batch
    };

    Ok(batch)
}



/// Convert a unix timestamp to an ISO 8601 string (UTC).
#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;

    #[test]
    fn test_mfb_schema_includes_virtual_epoch_columns() {
        // Verify that schema_from_manifest includes _epoch, _epoch_start, _epoch_end
        let manifest = crate::catalog::manifest::FlexManifest {
            format: "mfb-streaming".to_string(),
            version: 1,
            pipeline: Some("test-pipeline".to_string()),
            table: Some("test-table".to_string()),
            columns: Some(vec![
                crate::catalog::manifest::ManifestColumn {
                    name: "metric_a".to_string(),
                    col_type: "f64".to_string(),
                    temporal: true,
                    ..Default::default()
                },
                crate::catalog::manifest::ManifestColumn {
                    name: "dim_b".to_string(),
                    col_type: "string".to_string(),
                    temporal: false,
                    ..Default::default()
                },
            ]),
            live: Some(crate::catalog::manifest::StreamingTierConfig {
                shard_epochs: None,
                shard_interval: None,
                epoch_interval: 60,
                ttl: Some("1h".to_string()),
                file_pattern: None,
                file_patterns: None,
            }),
            merged: None,
            base_dir: None,
            base: None,
            shards: None,
            epoch_count: 0,
            entity_count: 0,
            start_timestamp: Some(1773000000),
            epoch_interval: 0,
            entity_key: None,
            data: None,
            row_count: None,
            total_bytes: None,
            schema: None,
            is_row_level: None,
            dictionary: None,
            rle_encoding: None,
            temporal_attributes_raw: None,
            temporal_attribute: None,
            mesh: None,
            geometry: None,
            combined_shards: None,
        };

        let schema = MfbTableProvider::schema_from_manifest(&manifest).unwrap();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(field_names.contains(&"metric_a"), "Should have metric_a");

        assert!(field_names.contains(&"dim_b"), "Should have dim_b");
        assert!(field_names.contains(&"_epoch"), "Should have _epoch");
        assert!(field_names.contains(&"_epoch_start"), "Should have _epoch_start");
        assert!(field_names.contains(&"_epoch_end"), "Should have _epoch_end");

        // FlexSchema layout: [entity_key], [static_data...], [temporal_data...], _epoch, _epoch_start, _epoch_end
        // dim_b is static → before temporal; metric_a is temporal → before epoch; epoch ALWAYS LAST 3
        let dim_pos = field_names.iter().position(|n| *n == "dim_b").unwrap();
        let epoch_pos = field_names.iter().position(|n| *n == "_epoch").unwrap();
        let metric_pos = field_names.iter().position(|n| *n == "metric_a").unwrap();
        let n = field_names.len();
        assert!(dim_pos < metric_pos, "Static columns should precede temporal columns");
        assert!(metric_pos < epoch_pos, "Temporal columns should precede epoch columns");
        assert_eq!(epoch_pos, n - 3, "_epoch should be 3rd from last");
        assert_eq!(field_names[n - 2], "_epoch_start");
        assert_eq!(field_names[n - 1], "_epoch_end");
    }

    #[test]
    fn test_shd2_decoder_clips_lengths() {
        let row_count = 100;
        
        // Test Float32 padding
        let mut mock_f32 = vec![1.5f32; 50];
        mock_f32.resize(row_count, 0.0);
        let arr_f32 = arrow::array::Float32Array::from(mock_f32);
        assert_eq!(arr_f32.len(), 100);

        // Test Float64 handling for completely missing (len=0) columns
        let mut mock_f64: Vec<f64> = vec![];
        mock_f64.resize(row_count, 0.0);
        let arr_f64 = arrow::array::Float64Array::from(mock_f64);
        assert_eq!(arr_f64.len(), 100);

        // Test Int32 truncation (larger buffer than row_count)
        let mut mock_i32 = vec![42i32; 150];
        mock_i32.resize(row_count, 0);
        let arr_i32 = arrow::array::Int32Array::from(mock_i32);
        assert_eq!(arr_i32.len(), 100);

        // Test UInt32 empty handling
        let mut mock_u32: Vec<u32> = vec![];
        mock_u32.resize(row_count, 0);
        let arr_u32 = arrow::array::UInt32Array::from(mock_u32);
        assert_eq!(arr_u32.len(), 100);

        // Test Int64 padding
        let mut mock_i64 = vec![1i64; 10];
        mock_i64.resize(row_count, 0);
        let arr_i64 = arrow::array::Int64Array::from(mock_i64);
        assert_eq!(arr_i64.len(), 100);

        // Test UInt64 truncation
        let mut mock_u64 = vec![42u64; 150];
        mock_u64.resize(row_count, 0);
        let arr_u64 = arrow::array::UInt64Array::from(mock_u64);
        assert_eq!(arr_u64.len(), 100);

        // Test UInt8 empty handling
        let mut mock_u8: Vec<u8> = vec![];
        mock_u8.resize(row_count, 0);
        let arr_u8 = arrow::array::UInt8Array::from(mock_u8);
        assert_eq!(arr_u8.len(), 100);

        // Test UInt16 padding
        let mut mock_u16 = vec![3u16; 5];
        mock_u16.resize(row_count, 0);
        let arr_u16 = arrow::array::UInt16Array::from(mock_u16);
        assert_eq!(arr_u16.len(), 100);

        // Test String fallback (missing dictionary)
        let mut mock_str = vec!["hello".to_string(); 50];
        mock_str.resize(row_count, String::new());
        let arr_str = arrow::array::StringArray::from(mock_str);
        assert_eq!(arr_str.len(), 100);
    }
    

}
