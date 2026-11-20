//! DataFusion TableProvider for GeoFlex (GFB) format.
//!
//! GFB shards carry per-epoch geometry (lon/lat/alt).
//! Uses lazy streaming — batches produced on-demand via unfold.
//! Geometry skip optimization: non-spatial queries skip 75% of shard data.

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
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, PlanProperties,
};
use datafusion::prelude::Expr;

use crate::cache::{ShardCache, CachedShard};
use crate::catalog::manifest::{FlexManifest, ShardEntry};
use crate::format::gfb;
use crate::storage::FlexStore;


pub struct GfbTableProvider {
    manifest: Arc<FlexManifest>,
    data_dir: String,
    store: FlexStore,
    base_data: Option<Arc<gfb::GfbData>>,
    arrow_schema: SchemaRef,
    /// For streaming datasets: list of .shard file paths (each is a complete GFB v2)
    streaming_files: Vec<String>,
    shard_cache: Option<Arc<ShardCache>>,
    /// Filename prefixes for streaming tables (filters files during lazy discovery).
    /// Multiple entries fan out reconstruction across sibling subfolders.
    file_prefixes: Vec<String>,
}

impl GfbTableProvider {
    pub fn set_cache(&mut self, cache: Arc<ShardCache>) {
        self.shard_cache = Some(cache);
    }
}

impl fmt::Debug for GfbTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GfbTableProvider")
            .field("feature_count", &self.base_data.as_ref().map(|d| d.data_count).unwrap_or(0))
            .field("epoch_count", &self.manifest.epoch_count)
            .field("streaming_files", &self.streaming_files.len())
            .finish()
    }
}

impl GfbTableProvider {
    /// Load from a static/sharded manifest (requires a `base` field).
    pub async fn from_manifest(
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
        file_prefixes: Vec<String>,
    ) -> anyhow::Result<Self> {
        // ─── Streaming path: use lazy metadata-only initialization ───
        if manifest.is_streaming() {
            return Self::from_streaming_manifest_lazy(manifest, data_dir, store, file_prefixes).await;
        }

        let base_file = super::flex_provider::load_base_file(&manifest, &data_dir, &store).await?;
        let col_names = super::flex_provider::manifest_col_names(&manifest);

        let mut base_data = gfb::read_gfb_base_with_names(
            &base_file,
            if col_names.is_empty() { None } else { Some(&col_names) },
        )?;

        if let Some(ref columns) = manifest.columns {
            // Mark columns as temporal per manifest
            for schema_col in base_data.schema.iter_mut() {
                if let Some(mc) = columns.iter().find(|c| c.name == schema_col.name) {
                    schema_col.temporal = mc.temporal;
                }
            }
        }
        if let Some(col_specs) = super::flex_provider::manifest_col_specs(&manifest) {
            base_data.inject_temporal_columns(&col_specs);
        }

        let arrow_schema = gfb::gfb_arrow_schema(&base_data);
        Ok(Self {
            manifest: Arc::new(manifest),
            data_dir,
            store,
            base_data: Some(Arc::new(base_data)),
            arrow_schema,
            streaming_files: vec![],
            shard_cache: None,
            file_prefixes: Vec::new(),
        })
    }

    /// Load from a streaming manifest — metadata-only, no data download.
    /// Builds a GfbData skeleton from manifest columns for schema metadata.
    pub async fn from_streaming_manifest_lazy(
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
        file_prefixes: Vec<String>,
    ) -> anyhow::Result<Self> {
        let columns = manifest.columns.as_ref().ok_or_else(|| {
            anyhow::anyhow!("Streaming GFB manifest has no 'columns' metadata — cannot derive schema")
        })?;

        // Build col_specs for skeleton
        let col_specs: Vec<(String, String, bool)> = columns.iter()
            .map(|c| (c.name.clone(), c.col_type.clone(), c.temporal))
            .collect();

        let entity_key_name = manifest.entity_key.as_ref().map(|ek| ek.name.clone());
        // For streaming GFB, we always assume has_altitude=true for schema compatibility
        // (matching what `schema_from_manifest` does)
        let has_altitude = true;

        // Build GfbData skeleton from manifest metadata
        let base_data = gfb::GfbData::from_manifest_skeleton(
            &col_specs,
            entity_key_name,
            has_altitude,
        );
        let arrow_schema = Self::schema_from_manifest(&manifest)?;

        tracing::info!(
            "Streaming GFB: schema derived from manifest ({} fields), files deferred to query time",
            arrow_schema.fields().len(),
        );

        Ok(Self {
            manifest: Arc::new(manifest),
            data_dir,
            store,
            base_data: Some(Arc::new(base_data)),
            arrow_schema,
            streaming_files: vec![],
            shard_cache: None,
            file_prefixes,
        })
    }

    /// Derive Arrow schema from manifest column definitions via FlexSchema (single source of truth).
    fn schema_from_manifest(manifest: &FlexManifest) -> anyhow::Result<SchemaRef> {
        let flex_schema = super::flex_provider::flex_schema_from_manifest(
            "gfb", manifest,
            Some(1),     // GFB always has geometry_type = point (1)
            Some(true),  // assume altitude for backward compat
        )?;
        Ok(flex_schema.to_arrow_schema())
    }
}

#[async_trait]
impl TableProvider for GfbTableProvider {
    fn as_any(&self) -> &dyn Any { self }
    fn schema(&self) -> SchemaRef { self.arrow_schema.clone() }
    fn table_type(&self) -> TableType { TableType::Base }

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

        let base_data = self.base_data.clone()
            .ok_or_else(|| datafusion::error::DataFusionError::Execution(
                "GFB provider has no base_data".into(),
            ))?;

        // ─── Build shard list: static shards + streaming discovery ───
        let mut all_shards: Vec<ShardEntry> = self.manifest.all_shards();

        if self.manifest.is_streaming() {
            // Multi-epoch files (`live.shardEpochs`) are expanded by the shared helper.
            let new_shards = super::flex_scan::discover_live_shards(
                &self.manifest, &self.store, &self.data_dir, &self.file_prefixes,
                &self.streaming_files, "GFB", filters, &all_shards,
            ).await?;
            all_shards.extend(new_shards);
        }

        all_shards.sort_by_key(|s| s.epochs[0]);

        // ─── Epoch pruning ───
        let shards = super::flex_scan::prune_shards_with_filters(
            all_shards, filters, start_timestamp, epoch_interval,
            "GFB", self.manifest.is_streaming(),
        );

        let projected_schema = super::flex_scan::project_schema(&self.arrow_schema, projection)?;
        let properties = super::flex_scan::scan_plan_properties(projected_schema.clone());

        Ok(Arc::new(GfbScanExec {
            data_dir: self.data_dir.clone(),
            store: self.store.clone(),
            base_data,
            schema: self.arrow_schema.clone(),
            output_schema: projected_schema,
            projection: projection.cloned(),
            shards,
            start_timestamp,
            epoch_interval,
            properties,
            shard_cache: self.shard_cache.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

struct GfbScanExec {
    data_dir: String,
    store: FlexStore,
    base_data: Arc<gfb::GfbData>,
    schema: SchemaRef,
    projection: Option<Vec<usize>>,
    shards: Vec<ShardEntry>,
    start_timestamp: u64,
    epoch_interval: u64,
    properties: PlanProperties,
    /// Pre-computed projected schema (cached to avoid allocation per schema() call)
    output_schema: SchemaRef,
    shard_cache: Option<Arc<ShardCache>>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for GfbScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GfbScanExec")
            .field("shards", &self.shards.len())
            .field("feature_count", &self.base_data.data_count)
            .finish()
    }
}

impl DisplayAs for GfbScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GfbScanExec: {} shards, {} features (streaming pipeline)", self.shards.len(), self.base_data.data_count)
    }
}

impl ExecutionPlan for GfbScanExec {
    fn name(&self) -> &str { "GfbScanExec" }
    fn as_any(&self) -> &dyn Any { self }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn properties(&self) -> &PlanProperties { &self.properties }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> { vec![] }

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
        let base_data = self.base_data.clone();
        let base_schema = self.schema.clone();
        let projection = self.projection.clone();
        let start_timestamp = self.start_timestamp;
        let epoch_interval = self.epoch_interval;
        if self.shards.is_empty() {
            let empty_map = std::collections::HashMap::new();
            let batch = gfb::gfb_to_record_batch(
                &base_data, 0, 0, gfb::GfbTemporalInput::ColumnMap { map: &empty_map },
                start_timestamp, epoch_interval, None, None
            ).map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            let batch = if let Some(ref proj) = projection {
                batch.project(proj)?
            } else {
                batch
            };
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                futures::stream::iter(vec![Ok(batch)]),
            )));
        }

        // ─── Streaming shard pipeline ───
        let want_geom = needs_geometry(&base_data, &projection);
        let dc = base_data.data_count;
        let fpp = base_data.floats_per_pos;
        let store = self.store.clone();
        let shard_cache = self.shard_cache.clone();
        let data_dir = self.data_dir.clone();

        tracing::info!(
            "GFB streaming pipeline: {} shards, sequential with prefetch",
            self.shards.len(),
        );

        // Clone captured state for closures
        let load_store = store.clone();
        let load_cache = shard_cache.clone();
        let load_proj = projection.clone();
        let load_schema = base_schema.clone();

        let load_fn = move |shard_path: String, shard: ShardEntry| {
            let s = load_store.clone();
            let c = load_cache.clone();
            let p = load_proj.clone();
            let bs = load_schema.clone();
            async move {
                async_load_gfb_shard(
                    &shard_path, &shard.file, &s, &c, &p, &bs,
                ).await
            }
        };

        let batch_bd = base_data.clone();
        let batch_proj = projection.clone();
        let batch_schema = base_schema.clone();
        let batches_fn = move |shard: &ShardEntry, cached: &CachedShard| {
            generate_gfb_epoch_batches(
                shard, cached, &batch_bd, &batch_proj, &batch_schema,
                want_geom, start_timestamp, epoch_interval, dc, fpp,
            )
        };

        Ok(super::shard_pipeline::build_shard_pipeline(
            self.shards.clone(),
            data_dir,
            out_schema,
            load_fn,
            batches_fn,
            &self.metrics,
            partition,
        ))
    }
}

/// Determine if geometry columns (longitude, latitude, altitude) are projected.
fn needs_geometry(base_data: &gfb::GfbData, projection: &Option<Vec<usize>>) -> bool {
    match projection {
        None => true,
        Some(proj) => {
            // Schema: _entity_id, [entity_key?], longitude, latitude, [altitude?], ...
            let geom_start = 1 + if base_data.entity_key_name.is_some() { 1 } else { 0 };
            let geom_end = geom_start + if base_data.header.has_altitude { 3 } else { 2 };
            proj.iter().any(|&idx| idx >= geom_start && idx < geom_end)
        }
    }
}

/// Async shard load: cache check → store read → decompress → cache insert.
/// Fully async — never blocks tokio worker threads.
/// Selective fetch: for v2 shards, only required columns are fetched from storage.
async fn async_load_gfb_shard(
    shard_path: &str,
    shard_file: &str,
    store: &FlexStore,
    shard_cache: &Option<Arc<ShardCache>>,
    projection: &Option<Vec<usize>>,
    base_schema: &SchemaRef,
) -> DFResult<CachedShard> {
    // ── v2/v3/v4 shard path: selective column fetch (the reader dispatches on magic) ──
    if shard_path.ends_with(".shard") || shard_path.ends_with(".shd3") || shard_path.ends_with(".shd4") {
        // Cache is keyed by path + projection
        let cache_key = match projection {
            Some(proj) => format!("{}:{:?}", shard_path, proj),
            None => shard_path.to_string(),
        };

        // We will test the cache during the try_get_with fetch below.

        // Identify required column hashes (skip virtual columns — not in shards)
        let mut wanted_hashes = Vec::new();
        if let Some(proj) = projection {
            for &idx in proj {
                if idx < base_schema.fields().len() {
                    let name = base_schema.field(idx).name();
                    // Virtual columns (_epoch, _epoch_start, _epoch_end) are computed at
                    // query time, not stored in shards — skip them.
                    if name.starts_with('_') { continue; }
                    wanted_hashes.push(crate::format::common::fnv1a_hash(name));
                }
            }
        } else {
            let index = if let Some(ref cache) = shard_cache {
                cache.read_shard_index(store, shard_path).await
                    .map_err(|e| datafusion::error::DataFusionError::Execution(
                        format!("Failed to read GFB shard index {}: {}", shard_file, e)
                    ))?
            } else {
                crate::format::decode_shard_v3::read_shard_index(store, shard_path).await
                    .map(Arc::new)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(
                        format!("Failed to read GFB shard index {}: {}", shard_file, e)
                    ))?
            };
            wanted_hashes = index.columns.iter().map(|c| crate::format::common::fnv1a_hash(&c.name)).collect();
        }

        if wanted_hashes.is_empty() {
            // Optimized COUNT(*) path: fetch 64-byte header only
            let index = if let Some(ref cache) = shard_cache {
                cache.read_shard_index(store, shard_path).await
                    .map_err(|e| datafusion::error::DataFusionError::Execution(
                        format!("Failed to read GFB shard index {}: {}", shard_file, e)
                    ))?
            } else {
                crate::format::decode_shard_v3::read_shard_index(store, shard_path).await
                    .map(Arc::new)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(
                        format!("Failed to read GFB shard index {}: {}", shard_file, e)
                    ))?
            };
            // Placeholder column for projections that read no shard data (e.g.
            // COUNT(*)). It must span every epoch in the shard, like a real
            // column, because the batch generator derives rows-per-epoch as
            // len / epoch_count.
            let rows = index.entity_count as usize * (index.epoch_count as usize).max(1);
            let mut dummy = std::collections::HashMap::new();
            dummy.insert(0, Arc::new(arrow::array::NullArray::new(rows)) as Arc<dyn arrow::array::Array>);
            return Ok(CachedShard::ArrowArrayMap(Arc::new(dummy)));
        }

        // Cache lookup with single-flight coalescing and index caching
        if let Some(ref cache) = shard_cache {
            let c_clone = cache.clone();
            let s_clone = store.clone();
            let sp_clone = shard_path.to_string();
            let wh_clone = wanted_hashes.clone();

            let result = cache.get_or_try_insert_with(cache_key.clone(), async move {
                let index = c_clone.read_shard_index(&s_clone, &sp_clone).await
                    .map_err(|e| e.to_string())?;

                let col_map = crate::format::decode_shard_v3::load_columns_selective_with_index(
                    &s_clone, &sp_clone, &wh_clone, &index
                ).await.map_err(|e| e.to_string())?;

                Ok::<_, String>(CachedShard::ArrowArrayMap(Arc::new(col_map)))
            }).await;

            match result {
                Ok(shard) => {
                    return Ok(shard);
                }
                Err(e) => {
                    return Err(datafusion::error::DataFusionError::Execution(
                        format!("Failed to fetch selective GFB columns from {}: {}", shard_file, e)
                    ));
                }
            }
        } else {
            // No cache: Delegate to flex-format decoder directly
            let col_map = crate::format::decode_shard_v3::load_columns_selective(
                store, shard_path, &wanted_hashes
            ).await.map_err(|e| datafusion::error::DataFusionError::Execution(
                format!("Failed to fetch selective GFB columns from {}: {}", shard_file, e)
            ))?;

            return Ok(CachedShard::ArrowArrayMap(Arc::new(col_map)));
        }
    }

    Err(datafusion::error::DataFusionError::Execution(
        format!("Legacy GFB shard format (.gfb.gz) is no longer supported: {}", shard_file)
    ))
}

/// Generate per-epoch RecordBatches from pre-loaded raw shard bytes (CPU-bound, no I/O).
fn generate_gfb_epoch_batches(
    shard: &ShardEntry,
    cached: &CachedShard,
    base_data: &gfb::GfbData,
    projection: &Option<Vec<usize>>,
    base_schema: &SchemaRef,
    _want_geometry: bool,
    start_timestamp: u64,
    epoch_interval: u64,
    dc: usize,
    _fpp: usize,
) -> Vec<DFResult<RecordBatch>> {
    match cached {

        CachedShard::ArrowArrayMap(map) => {
            generate_gfb_epoch_batches_from_map(
                shard, map, base_data, projection, base_schema,
                start_timestamp, epoch_interval, dc,
            )
        }
        _ => {
            vec![Err(datafusion::error::DataFusionError::Execution(
                "GFB pipeline got unexpected CachedShard variant".to_string()
            ))]
        }
    }
}

fn generate_gfb_epoch_batches_from_map(
    shard: &ShardEntry,
    map: &std::collections::HashMap<u32, Arc<dyn arrow::array::Array>>,
    base_data: &gfb::GfbData,
    projection: &Option<Vec<usize>>,
    base_schema: &SchemaRef,
    start_timestamp: u64,
    epoch_interval: u64,
    _dc: usize,
) -> Vec<DFResult<RecordBatch>> {
    let shard_epoch_count = shard.epoch_count as usize;
    let mut batches = Vec::with_capacity(shard_epoch_count);

    // For streaming skeletons (data_count=0), infer entity_count from ColumnMap
    // byte sizes — same approach as MFB which infers from array lengths.
    let dc_override = if base_data.data_count == 0 {
        // Use any downloaded column (or our dummy null array) to infer entity count.
        map.values().next().map(|arr| {
            let epoch_count = shard_epoch_count.max(1);
            arr.len() / epoch_count
        })
    } else {
        None
    };

    // Multi-epoch shards: SHD2 format natively stores contiguous columns
    // We pass the full shard map directly into gfb_to_record_batch_from_map
    // which internally leverages O(1) buffer slicing offsets using local_epoch.
    for e in 0..shard_epoch_count {
        let global_epoch = shard.epochs[0] as u32 + e as u32;

        let res = match gfb::gfb_to_record_batch(
            base_data, global_epoch, e, gfb::GfbTemporalInput::ArrayMap { map }, start_timestamp, epoch_interval, Some(base_schema.clone()), dc_override
        ) {
            Ok(batch) => Ok(batch),
            Err(e) => Err(datafusion::error::DataFusionError::Internal(format!("{}", e))),
        };
        push_projected_batch(&mut batches, res, projection);
    }

    batches
}


pub fn push_projected_batch(
    batches: &mut Vec<DFResult<RecordBatch>>,
    res: DFResult<RecordBatch>,
    projection: &Option<Vec<usize>>,
) {
    match res {
        Ok(batch) => {
            if let Some(p) = projection {
                match batch.project(p) {
                    Ok(pb) => batches.push(Ok(pb)),
                    Err(e) => batches.push(Err(datafusion::error::DataFusionError::ArrowError(e, None))),
                }
            } else {
                batches.push(Ok(batch));
            }
        }
        Err(e) => batches.push(Err(e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::manifest::*;

    fn make_streaming_gfb_manifest(
        entity_key: Option<EntityKey>,
        columns: Vec<ManifestColumn>,
    ) -> FlexManifest {
        FlexManifest {
            format: "gfb-streaming".to_string(),
            version: 1,
            pipeline: Some("test".to_string()),
            table: Some("test-table".to_string()),
            columns: Some(columns),
            live: Some(StreamingTierConfig {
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
            entity_key,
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
        }
    }

    #[test]
    fn test_gfb_schema_dedup_entity_key() {
        // Simulate NDR-flight-tracks case: entity_key=macaddress AND macaddress in columns list
        let manifest = make_streaming_gfb_manifest(
            Some(EntityKey {
                name: "macaddress".to_string(),
                key_type: "string".to_string(),
            }),
            vec![
                ManifestColumn { name: "macaddress".to_string(), col_type: "string".to_string(), temporal: false, ..Default::default() },
                ManifestColumn { name: "realm".to_string(), col_type: "string".to_string(), temporal: false, ..Default::default() },
                ManifestColumn { name: "velocity".to_string(), col_type: "f32".to_string(), temporal: true, ..Default::default() },
            ],
        );

        let schema = GfbTableProvider::schema_from_manifest(&manifest).unwrap();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        // macaddress should appear exactly ONCE (from entity_key, NOT from columns)
        let mac_count = field_names.iter().filter(|&&n| n == "macaddress").count();
        assert_eq!(mac_count, 1, "macaddress should appear exactly once, got: {:?}", field_names);

        // Other columns should still be present
        assert!(field_names.contains(&"realm"), "realm missing");
        assert!(field_names.contains(&"velocity"), "velocity missing");
    }

    #[test]
    fn test_gfb_schema_dedup_geometry_columns() {
        // Ensure longitude/latitude/altitude in columns list are deduplicated
        let manifest = make_streaming_gfb_manifest(
            None,
            vec![
                ManifestColumn { name: "longitude".to_string(), col_type: "f32".to_string(), temporal: true, ..Default::default() },
                ManifestColumn { name: "latitude".to_string(), col_type: "f32".to_string(), temporal: true, ..Default::default() },
                ManifestColumn { name: "altitude".to_string(), col_type: "f32".to_string(), temporal: true, ..Default::default() },
                ManifestColumn { name: "speed".to_string(), col_type: "f32".to_string(), temporal: true, ..Default::default() },
            ],
        );

        let schema = GfbTableProvider::schema_from_manifest(&manifest).unwrap();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        // Geometry should appear once each (from structural fields)
        assert_eq!(field_names.iter().filter(|&&n| n == "longitude").count(), 1);
        assert_eq!(field_names.iter().filter(|&&n| n == "latitude").count(), 1);
        assert_eq!(field_names.iter().filter(|&&n| n == "altitude").count(), 1);
        assert!(field_names.contains(&"speed"), "speed missing");
    }

    #[test]
    fn test_gfb_schema_includes_virtual_epoch_columns() {
        let manifest = make_streaming_gfb_manifest(
            None,
            vec![
                ManifestColumn { name: "metric".to_string(), col_type: "f64".to_string(), temporal: true, ..Default::default() },
            ],
        );

        let schema = GfbTableProvider::schema_from_manifest(&manifest).unwrap();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

        // FlexSchema layout: _entity_id, [entity_key], lon, lat, [alt], [static_data...],
        //                     [temporal_data...], _epoch, _epoch_start, _epoch_end
        assert!(field_names.contains(&"_epoch"), "Should have _epoch");
        assert!(field_names.contains(&"_epoch_start"), "Should have _epoch_start");
        assert!(field_names.contains(&"_epoch_end"), "Should have _epoch_end");
        assert!(field_names.contains(&"metric"), "Should have temporal data column 'metric'");

        // Temporal columns PRECEDE epoch columns, epoch columns are ALWAYS LAST 3
        let epoch_pos = field_names.iter().position(|n| *n == "_epoch").unwrap();
        let metric_pos = field_names.iter().position(|n| *n == "metric").unwrap();
        let n = field_names.len();
        assert!(metric_pos < epoch_pos, "Temporal columns should precede epoch columns");
        assert_eq!(epoch_pos, n - 3, "_epoch should be 3rd from last");
        assert_eq!(field_names[n - 2], "_epoch_start");
        assert_eq!(field_names[n - 1], "_epoch_end");
    }

    #[test]
    #[ignore]
    fn test_gfb_provider_batch_generation() {
        let base_dir = "/tmp/standardization/test_gfb";
        let base_path = format!("{}/base.gfb.gz", base_dir);
        
        let paths = std::fs::read_dir(base_dir).unwrap();
        let mut shard_path = String::new();
        for entry in paths {
            let path = entry.unwrap().path();
            if path.extension().unwrap_or_default() == "shard" {
                shard_path = path.to_str().unwrap().to_string();
                break;
            }
        }
        
        // Read the base data using the true decoder
        let mut file = std::fs::File::open(&base_path).unwrap();
        let mut base_compressed = Vec::new();
        use std::io::Read;
        file.read_to_end(&mut base_compressed).unwrap();
        let base_bytes = flex_format::common::gunzip(&base_compressed).unwrap();
        let base_data = flex_format::gfb::read_gfb_base(&base_bytes).unwrap();
        
        // Find _epoch index dynamically
        let arrow_schema = flex_format::gfb::gfb_arrow_schema(&base_data);
        let epoch_idx = arrow_schema.fields().iter().position(|f| f.name() == "_epoch").unwrap();
        let projection: Option<Vec<usize>> = Some(vec![epoch_idx]);
        
        let shard = crate::catalog::manifest::ShardEntry {
            file: shard_path,
            epochs: [0, 59],
            epoch_count: 60,
            byte_size: 0,
            row_offset: 0,
        };

        // Pass an empty map, simulating what happens when wanted_hashes is empty
        let map: std::collections::HashMap<u32, Arc<dyn arrow::array::Array>> = std::collections::HashMap::new();

        let batches = generate_gfb_epoch_batches_from_map(
            &shard,
            &map,
            &base_data,
            &projection,
            &arrow_schema,
            1711152000,
            60,
            10,
        );

        assert_eq!(batches.len(), 60, "Must generate exactly 60 batches");
        
        // Check batch 10
        let b10 = batches[10].as_ref().expect("Batch 10 failed");
        assert_eq!(b10.num_rows(), 10, "Batch 10 must have exactly 10 rows");
        
        let epoch_col = b10.column(0) // Project 7 gives column 0 in output
            .as_any()
            .downcast_ref::<arrow::array::UInt32Array>()
            .expect("Column 0 must be UInt32 _epoch");
        
        for i in 0..10 {
            assert_eq!(epoch_col.value(i), 10, "Row {} epoch must be 10", i);
        }
    }
}
