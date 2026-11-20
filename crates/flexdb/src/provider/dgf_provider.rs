//! DataFusion TableProvider for DGFlex (DGF) format.
//! Uses lazy streaming — batches are produced on-demand, not materialized upfront.
//! Supports 1..N temporal attributes per epoch via per-attribute shard loading.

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

use crate::cache::ShardCache;
use crate::catalog::manifest::{FlexManifest, ShardEntry};
use crate::format::dgflex;
use crate::storage::FlexStore;

pub struct DgfTableProvider {
    manifest: Arc<FlexManifest>,
    data_dir: String,
    store: FlexStore,
    base_data: Arc<dgflex::DgfData>,
    arrow_schema: SchemaRef,
    streaming_files: Vec<String>,
    shard_cache: Option<Arc<ShardCache>>,
    /// Filename prefixes for streaming tables (filters files during lazy discovery).
    /// Multiple entries fan out reconstruction across sibling subfolders.
    file_prefixes: Vec<String>,
}

impl DgfTableProvider {
    pub fn set_cache(&mut self, cache: Arc<ShardCache>) {
        self.shard_cache = Some(cache);
    }
}

impl fmt::Debug for DgfTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DgfTableProvider")
            .field("data_count", &self.base_data.data_count)
            .field("epoch_count", &self.manifest.epoch_count)
            .finish()
    }
}

impl DgfTableProvider {
    pub async fn from_manifest(
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
        file_prefixes: Vec<String>,
    ) -> anyhow::Result<Self> {
        if manifest.is_streaming() && manifest.base.is_none() {
            return Self::from_streaming_manifest_lazy(manifest, data_dir, store, file_prefixes).await;
        }

        // If no binary base file exists in the manifest (no 'base' or 'data' field),
        // construct a metadata skeleton from the columns declaration. This handles DGF
        // datasets that are purely metadata-driven (tests, row-level, schema-only manifests).
        // NOTE: 'shards' in DGF are temporal epoch shards, NOT the static base file.
        let has_base_file = manifest.base.is_some() || manifest.data.is_some();

        if !has_base_file {
            let columns = manifest.columns.as_ref().ok_or_else(|| {
                anyhow::anyhow!("DGF manifest has no 'columns' metadata and no base file")
            })?;
            let col_specs: Vec<(String, String, bool)> = columns.iter()
                .map(|c| (c.name.clone(), c.col_type.clone(), c.temporal))
                .collect();

            let mut base_data = dgflex::DgfData::from_manifest_skeleton(&col_specs);
            // Use at least 1 entity for skeleton datasets so DataFusion operators
            // (FilterExec, GROUP BY) have rows to work with. A genuine entity_count=0
            // would produce 0-row batches that are silently dropped downstream.
            base_data.data_count = (manifest.data_count() as usize).max(1);
            base_data.is_row_level = manifest.is_row_level.unwrap_or(false);
            base_data.inject_temporal_columns(&col_specs);

            let arrow_schema = dgflex::dgf_arrow_schema(&base_data);
            return Ok(Self {
                manifest: Arc::new(manifest),
                data_dir,
                store,
                base_data: Arc::new(base_data),
                arrow_schema,
                streaming_files: vec![],
                shard_cache: None,
                file_prefixes,
            });
        }

        let base_file = super::flex_provider::load_base_file(&manifest, &data_dir, &store).await?;
        let col_names = super::flex_provider::manifest_col_names(&manifest);

        let mut base_data = dgflex::read_dgf_base_projected(&base_file, &col_names)?;

        if let Some(col_specs) = super::flex_provider::manifest_col_specs(&manifest) {
            base_data.inject_temporal_columns(&col_specs);
        }

        let arrow_schema = dgflex::dgf_arrow_schema(&base_data);
        Ok(Self {
            manifest: Arc::new(manifest),
            data_dir,
            store,
            base_data: Arc::new(base_data),
            arrow_schema,
            streaming_files: vec![],
            shard_cache: None,
            file_prefixes: Vec::new(),
        })
    }

    pub async fn from_streaming_manifest_lazy(
        manifest: FlexManifest,
        data_dir: String,
        store: FlexStore,
        file_prefixes: Vec<String>,
    ) -> anyhow::Result<Self> {
        let columns = manifest.columns.as_ref().ok_or_else(|| {
            anyhow::anyhow!("Streaming DGF manifest has no 'columns' metadata")
        })?;
        let col_specs: Vec<(String, String, bool)> = columns.iter()
            .map(|c| (c.name.clone(), c.col_type.clone(), c.temporal))
            .collect();

        let mut base_data = crate::format::dgflex::DgfData::from_manifest_skeleton(&col_specs);
        base_data.data_count = manifest.entity_count as usize;
        base_data.inject_temporal_columns(&col_specs);

        let arrow_schema = crate::format::dgflex::dgf_arrow_schema(&base_data);

        tracing::info!("Streaming DGF: schema derived from manifest ({} columns), files deferred to query time", arrow_schema.fields().len());

        Ok(Self {
            manifest: Arc::new(manifest),
            data_dir,
            store,
            base_data: Arc::new(base_data),
            arrow_schema,
            streaming_files: vec![],
            shard_cache: None,
            file_prefixes,
        })
    }
}

#[async_trait]
impl TableProvider for DgfTableProvider {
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
        // Top-level epochInterval, else the streaming `live` block's (as GFB/MFB do).
        let epoch_interval = self.manifest.effective_epoch_interval();

        // Get shards grouped by temporal attribute name
        let attr_shards = self.manifest.all_shards_grouped();

        let mut reference_shards: Vec<ShardEntry> = if attr_shards.is_empty() {
            self.manifest.all_shards()
        } else {
            attr_shards[0].1.clone()
        };

        if self.manifest.is_streaming() {
            // Live files (multi-epoch per `live.shardEpochs`), default window = live TTL.
            let new_shards = super::flex_scan::discover_live_shards(
                &self.manifest, &self.store, &self.data_dir, &self.file_prefixes,
                &self.streaming_files, "DGF", filters, &reference_shards,
            ).await?;
            reference_shards.extend(new_shards);
        }

        reference_shards.sort_by_key(|s| s.epochs[0]);

        let pruned_shards = super::flex_scan::prune_shards_with_filters(
            reference_shards, filters, start_timestamp, epoch_interval,
            "DGF", self.manifest.is_streaming(),
        );

        let mut temporal_attr_names: Vec<String> = attr_shards.iter()
            .map(|(name, _)| name.clone())
            .collect();

        if self.manifest.is_streaming() && temporal_attr_names.is_empty() {
            for c in &self.base_data.schema {
                if c.temporal && c.name != "_dg_cell_id" {
                    temporal_attr_names.push(c.name.clone());
                }
            }
            temporal_attr_names.push("_dg_cell_id".to_string());
        }

        let output_schema = super::flex_scan::project_schema(&self.arrow_schema, projection)?;
        let properties = super::flex_scan::scan_plan_properties(output_schema.clone());

        let is_combined = self.manifest.combined_shards.unwrap_or(false) || self.manifest.is_streaming();

        Ok(Arc::new(DgfScanExec {
            manifest: self.manifest.clone(),
            data_dir: self.data_dir.clone(),
            store: self.store.clone(),
            base_data: self.base_data.clone(),
            schema: self.arrow_schema.clone(),
            output_schema,
            projection: projection.cloned(),
            shards: pruned_shards,
            temporal_attr_names,
            attr_shards,
            is_combined,
            cell_count: self.base_data.data_count,
            start_timestamp,
            epoch_interval,
            properties,
            shard_cache: self.shard_cache.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

struct DgfScanExec {
    manifest: Arc<FlexManifest>,
    data_dir: String,
    store: FlexStore,
    base_data: Arc<dgflex::DgfData>,
    #[allow(dead_code)]
    schema: SchemaRef,
    output_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    /// Reference shard entries (epoch ranges for partitioning)
    shards: Vec<ShardEntry>,
    /// Temporal attribute names (e.g. ["demand_mbps", "sinr"])
    temporal_attr_names: Vec<String>,
    /// Full shard entries grouped by attribute name
    attr_shards: Vec<(String, Vec<ShardEntry>)>,
    /// True if all temporal attributes are encoded in a single combined shard file
    is_combined: bool,
    /// Cell count for combined-shard decoding
    cell_count: usize,
    start_timestamp: u64,
    epoch_interval: u64,
    properties: PlanProperties,
    shard_cache: Option<Arc<ShardCache>>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for DgfScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DgfScanExec")
            .field("shards", &self.shards.len())
            .field("data_count", &self.base_data.data_count)
            .field("temporal_attrs", &self.temporal_attr_names.len())
            .finish()
    }
}

impl DisplayAs for DgfScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f, "DgfScanExec: {} shards, {} entities, {} temporal attrs",
            self.shards.len(), self.base_data.data_count, self.temporal_attr_names.len()
        )
    }
}

impl ExecutionPlan for DgfScanExec {
    fn name(&self) -> &str { "DgfScanExec" }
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
        let dc = base_data.data_count;
        let projection = self.projection.clone();
        let is_rle = self.manifest.rle_encoding.unwrap_or(false);
        let start_timestamp = self.start_timestamp;
        let epoch_interval = self.epoch_interval;

        if self.shards.is_empty() {
            // Static (no shards): produce one batch at epoch 0
            let batch = dgflex::dgf_to_record_batch(&base_data, 0, 0, None, start_timestamp, epoch_interval, None)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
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
        let all_attr_shards = self.attr_shards.clone();
        let data_dir = self.data_dir.clone();
        let store = self.store.clone();
        let shard_cache = self.shard_cache.clone();
        let is_combined = self.is_combined;

        let cell_count = if base_data.data_count == 0 {
            // If streaming skeleton, we do not know cell_count. But we must set it to 0 so we don't
            // try to compute validation metrics against a fake constant limit!
            0
        } else {
            self.cell_count
        };

        let temporal_attr_names = self.temporal_attr_names.clone();

        tracing::info!(
            "DGF streaming pipeline: {} shards, sequential with prefetch (combined={})",
            self.shards.len(), is_combined,
        );

        // Type for loaded DGF shard data (all attributes for one epoch range)
        type DgfShardData = Vec<(String, Arc<dyn arrow::array::Array>)>;

        let load_attr_shards = all_attr_shards.clone();
        let load_store = store.clone();
        let load_cache = shard_cache.clone();
        let load_attr_names = temporal_attr_names.clone();

        let load_fn = move |_shard_path: String, shard: ShardEntry| {
            let attr_shards = load_attr_shards.clone();
            let dd = data_dir.clone();
            let s = load_store.clone();
            let c = load_cache.clone();
            let an = load_attr_names.clone();
            let ec = shard.epoch_count as usize;
            async move {
                load_dgf_shard_attrs(
                    &shard, &attr_shards, &dd, &s, &c,
                    &an, is_combined, is_rle, ec, cell_count, dc,
                ).await
            }
        };

        let batch_bd = base_data.clone();
        let batch_proj = projection.clone();
        let batches_fn = move |shard: &ShardEntry, attr_values: &DgfShardData| {
            let epoch_count = shard.epoch_count as usize;
            let shard_start = shard.epochs[0] as u32;

            // The file's own entity count: columns hold `epoch_count × N` rows.
            let shard_entity_count = if dc == 0 {
                super::flex_scan::shard_entity_count(attr_values.iter().map(|(_, arr)| arr.len()), epoch_count)
            } else {
                dc
            };

            let mut batches = Vec::with_capacity(epoch_count);
            for epoch_idx in 0..epoch_count {
                batches.push(make_dgf_epoch_batch_multi(
                    &batch_bd, attr_values, epoch_idx, shard_start, shard_entity_count,
                    start_timestamp, epoch_interval, &batch_proj,
                ));
            }
            batches
        };

        Ok(super::shard_pipeline::build_shard_pipeline(
            self.shards.clone(),
            self.data_dir.clone(),
            out_schema,
            load_fn,
            batches_fn,
            &self.metrics,
            partition,
        ))
    }
}

/// Load all temporal attribute shards for one epoch range.
/// Handles both combined-shard and per-attribute shard modes.
async fn load_dgf_shard_attrs(
    shard: &ShardEntry,
    attr_shards: &[(String, Vec<ShardEntry>)],
    data_dir: &str,
    store: &FlexStore,
    shard_cache: &Option<Arc<ShardCache>>,
    attr_names: &[String],
    is_combined: bool,
    is_rle: bool,
    epoch_count: usize,
    _cell_count: usize,
    dc: usize,
) -> DFResult<Vec<(String, Arc<dyn arrow::array::Array>)>> {
    // Build shard file paths for all temporal attributes in this epoch range
    let attr_shard_infos: Vec<(String, String)> = attr_shards.iter()
        .filter_map(|(attr_name, attr_shard_list)| {
            attr_shard_list.iter()
                .find(|s| s.epochs[0] == shard.epochs[0] && s.epochs[1] == shard.epochs[1])
                .map(|s| {
                    let path = if data_dir.is_empty() {
                        s.file.clone()
                    } else {
                        format!("{}/{}", data_dir, s.file)
                    };
                    (attr_name.clone(), path)
                })
        })
        .collect();

    let expected_total = epoch_count * dc;

    // Load all temporal attribute shards from either combined shards or per-attribute shards.
    // Both use the same hash-based selective loading logic for SHD2.
    let mut vals: Vec<(String, Arc<dyn arrow::array::Array>)> = Vec::new();

    // Optimized COUNT(*) path: fetch 64-byte header only
    if attr_names.is_empty() {
        let shard_path = if data_dir.is_empty() {
            shard.file.clone()
        } else {
            format!("{}/{}", data_dir, shard.file)
        };
        let res = if let Some(ref cache) = shard_cache {
            cache.read_shard_index(store, &shard_path).await
        } else {
            crate::format::decode_shard_v3::read_shard_index(store, &shard_path).await.map(Arc::new)
        };
        match res {
            Ok(index) => {
                vals.push((
                    "_dummy".to_string(),
                    Arc::new(arrow::array::NullArray::new(index.entity_count as usize * epoch_count.max(1))) as Arc<dyn arrow::array::Array>
                ));
            }
            Err(_) => {
                // Shard not found or unreadable — return empty dummy (graceful null-fill)
                vals.push((
                    "_dummy".to_string(),
                    Arc::new(arrow::array::NullArray::new(0)) as Arc<dyn arrow::array::Array>
                ));
            }
        }
        return Ok(vals);
    }

    if is_combined && !attr_names.is_empty() {
        // Combined shard (SHD2/SHD3): File is same for all attributes in this epoch window
        let shard_file = shard.file.clone();
        let shard_path = if data_dir.is_empty() {
            shard_file.clone()
        } else {
            format!("{}/{}", data_dir, shard_file)
        };

        // Load all attributes concurrently across Tokio tasks
        let futures = attr_names.iter().map(|name| {
            let sp = shard_path.clone();
            let sf = shard_file.clone();
            let n = name.clone();
            let name_hash = crate::format::common::fnv1a_hash(name);
            async move {
                let v = async_load_dgf_shard(
                    &sp, &sf, store, shard_cache, is_rle, expected_total, name_hash
                ).await?;
                Ok::<_, datafusion::error::DataFusionError>((n, v))
            }
        });

        let results = futures::future::try_join_all(futures).await?;
        vals.extend(results);
    } else {
        // Separate or projected shards: load concurrently
        let futures = attr_shard_infos.iter().map(|(attr_name, shard_path)| {
            let an = attr_name.clone();
            let sp = shard_path.clone();
            let name_hash = flex_format::common::fnv1a_hash(attr_name);
            async move {
                let v = async_load_dgf_shard(
                    &sp, &sp, store, shard_cache, is_rle, expected_total, name_hash
                ).await?;
                Ok::<_, datafusion::error::DataFusionError>((an, v))
            }
        });

        let results = futures::future::try_join_all(futures).await?;
        vals.extend(results);
    }
    Ok(vals)
}

/// Async DGF shard load — fully async, no block_in_place.
/// Missing shard files are handled gracefully: returns an empty Float32Array rather than erroring.
async fn async_load_dgf_shard(
    shard_path: &str,
    shard_file: &str,
    store: &FlexStore,
    shard_cache: &Option<Arc<ShardCache>>,
    _is_rle: bool,
    _expected_total: usize,
    name_hash: u32,
) -> DFResult<Arc<dyn arrow::array::Array>> {
    match crate::provider::mfb_provider::async_load_shard_v2_selective(
        shard_path, shard_file, store, shard_cache,
        name_hash,
    ).await {
        Ok(opt) => Ok(opt.unwrap_or_else(|| Arc::new(arrow::array::Float32Array::from(Vec::<f32>::new())) as Arc<dyn arrow::array::Array>)),
        Err(_) => {
            // Shard file not found or unreadable — null-fill rather than abort the scan
            Ok(Arc::new(arrow::array::Float32Array::from(Vec::<f32>::new())) as Arc<dyn arrow::array::Array>)
        }
    }
}

/// Build a DGF epoch batch with multiple temporal attributes.
#[inline]
fn make_dgf_epoch_batch_multi(
    base_data: &dgflex::DgfData,
    attr_values: &[(String, Arc<dyn arrow::array::Array>)],
    epoch_idx: usize,
    shard_start: u32,
    dc: usize,
    start_timestamp: u64,
    epoch_interval: u64,
    projection: &Option<Vec<usize>>,
) -> DFResult<RecordBatch> {
    let global_epoch = shard_start + epoch_idx as u32;

    let temporal_slices: Vec<(&str, Arc<dyn arrow::array::Array>)> = attr_values.iter()
        .map(|(name, values)| (name.as_str(), values.clone()))
        .collect();

    dgflex::dgf_to_record_batch_with_count(
        base_data,
        global_epoch,
        epoch_idx,
        Some(&temporal_slices),
        start_timestamp,
        epoch_interval,
        None,
        Some(dc),
    )
    .map_err(|err| datafusion::error::DataFusionError::Execution(err.to_string()))
    .and_then(|batch| {
        if let Some(ref p) = projection {
            batch.project(p).map_err(|err| datafusion::error::DataFusionError::ArrowError(err, None))
        } else {
            Ok(batch)
        }
    })
}
