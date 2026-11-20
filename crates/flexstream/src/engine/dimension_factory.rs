use anyhow::Result;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::info;
use reqwest::Client;

use crate::config::pipeline::PipelineConfig;
use crate::engine::join::LookupTable;

pub struct DimensionFactory;

impl DimensionFactory {
    /// Loads all BigQuery dimension tables referenced by Enrich stages in the pipeline config.
    pub async fn build_lookup_tables(config: &PipelineConfig) -> Result<HashMap<String, Arc<LookupTable>>> {
        let mut lookup_tables = HashMap::new();
        let http_client = Client::new();

        for stage_cfg in &config.stages {
            if let crate::engine::stage::StageConfig::Enrich { config: enrich_cfg, state_table: None } = stage_cfg {
                let is_bq = enrich_cfg.project.is_some() || enrich_cfg.query.is_some();
                if is_bq {
                    let alias = enrich_cfg.effective_alias();
                    let col_types: Vec<arrow::datatypes::DataType> = enrich_cfg.select.iter()
                        .map(|col| {
                            enrich_cfg.column_types.get(col)
                                .map(|t| crate::engine::pipeline::col_type_str_to_arrow(t))
                                .unwrap_or(arrow::datatypes::DataType::Utf8)
                        }).collect();
                    
                    let lt = Arc::new(LookupTable::new(
                        enrich_cfg.select.clone(),
                        col_types,
                        3600 * 24, // 24h TTL for dimension tables
                    ));

                    match crate::engine::dimension::load_dimension(enrich_cfg, &lt, &http_client).await {
                        Ok(rows) => {
                            info!(
                                alias = %alias,
                                rows,
                                select = ?enrich_cfg.select,
                                "Enrich: BQ dimension table loaded"
                            );
                            crate::engine::dimension::spawn_dimension_refresh(
                                enrich_cfg.clone(),
                                Arc::clone(&lt),
                                http_client.clone(),
                            );
                            lookup_tables.insert(alias, lt);
                        }
                        Err(e) => {
                            tracing::error!(
                                alias = %alias,
                                error = %e,
                                "Failed to load BQ dimension table for enrich stage"
                            );
                            return Err(anyhow::anyhow!(e));
                        }
                    }
                }
            }

            // ArrayEnrich — same BQ dimension loading as Enrich, but for array-element
            // lookups. Ported from develop_rshaw's inline pipeline.rs loading, which the
            // 2.0.1 DimensionFactory extraction dropped (regression: array_enrich pipelines
            // crashed at build with "ArrayEnrich requires lookup table '<alias>' ... not found").
            // Tolerant of load failure: the table is still registered (enrichment columns
            // resolve to NULL) so the StageChainExecutor can build.
            if let crate::engine::stage::StageConfig::ArrayEnrichLookup { config: enrich_cfg, .. } = stage_cfg {
                let is_bq = enrich_cfg.project.is_some() || enrich_cfg.query.is_some();
                if is_bq {
                    let alias = enrich_cfg.effective_alias();
                    let col_types: Vec<arrow::datatypes::DataType> = enrich_cfg.select.iter()
                        .map(|col| {
                            enrich_cfg.column_types.get(col)
                                .map(|t| crate::engine::pipeline::col_type_str_to_arrow(t))
                                .unwrap_or(arrow::datatypes::DataType::Utf8)
                        }).collect();

                    let lt = Arc::new(LookupTable::new(
                        enrich_cfg.select.clone(),
                        col_types,
                        3600 * 24, // 24h TTL for dimension tables
                    ));

                    match crate::engine::dimension::load_dimension(enrich_cfg, &lt, &http_client).await {
                        Ok(rows) => {
                            info!(
                                alias = %alias,
                                rows,
                                select = ?enrich_cfg.select,
                                "ArrayEnrich: BQ dimension table loaded"
                            );
                        }
                        Err(e) => {
                            tracing::error!(
                                alias = %alias,
                                error = %e,
                                "ArrayEnrich: Failed to load BQ dimension — enrichment columns will be NULL"
                            );
                        }
                    }
                    crate::engine::dimension::spawn_dimension_refresh(
                        enrich_cfg.clone(),
                        Arc::clone(&lt),
                        http_client.clone(),
                    );
                    lookup_tables.insert(alias, lt);
                }
            }
        }

        Ok(lookup_tables)
    }
}
