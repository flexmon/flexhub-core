//! Stage factory — builds concrete `Stage` instances from `StageConfig`.
//!
//! Converts declarative YAML stage definitions into runnable stage objects
//! with compiled plans, shared state references, and error policies.

use anyhow::{Result, Context};
use flex_format::encode::ColumnTypeSpec;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::config::pipeline::DeriveConfig;
use crate::engine::stage::{ErrorPolicy, Stage, StageChainExecutor, StageConfig};
use crate::engine::stages;
use crate::sink::bq_writer::BqWriterPool;
use crate::sink::gcs_writer::GcsWriter;
use crate::transform::json_flattener::JsonExtractPlan;
use crate::transform::lag::{LagEntry, LagState};
use crate::transform::map_extractor::MapExtractPlan;
use crate::transform::ff3_cipher::Ff3Cipher;
use crate::engine::window::{SharedWindowStore, WindowAssigner};
use crate::engine::aggregator::AggPlan;

#[derive(Clone)]
pub struct ExecutorDependencies {
    pub gcs_writer: Option<Arc<GcsWriter>>,
    pub bq_writer_pool: Option<Arc<Mutex<BqWriterPool>>>,
    /// Pre-built lookup tables keyed by alias (for stream/dimension JOINs).
    /// Built in pipeline.rs from `StageConfig::Join` configs + secondary consumers.
    pub lookup_tables: std::collections::HashMap<String, Arc<crate::engine::join::LookupTable>>,
    /// Pre-built temporal lookup tables keyed by alias (for temporal JOINs).
    pub temporal_lookup_tables: std::collections::HashMap<String, Arc<crate::engine::temporal_join::TemporalLookupTable>>,
    /// Live Kafka partition count — forwarded to AggregateStage for merge quorum.
    pub partition_count: Arc<std::sync::atomic::AtomicUsize>,
    /// Pre-resolved FF3-1 cipher. None if no ff3 config in pipeline YAML.
    pub ff3_cipher: Option<Arc<Ff3Cipher>>,
    /// Pre-built LAG DashMaps keyed by `config.key.join("|")`. If a key is present here,
    /// the corresponding LagStage uses the shared map (enabling checkpoint recovery).
    /// If absent, a fresh DashMap is created (unchanged behaviour for non-checkpoint pipelines).
    pub lag_maps: std::collections::HashMap<String, Arc<dashmap::DashMap<String, LagEntry>>>,
    /// Named state tables from `state_tables:`. Factories resolve table names
    /// here (`reader` / `writer`), so an unknown name fails the build.
    pub state_tables: Arc<crate::state::table::StateTableRegistry>,
}

/// Holds the built executor and any shared state handles the pipeline needs
/// to run TTL eviction against at shard-flush time.
pub struct BuiltExecutor {
    pub executor: StageChainExecutor,
    /// Window build info (SharedWindowStore + group-col count) held by pipeline.rs for
    /// checkpoint recovery (restore_window_state) and SIGTERM snapshot writes. None for
    /// pipelines without a windowed aggregation.
    pub window_build_info: Option<WindowBuildInfo>,
    pub shared_slot_state: Arc<dashmap::DashMap<String, crate::engine::stages::slot_window_state_update::SlotState>>,
    pub shared_direct_state: Arc<dashmap::DashMap<String, crate::engine::stages::direct_state_update::StateRecord>>,
}

/// Build a `StageChainExecutor` from the resolved stage configs.
///
/// This is the single entry point for constructing the composable runtime.
/// Each `StageConfig` variant is mapped to its concrete `Stage` implementation.
///
/// For the L1 pipeline (statpush), the stages are:
///   avro_decode → map_extract → json_unnest → lag × N → derive
///
/// The shard buffer and loopback are NOT stages — they are sinks that
/// consume the executor's output in the partition task loop.
/// Window build info returned alongside the executor — held by pipeline.rs for
/// checkpoint recovery (restore_window_state) and SIGTERM snapshot writes.
pub struct WindowBuildInfo {
    pub store: Arc<SharedWindowStore>,
    pub n_group_cols: usize,
}

pub fn build_executor(
    stage_configs: &[StageConfig],
    config: &crate::config::pipeline::PipelineConfig,
    deps: &ExecutorDependencies,
) -> Result<BuiltExecutor> {
    use crate::engine::stages::slot_window_state_update::SlotState;
    use crate::engine::stages::direct_state_update::StateRecord;
    let shared_slot_state: Arc<dashmap::DashMap<String, SlotState>> = Arc::new(dashmap::DashMap::new());
    let shared_direct_state: Arc<dashmap::DashMap<String, StateRecord>> = Arc::new(dashmap::DashMap::new());
    build_executor_with_shared_state(
        stage_configs,
        config,
        deps,
        Arc::clone(&shared_slot_state),
        Arc::clone(&shared_direct_state),
    )
}

fn build_executor_with_shared_state(
    stage_configs: &[StageConfig],
    config: &crate::config::pipeline::PipelineConfig,
    deps: &ExecutorDependencies,
    shared_slot_state: Arc<dashmap::DashMap<String, crate::engine::stages::slot_window_state_update::SlotState>>,
    shared_direct_state: Arc<dashmap::DashMap<String, crate::engine::stages::direct_state_update::StateRecord>>,
) -> Result<BuiltExecutor> {
    let mut stage_pairs: Vec<(Box<dyn Stage>, ErrorPolicy)> = Vec::with_capacity(stage_configs.len());
    let mut window_build_info: Option<WindowBuildInfo> = None;
    
    // Shared state for raw accumulation mode (used by WindowAssign + WindowFlush)
    // when aggregations are fully empty (e.g., hive-mind-correlator).
    let mut raw_window_state: Option<Arc<tokio::sync::Mutex<crate::engine::stages::window_assign::WindowAccumulatorState>>> = None;
    let mut raw_window_eager_eval: bool = false;
    let mut raw_window_slide_secs: u64 = 60;
    let mut _raw_window_size_secs: u64 = 300;

    for (i, stage_config) in stage_configs.iter().enumerate() {
        let stage: Box<dyn Stage> = match stage_config {
            // ─── Avro decode: field rename + type coercion ───
            StageConfig::AvroDecode { avro_fields } => {
                if !avro_fields.is_empty() {
                    info!(
                        index = i,
                        fields = avro_fields.len(),
                        "Stage factory: AvroDecodeStage with field coercion"
                    );
                }
                Box::new(stages::avro_decode::AvroDecodeStage::new(avro_fields.clone()))
            }

            // ─── MAP extraction: compile plan from config ───
            StageConfig::MapExtract { source, null_sentinel, columns, table } => {
                let plan = MapExtractPlan::compile(
                    source,
                    columns,
                    null_sentinel.as_deref(),
                );
                info!(
                    index = i,
                    source = %source,
                    columns = columns.len(),
                    table = ?table,
                    "Stage factory: compiled MapExtractPlan"
                );
                Box::new(stages::map_extract::MapExtractStage {
                    plan,
                    target_table: table.clone(),
                })
            }

            // ─── Route by field: fan-out by string column value ───
            StageConfig::RouteByField { field, known_values, fallback, also_emit_unified, target_table } => {
                info!(
                    index = i,
                    field = %field,
                    known = known_values.len(),
                    fallback = ?fallback,
                    target_table = ?target_table,
                    "Stage factory: RouteByFieldStage"
                );
                Box::new(stages::route_by_field::RouteByFieldStage {
                    field: field.clone(),
                    // Convert to HashSet at construction time for O(1) per-row lookup.
                    known_values: known_values.iter().cloned().collect(),
                    fallback: fallback.clone(),
                    also_emit_unified: also_emit_unified.clone(),
                    target_table: target_table.clone(),
                })
            }

            // ─── JSON unnest: compile plans for each sub-table ───
            StageConfig::JsonUnnest { unnests } => {
                let plans = unnests
                    .iter()
                    .map(|u| {
                        let plan = JsonExtractPlan::compile(
                            &u.name,
                            &u.source_field,
                            &u.array_path,
                            &u.columns,
                        );
                        
                        // Parse filter AOT
                        let compiled_filter = u.row_filter.as_ref()
                            .and_then(|f| stages::lag::CompiledFilter::parse(f));
                            
                        // Pass literal strings directly to JsonUnnestStage
                        let mut parsed_literals = Vec::new();
                        for lit in &u.literal_columns {
                            parsed_literals.push((lit.output.clone(), lit.value.clone()));
                        }

                        tracing::info!(
                            index = i,
                            table = %u.name,
                            columns = u.columns.len(),
                            literals = parsed_literals.len(),
                            "Stage factory: compiled JsonExtractPlan with dynamic literal generators"
                        );
                        (u.name.clone(), plan, compiled_filter, parsed_literals)
                    })
                    .collect();
                Box::new(stages::json_unnest::JsonUnnestStage { plans })
            }

            // ─── JSON to struct: single-pass scalar / Struct / List<Struct> extraction ───
            StageConfig::JsonToStruct {
                target_table,
                rename_table,
                source_field,
                drop_source,
                columns,
            } => {
                info!(
                    index = i,
                    target_table = ?target_table,
                    rename_table = ?rename_table,
                    source = %source_field,
                    drop_source = %drop_source,
                    columns = columns.len(),
                    "Stage factory: JsonToStructStage"
                );
                Box::new(stages::json_to_struct::JsonToStructStage::new(
                    target_table.clone(),
                    rename_table.clone(),
                    source_field.clone(),
                    *drop_source,
                    columns,
                ))
            }

            // ─── LAG delta: create per-config LagState ───
            StageConfig::Lag { config } => {
                // Images before the seconds fix read state_ttl as milliseconds, so
                // configs carried over from them (e.g. 7200000 for 2 h) now mean months.
                if config.state_ttl > 7 * 24 * 3600 {
                    warn!(
                        state_ttl = config.state_ttl,
                        days = config.state_ttl / 86_400,
                        "lag state_ttl is in seconds; this value keeps state for over 7 days — \
                         is it a leftover millisecond value?"
                    );
                }
                let lag_key = config.key.join("|");
                let shared_map = deps.lag_maps
                    .get(&lag_key)
                    .cloned()
                    .unwrap_or_else(|| Arc::new(dashmap::DashMap::new()));
                let lag_state = LagState::new_shared(
                    config.key.clone(),
                    config.columns.clone(),
                    shared_map,
                    config.floor_at_zero,
                )
                .with_state_ttl(config.state_ttl)
                .with_reset_recovery(config.reset_recovery)
                .with_time_column(config.time_column.clone())
                .with_time_column_unit(config.time_column_unit)
                .with_attach_time_recovery(
                    config.attach_time_recovery,
                    config.attach_time_column.clone(),
                    config.attach_time_column_unit,
                    config.attach_recovery_max_age_secs,
                )
                .with_bsid_tracking(
                    config.attach_recovery_track_column.clone(),
                    config.attach_recovery_carrier_column.clone(),
                    config.attach_recovery_skip_terminals.clone(),
                );
                let output_columns: Vec<String> = config.columns.iter()
                    .map(|c| c.output.clone())
                    .collect();
                let output_columns_set = output_columns.iter().cloned().collect();
                let compiled_filter = config.filter.as_ref()
                    .and_then(|f| stages::lag::CompiledFilter::parse(f));
                Box::new(stages::lag::LagStage {
                    target_table: config.table.clone(),
                    filter: compiled_filter,
                    null_matches: config.null_matches,
                    output_columns,
                    output_columns_set,
                    lag_state: Arc::new(lag_state),
                })
            }

            // ─── Column transform: pass config + optional FF3 cipher ───
            StageConfig::ColumnTransform { transforms } => {
                Box::new(stages::column_transform::ColumnTransformStage {
                    config: transforms.clone(),
                    cipher: deps.ff3_cipher.clone(),
                    compiled: std::sync::OnceLock::new(),
                })
            }

            // ─── Expression: pass config ───
            StageConfig::Expression { target_table, columns } => {
                Box::new(stages::expression::ExpressionStage {
                    target_table: target_table.clone(),
                    columns: columns.clone(),
                })
            }

            // ─── Enrich: BQ dimension LEFT JOIN ───
            StageConfig::Enrich { state_table: Some(name), config: enrich_cfg } => {
                let (stage, table) = enrich_from_state_table(name, enrich_cfg, &deps.state_tables)?;
                info!(
                    index = i,
                    state_table = %table,
                    join_key_columns = ?stage.join_key_columns,
                    "Stage factory: EnrichStage wired to state table"
                );
                Box::new(stage)
            }

            StageConfig::Enrich { state_table: None, config: enrich_cfg } => {
                let alias = enrich_cfg.effective_alias();
                let lt = deps.lookup_tables.get(&alias)
                    .cloned()
                    .context(format!("Enrich lookup table not found for alias '{}' — was it loaded from BQ?", alias))?;
                let key_cfg = enrich_cfg.effective_key();
                let join_key_columns = key_cfg.stream_fields.clone();
                let key_separator = key_cfg.separator.clone();
                info!(
                    index = i,
                    alias = %alias,
                    join_key_columns = ?join_key_columns,
                    key_separator = %key_separator,
                    select_cols = enrich_cfg.select.len(),
                    "Stage factory: EnrichStage wired to BQ dimension table"
                );
                Box::new(stages::enrich::EnrichStage {
                    alias,
                    lookup_table: lt,
                    join_key_columns,
                    key_separator,
                    selected: None,
                })
            }

            // ─── Window assign: splits the chain into an AggregateStage ───
            StageConfig::WindowAssign { window, aggregations, target_table } => {
                let tolerance = window.watermark_tolerance_secs();
                let cfg_max = window.max_open_windows;
                let assigner = if window.is_tumbling() {
                    WindowAssigner::tumbling(window.size_secs())
                } else {
                    WindowAssigner::hop(window.size_secs(), window.slide_secs())
                };

                let is_raw = aggregations.is_empty() && window.group_by.is_empty();

                if is_raw {
                    let eager = window.eager_eval();
                    let slide = window.slide_secs();
                    let window_size_secs = window.size_secs() as i64;
                    info!(index = i, idle_timeout_secs = window.idle_timeout_secs(), eager_eval = eager, slide_secs = slide, window_size_secs, "Stage factory: WindowAssignStage (raw accumulation mode)");
                    let state = Arc::new(tokio::sync::Mutex::new(
                        crate::engine::stages::window_assign::WindowAccumulatorState::new(tolerance, window_size_secs)
                    ));
                    raw_window_state = Some(state.clone());
                    raw_window_eager_eval = eager;
                    raw_window_slide_secs = slide;
                    _raw_window_size_secs = window_size_secs as u64;

                    let agg_plan = Arc::new(AggPlan::from_config(&window.group_by, aggregations));
                    Box::new(stages::window_assign::WindowAssignStage {
                        assigner,
                        agg_plan,
                        state,
                        timestamp_field: window.timestamp_field.clone().unwrap_or_else(|| "epoch".into()),
                        group_by: window.group_by.clone(),
                        idle_timeout_secs: window.idle_timeout_secs(),
                        window_size_secs,
                    })
                } else {
                    let downstream_configs = &stage_configs[i + 1..];
                    // Recursively build the downstream executor, sharing parent state Arcs.
                    let downstream_executor = Arc::new(build_executor_with_shared_state(
                        downstream_configs,
                        config,
                        deps,
                        Arc::clone(&shared_slot_state),
                        Arc::clone(&shared_direct_state),
                    )?.executor);

                    let max_open = if !window.is_tumbling() {
                        let slide = window.slide_secs().max(1);
                        let min_open = (window.size_secs() / slide) as usize + 2;
                        cfg_max.max(min_open)
                    } else { cfg_max };
                    let agg_plan = Arc::new(AggPlan::from_config(&window.group_by, aggregations));
                    let n_aggs = agg_plan.n_aggs();
                    let mut store = SharedWindowStore::new(tolerance, max_open, n_aggs, window.idle_timeout_secs());
                    let key_watermark = match window.key_watermark.as_ref() {
                        Some(kw) => {
                            let mut positions = Vec::with_capacity(kw.columns.len());
                            for c in &kw.columns {
                                let pos = window.group_by.iter().position(|g| g == c).ok_or_else(|| anyhow::anyhow!(
                                    "window.key_watermark.columns: '{}' is not in window.group_by", c
                                ))?;
                                positions.push(pos);
                            }
                            if kw.columns.is_empty() {
                                return Err(anyhow::anyhow!("window.key_watermark.columns must not be empty"));
                            }
                            if let Some(lane) = kw.lane_field.as_ref() {
                                if kw.columns.contains(lane) {
                                    return Err(anyhow::anyhow!(
                                        "window.key_watermark.lane_field '{}' must not also be a key column", lane
                                    ));
                                }
                            }
                            let emit_secs = kw.emit_interval_secs().max(1);
                            info!(
                                index = i,
                                columns = ?kw.columns,
                                field = %kw.field,
                                emit_interval_secs = emit_secs,
                                ready_delay_secs = kw.ready_delay_secs(),
                                idle_evict_secs = kw.idle_evict_secs(),
                                lane_field = ?kw.lane_field,
                                lane_idle_secs = kw.lane_idle_secs(),
                                "Stage factory: per-key window closing enabled"
                            );
                            store = store.with_key_watermarks(crate::engine::window::KeyWatermarkTracker::new(
                                positions, kw.ready_delay_secs(), kw.idle_evict_secs(),
                            ).with_lane_idle(kw.lane_idle_secs()));
                            Some(stages::aggregate::KeyWatermarkRuntime {
                                columns: kw.columns.clone(),
                                field: kw.field.clone(),
                                lane_field: kw.lane_field.clone(),
                                emit_interval: std::time::Duration::from_secs(emit_secs),
                            })
                        }
                        None => None,
                    };
                    let store = Arc::new(store);
                    window_build_info = Some(WindowBuildInfo {
                        store: store.clone(),
                        n_group_cols: window.group_by.len(),
                    });

                    let stage_agg_cols = agg_plan.agg_columns.iter().map(|(col, _, _)| col.clone()).collect();

                    let mut agg_declared: Vec<ColumnTypeSpec> = config.output.static_columns.iter().cloned().collect();
                    agg_declared.extend(config.output.temporal_columns.iter().cloned());

                    let stage = stages::aggregate::AggregateStage::new(
                        assigner,
                        agg_plan,
                        store,
                        window.group_by.clone(),
                        stage_agg_cols,
                        window.timestamp_field.clone(),
                        downstream_executor,
                        deps.partition_count.clone(),
                        config.name.clone(),
                        target_table.clone(),
                        Arc::new(agg_declared),
                    );
                    let stage: Box<dyn Stage> = match key_watermark {
                        Some(kw) => Box::new(stage.with_key_watermark(kw)),
                        None => Box::new(stage),
                    };

                    stage_pairs.push((stage, ErrorPolicy::default()));
                    break; // We've consumed the rest of the chain!
                }
            }

            StageConfig::WindowFlush => {
                if let Some(state) = raw_window_state.clone() {
                    info!(index = i, eager_eval = raw_window_eager_eval, slide_secs = raw_window_slide_secs, "Stage factory: WindowFlushStage (raw accumulation mode)");
                    Box::new(stages::window_flush::WindowFlushStage {
                        state,
                        agg_plan: Arc::new(AggPlan::from_config(&[], &[])),
                        group_by: vec![],
                        eager_eval: raw_window_eager_eval,
                        slide_interval: std::time::Duration::from_secs(raw_window_slide_secs),
                    })
                } else {
                    // Handled internally by AggregateStage background ticker now
                    continue;
                }
            }

            // ─── Join: stream/dimension enrichment ───
            StageConfig::Join { joins } => {
                let mut join_ops = Vec::new();
                for join_cfg in joins {
                    let alias = join_cfg.alias.clone().unwrap_or_else(|| "default".into());
                    let lt = deps.lookup_tables.get(&alias)
                        .cloned()
                        .context(format!("Lookup table not found for join alias '{}'", alias))?;
                    let join_key = join_cfg.on.first()
                        .map(|k| k.left.clone())
                        .unwrap_or_default();
                    info!(
                        index = i,
                        alias = %alias,
                        join_key = %join_key,
                        lookup_cols = lt.columns.len(),
                        "Stage factory: JoinStage wired to lookup table"
                    );
                    join_ops.push(stages::join::JoinOp {
                        alias,
                        lookup_table: lt,
                        join_key_column: join_key,
                    });
                }
                Box::new(stages::join::JoinStage { joins: join_ops })
            }

            // ─── Derive: pass columns config ───
            StageConfig::Derive { target_table, columns } => {
                let derive_configs: Vec<DeriveConfig> = columns
                    .iter()
                    .map(|c| DeriveConfig {
                        output: c.output.clone(),
                        expr: c.expr.clone(),
                    })
                    .collect();
                Box::new(stages::derive::DeriveStage {
                    target_table: target_table.clone(),
                    columns: derive_configs,
                })
            }

            // ─── Melt: unpivot wide rows into narrow metric rows ───
            StageConfig::Melt { input_table, output_table, timestamp_column, tag_columns, value_columns } => {
                info!(
                    index = i,
                    input_table = ?input_table,
                    output_table = %output_table,
                    timestamp_column = %timestamp_column,
                    tag_columns = tag_columns.len(),
                    value_columns = value_columns.len(),
                    "Stage factory: MeltStage ({} metrics per row)", value_columns.len()
                );
                Box::new(stages::melt::MeltStage {
                    input_table: input_table.clone(),
                    output_table: output_table.clone(),
                    timestamp_column: timestamp_column.clone(),
                    tag_columns: tag_columns.clone(),
                    value_columns: value_columns.iter().map(|vc| stages::melt::MeltValueColumn {
                        source: vc.source.clone(),
                        metric: vc.metric.clone(),
                    }).collect(),
                })
            }

            // ─── Avro translate: schema-to-schema translation ───
            StageConfig::AvroTranslate { source_column, sink_schema_path } => {
                let schema_json = std::fs::read_to_string(sink_schema_path)
                    .unwrap_or_else(|e| {
                        panic!("Failed to read sink schema from '{}': {}", sink_schema_path, e);
                    });
                let sink_schema = apache_avro::Schema::parse_str(&schema_json)
                    .unwrap_or_else(|e| {
                        panic!("Failed to parse sink schema from '{}': {}", sink_schema_path, e);
                    });
                let named_schemas = stages::avro_translate::collect_named_schemas(&sink_schema);
                info!(
                    index = i,
                    source_column = %source_column,
                    sink_schema_path = %sink_schema_path,
                    named_types = named_schemas.len(),
                    "Stage factory: AvroTranslateStage with {} named types",
                    named_schemas.len()
                );
                Box::new(stages::avro_translate::AvroTranslateStage {
                    source_column: source_column.clone(),
                    sink_schema: Arc::new(sink_schema),
                    named_schemas,
                    out_schema: Arc::new(arrow::datatypes::Schema::new(vec![
                        arrow::datatypes::Field::new(stages::avro_translate::AVRO_DATUM_COLUMN, arrow::datatypes::DataType::Binary, true),
                    ])),
                })
            }

            // ─── H3 Enrichment: derive H3 cell IDs from lat/lon ───
            StageConfig::H3Enrich { lat_column, lon_column, levels } => {
                info!(
                    index = i,
                    lat = %lat_column,
                    lon = %lon_column,
                    levels = levels.len(),
                    "Stage factory: H3EnrichStage ({} levels: {})",
                    levels.len(),
                    levels.iter().map(|l| format!("res{}→{}", l.resolution, l.output)).collect::<Vec<_>>().join(", ")
                );
                Box::new(stages::h3_enrich::H3EnrichStage {
                    lat_column: lat_column.clone(),
                    lon_column: lon_column.clone(),
                    levels: levels.clone(),
                })
            }

            // ─── Log Bloom: per-batch Bloom filter generation ───
            StageConfig::LogBloom { source_column, false_positive_rate } => {
                info!(
                    index = i,
                    source = %source_column,
                    fp_rate = false_positive_rate,
                    "Stage factory: LogBloomStage"
                );
                Box::new(stages::log_bloom::LogBloomStage::new(
                    stages::log_bloom::LogBloomConfig {
                        source_column: source_column.clone(),
                        false_positive_rate: *false_positive_rate,
                    },
                ))
            }

            // ─── Log Embed: semantic embedding generation ───
            StageConfig::LogEmbed { model, severity_filter, batch_size } => {
                info!(
                    index = i,
                    model = %model,
                    severity_filter = %severity_filter,
                    batch_size = batch_size,
                    "Stage factory: LogEmbedStage"
                );
                Box::new(stages::log_embed::LogEmbedStage::new(
                    stages::log_embed::LogEmbedConfig {
                        model: model.clone(),
                        severity_filter: severity_filter.clone(),
                        batch_size: *batch_size,
                    },
                ))
            }

            // ─── Log Anomaly: z-score anomaly detection ───
            StageConfig::LogAnomaly { baseline_window, threshold_z_score, group_by } => {
                info!(
                    index = i,
                    baseline = %baseline_window,
                    z_score = threshold_z_score,
                    groups = ?group_by,
                    "Stage factory: LogAnomalyStage"
                );
                Box::new(stages::log_anomaly::LogAnomalyStage::new(
                    stages::log_anomaly::LogAnomalyConfig {
                        baseline_window: baseline_window.clone(),
                        threshold_z_score: *threshold_z_score,
                        group_by: group_by.clone(),
                    },
                ))
            }

            // ─── Log Alert: threshold-based alerting ───
            StageConfig::LogAlert { rules } => {
                info!(
                    index = i,
                    rules = rules.len(),
                    "Stage factory: LogAlertStage"
                );
                Box::new(stages::log_alert::LogAlertStage::new(rules.clone()))
            }

            // ─── AI Causal Clustering: Generative incident topology + synthesis ───
            /*
            StageConfig::AiCausalClustering { min_zones, ongoing_threshold, gemini_model, cooldown_window_secs, llm_temperature, llm_max_output_tokens, topology_uri, bayesian } => {
                let bayesian_config = flex_rca::math::BayesianConfig {
                    tau_hop_secs: bayesian.tau_hop_secs,
                    no_path_penalty: bayesian.no_path_penalty,
                    semantic_null_baseline: bayesian.semantic_null_baseline,
                    semantic_sharpness: bayesian.semantic_sharpness,
                    hop_decay_rate: bayesian.hop_decay_rate,
                    max_hops: bayesian.max_hops,
                    log_prior: bayesian.log_prior,
                    emergent_threshold: 0.90, // not user-facing at global level
                    same_host_temporal_boost: bayesian.same_host_temporal_boost,
                    same_host_temporal_scale: bayesian.same_host_temporal_scale,
                };
                info!(
                    index = i,
                    min_zones,
                    ongoing_threshold,
                    cooldown_window_secs,
                    gemini_model = %gemini_model,
                    llm_temperature,
                    llm_max_output_tokens,
                    topology_uri = %topology_uri,
                    tau_hop_secs = bayesian.tau_hop_secs,
                    no_path_penalty = bayesian.no_path_penalty,
                    log_prior = bayesian.log_prior,
                    semantic_sharpness = bayesian.semantic_sharpness,
                    "Stage factory: AiCausalClusteringStage (YAML-configured Bayesian)"
                );
                Box::new(stages::ai_causal_clustering::AiCausalClusteringStage {
                    min_zones: *min_zones,
                    ongoing_threshold: *ongoing_threshold,
                    gemini_model: gemini_model.clone(),
                    cooldown_window_secs: *cooldown_window_secs,
                    llm_temperature: *llm_temperature,
                    llm_max_output_tokens: *llm_max_output_tokens,
                    topology_uri: topology_uri.clone(),
                    state: std::sync::Arc::new(tokio::sync::Mutex::new(Vec::new())),
                    topology: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
                    bayesian_config,
                    auto_accept_probability: 0.80,
                    gemini_min_probability: 0.30,
                    max_concurrent_gemini: 10,
                })
            }
            */

            // ─── Webhook Dispatch: Slack + PagerDuty dual-channel dispatch ───
            StageConfig::WebhookDispatch { min_hosts_for_pagerduty, cooldown_seconds } => {
                info!(
                    index = i,
                    min_hosts_for_pagerduty,
                    cooldown_seconds,
                    "Stage factory: WebhookDispatchStage"
                );
                let mut stage = stages::webhook_dispatch::WebhookDispatchStage::new();
                stage.min_hosts_for_pagerduty = *min_hosts_for_pagerduty;
                stage.cooldown_seconds = *cooldown_seconds;
                Box::new(stage)
            }

            // ─── Row Filter: drop rows not matching predicate ───
            StageConfig::RowFilter { filter, target_table } => {
                let compiled = stages::lag::CompiledFilter::parse(filter)
                    .ok_or_else(|| anyhow::anyhow!("Cannot parse row_filter: {}", filter))?;
                info!(index = i, filter = %filter, target_table = ?target_table, "Stage factory: RowFilterStage");
                Box::new(stages::row_filter::RowFilterStage { filter: compiled, target_table: target_table.clone() })
            }

            // ─── Conditional column: derive bool/string columns from string equality rules ───
            StageConfig::ConditionalColumn { rules } => {
                info!(index = i, rule_count = rules.len(), "Stage factory: ConditionalColumnStage");
                Box::new(stages::conditional_column::ConditionalColumnStage {
                    rules: rules.clone(),
                })
            }

            // ─── Array project: extract struct fields from List<Struct> into parallel List<scalar> columns ───
            StageConfig::ArrayProject { source, fields } => {
                info!(
                    index = i,
                    source = %source,
                    output_fields = ?fields.iter().map(|f| f.output.as_str()).collect::<Vec<_>>(),
                    "Stage factory: ArrayProjectStage"
                );
                Box::new(crate::engine::stages::array_project::ArrayProjectStage {
                    source: source.clone(),
                    fields: fields.clone(),
                })
            }

            // ─── Array enrich: look up BQ-loaded map for each element of a List<Int32> column ───
            StageConfig::ArrayEnrich { config } => {
                info!(
                    index = i,
                    source = %config.source,
                    table = %config.table,
                    key = %config.key,
                    output_fields = ?config.fields.iter().map(|f| f.output.as_str()).collect::<Vec<_>>(),
                    "Stage factory: ArrayEnrichStage"
                );
                Box::new(crate::engine::stages::array_enrich::ArrayEnrichStage {
                    config: config.clone(),
                    lookup: std::sync::Arc::new(dashmap::DashMap::new()),
                })
            }

            // ─── Fan-out: parallel predicate-based multi-table fan-out ───
            StageConfig::FanOut { targets } => {
                info!(
                    index = i,
                    target_count = targets.len(),
                    target_names = ?targets.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
                    "Stage factory: FanOutStage"
                );
                let built_targets = targets
                    .iter()
                    .map(|t| {
                        let filter = t.filter.as_ref()
                            .map(|f| stages::lag::CompiledFilter::parse(f)
                                .ok_or_else(|| anyhow::anyhow!(
                                    "fan_out: cannot parse filter for target '{}': {}",
                                    t.name, f
                                )))
                            .transpose()?;
                        Ok(stages::fan_out::FanOutTarget {
                            name: t.name.clone(),
                            filter,
                            columns: t.columns.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Box::new(stages::fan_out::FanOutStage { targets: built_targets })
            }

            // ─── Stateful Pivot: carry-forward metric combining ───
            StageConfig::StatefulPivot { key, emit_mode, emit_on, pivot_columns, pivot_flags, passthrough_flags, dedup_ts_column, dedup_key_columns, emit_window, emit_window_before, emit_window_after, companion_ts_column, pivot_max_age, pending_timeout_ms, max_pending_per_key, state_ttl } => {
                let is_complete = emit_mode == "complete";
                let ew = emit_window.unwrap_or(0);
                // Window-mode-only validation for the opt-in options; complete mode and
                // configs that don't set them are not checked (no behaviour change).
                if !is_complete {
                    if !pivot_flags.is_empty() && pivot_flags.len() != pivot_columns.len() {
                        anyhow::bail!(
                            "stateful_pivot: pivot_flags ({}) must be 1:1 with pivot_columns ({})",
                            pivot_flags.len(), pivot_columns.len()
                        );
                    }
                    if emit_window_before.is_some() || emit_window_after.is_some() {
                        if ew <= 0 {
                            anyhow::bail!("stateful_pivot: emit_window_before/emit_window_after require emit_window > 0");
                        }
                        if emit_window_before.map_or(false, |v| v < 0) || emit_window_after.map_or(false, |v| v < 0) {
                            anyhow::bail!("stateful_pivot: emit_window_before/emit_window_after must be >= 0");
                        }
                    }
                }
                let state = Arc::new(dashmap::DashMap::new());
                info!(
                    index = i,
                    key = ?key,
                    emit_mode = %emit_mode,
                    emit_on = ?emit_on,
                    pivot_columns = ?pivot_columns,
                    passthrough_flags = ?passthrough_flags,
                    dedup_ts_column = ?dedup_ts_column,
                    emit_window = ew,
                    emit_window_before = ?emit_window_before,
                    emit_window_after = ?emit_window_after,
                    pivot_flags = ?pivot_flags,
                    companion_ts_column = ?companion_ts_column,
                    pivot_max_age = ?pivot_max_age,
                    pending_timeout_ms = ?pending_timeout_ms,
                    max_pending_per_key = ?max_pending_per_key,
                    state_ttl,
                    "Stage factory: StatefulPivotStage (mode={})", emit_mode
                );
                Box::new(stages::stateful_pivot::StatefulPivotStage {
                    key_columns: key.clone(),
                    emit_mode: if is_complete { stages::stateful_pivot::EmitMode::Complete } else { stages::stateful_pivot::EmitMode::Window },
                    emit_on: emit_on.clone().unwrap_or_default(),
                    pivot_columns: pivot_columns.clone(),
                    pivot_flags: pivot_flags.clone(),
                    passthrough_flags: passthrough_flags.clone(),
                    state_ttl: *state_ttl,
                    state,
                    dedup_ts_column: dedup_ts_column.clone(),
                    dedup_key_columns: dedup_key_columns.clone(),
                    dedup_set: Arc::new(dashmap::DashSet::new()),
                    emit_window: ew,
                    emit_window_before: *emit_window_before,
                    emit_window_after: *emit_window_after,
                    pending_emits: Arc::new(dashmap::DashMap::new()),
                    complete_state: Arc::new(dashmap::DashMap::new()),
                    companion_ts_column: companion_ts_column.clone(),
                    pivot_max_age: *pivot_max_age,
                    pending_timeout_ms: *pending_timeout_ms,
                    max_pending_per_key: *max_pending_per_key,
                })
            }

            // ─── Array Collect: build ListArray columns from scalar values ───
            StageConfig::ArrayCollect { mode, key, table, carry, collect, shape, output, emit_on, window_size, timestamp_field, max_items, state_ttl } => {
                use stages::array_collect::{CollectMode, CollectShape};

                let cmode = CollectMode::from_str(mode)
                    .ok_or_else(|| anyhow::anyhow!("array_collect: invalid mode '{}' (expected batch|trigger|tumbling|sliding)", mode))?;
                let cshape = match shape {
                    Some(s) => CollectShape::from_str(s)
                        .ok_or_else(|| anyhow::anyhow!("array_collect: invalid shape '{}' (expected columns|struct)", s))?,
                    None => CollectShape::Columns,
                };

                // `batch` is stateless and emits at the end of every call — the
                // windowing/trigger knobs have no meaning there. Reject them rather
                // than silently ignoring a setting the author believes is in effect.
                if cmode == CollectMode::Batch {
                    for (name, set) in [
                        ("emit_on", emit_on.is_some()),
                        ("window_size", window_size.is_some()),
                        ("timestamp_field", timestamp_field.is_some()),
                    ] {
                        if set {
                            return Err(anyhow::anyhow!(
                                "array_collect: '{}' has no meaning with mode: batch — batch groups \
                                 the rows of one StageBatch and emits at the end of it, keeping no \
                                 cross-batch state. Remove '{}', or use mode: trigger.",
                                name, name
                            ));
                        }
                    }
                }

                // `output:` names the single struct column; it is meaningless (and
                // would be silently dropped) under `shape: columns`.
                match (cshape, output.as_deref()) {
                    (CollectShape::Struct, None) => {
                        return Err(anyhow::anyhow!(
                            "array_collect: shape: struct requires 'output' — the name of the single \
                             ARRAY<STRUCT<..>> column to emit."
                        ));
                    }
                    (CollectShape::Columns, Some(o)) => {
                        return Err(anyhow::anyhow!(
                            "array_collect: 'output: {}' is only used by shape: struct. Under \
                             shape: columns each collect entry names its own column via \
                             collect[].output.",
                            o
                        ));
                    }
                    _ => {}
                }

                // `shape: struct` is now fully supported by both GCS/MFB (struct shredding)
                // and the Kafka loopback (Avro array<record> via arrow_scalar_to_avro StructArray).

                // Output column names must be unique across key, carry and the
                // collected columns: `bq_sink` builds its proto field numbers from the
                // Arrow schema by index, so a duplicate name is a silent data swap.
                {
                    let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
                    let collected: Vec<&str> = match cshape {
                        CollectShape::Struct => output.iter().map(|s| s.as_str()).collect(),
                        CollectShape::Columns => collect.iter().map(|s| s.output.as_str()).collect(),
                    };
                    for name in key.iter().map(|s| s.as_str())
                        .chain(carry.iter().map(|s| s.as_str()))
                        .chain(collected)
                    {
                        if !seen.insert(name) {
                            return Err(anyhow::anyhow!(
                                "array_collect: duplicate output column '{}' across key/carry/collect — \
                                 output column names must be unique.",
                                name
                            ));
                        }
                    }
                }

                let specs: Vec<stages::array_collect::CollectSpec> = collect.iter()
                    .map(|s| {
                        let elem_type = stages::array_collect::CollectType::from_str(&s.elem_type)
                            .ok_or_else(|| anyhow::anyhow!(
                                "array_collect: invalid type '{}' for column '{}' (expected {})",
                                s.elem_type,
                                s.output,
                                stages::array_collect::CollectType::ACCEPTED,
                            ))?;
                        Ok(stages::array_collect::CollectSpec {
                            source: s.source.clone(),
                            output: s.output.clone(),
                            elem_type,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let window_ms = match window_size {
                    Some(w) => stages::array_collect::parse_duration_ms(w)?,
                    None => 0,
                };
                if matches!(cmode, CollectMode::Tumbling | CollectMode::Sliding) && window_ms == 0 {
                    return Err(anyhow::anyhow!("array_collect: {} mode requires window_size", mode));
                }
                info!(
                    index = i,
                    mode = %mode,
                    key = ?key,
                    carry = ?carry,
                    shape = ?cshape,
                    output = ?output,
                    outputs = ?specs.iter().map(|s| s.output.clone()).collect::<Vec<_>>(),
                    emit_on = ?emit_on,
                    window_ms,
                    timestamp_field = ?timestamp_field,
                    max_items = ?max_items,
                    state_ttl,
                    table = ?table,
                    "Stage factory: ArrayCollectStage"
                );
                Box::new(stages::array_collect::ArrayCollectStage {
                    mode: cmode,
                    key_columns: key.clone(),
                    carry_columns: carry.clone(),
                    specs,
                    shape: cshape,
                    output: output.clone(),
                    emit_on: emit_on.clone(),
                    window_ms,
                    timestamp_field: timestamp_field.clone(),
                    max_items: *max_items,
                    state_ttl: *state_ttl,
                    table: table.clone(),
                    state: Arc::new(dashmap::DashMap::new()),
                })
            }

            // ─── Regional Incident Flatten: flattens nested arrays ───
            StageConfig::RegionalIncidentFlatten => {
                info!(
                    index = i,
                    "Stage factory: RegionalIncidentFlattenStage"
                );
                Box::new(stages::regional_incident_flatten::RegionalIncidentFlattenStage)
            }

            // ─── KV array extract: parse JSON array of {field_name, field_value} objects ───
            StageConfig::KvArrayExtract {
                source_field, name_key, value_key, encrypted_value_key,
                emit_encrypted_columns, drop_source, columns, target_table,
            } => {
                use crate::engine::stages::kv_array_extract::{KvArrayExtractStage, KvColumn, parse_data_type};
                let kv_columns: Vec<KvColumn> = columns.iter().map(|c| KvColumn {
                    aliases: c.aliases.clone(),
                    output: c.output.clone(),
                    target_type: parse_data_type(&c.field_type),
                }).collect();
                let mut alias_index = std::collections::HashMap::new();
                for (i, col) in kv_columns.iter().enumerate() {
                    for alias in &col.aliases {
                        alias_index.insert(alias.clone(), i);
                    }
                }
                info!(
                    index = i,
                    source_field = %source_field,
                    columns = kv_columns.len(),
                    target_table = ?target_table,
                    "Stage factory: KvArrayExtractStage"
                );
                Box::new(KvArrayExtractStage {
                    source_field: source_field.clone(),
                    name_key: name_key.clone(),
                    value_key: value_key.clone(),
                    encrypted_value_key: encrypted_value_key.clone(),
                    emit_encrypted_columns: *emit_encrypted_columns,
                    drop_source: *drop_source,
                    columns: kv_columns,
                    alias_index,
                    target_table: target_table.clone(),
                })
            }

            // ─── Vstat unnest: single-level JSON array unnest using vstat flattener ───
            StageConfig::VstatUnnest { source_field, array_path, columns, drop_columns, compute } => {
                let plan = crate::transform::json_flattener_vstat::JsonExtractPlan::compile(
                    "vstat_unnest",
                    source_field,
                    array_path,
                    columns,
                );
                info!(
                    index = i,
                    source = %source_field,
                    columns = columns.len(),
                    compute = compute.len(),
                    "Stage factory: VstatUnnestStage"
                );
                Box::new(stages::vstat_unnest::VstatUnnestStage {
                    plan,
                    drop_columns: drop_columns.clone(),
                    compute: compute.clone(),
                })
            }

            // ─── Column select: prune batch to configured column subset ───
            StageConfig::ColumnSelect { target_table, columns, error_on_missing } => {
                info!(
                    index = i,
                    columns = columns.len(),
                    target_table = ?target_table,
                    error_on_missing = %error_on_missing,
                    "Stage factory: ColumnSelectStage"
                );
                Box::new(stages::column_select::ColumnSelectStage {
                    target_table: target_table.clone(),
                    columns: columns.clone(),
                    error_on_missing: *error_on_missing,
                })
            }

            StageConfig::ArrayPad { source_field, output_field, target_length, pad_value, drop_source } => {
                info!(
                    index = i,
                    source = %source_field,
                    output = %output_field,
                    pad_value = %pad_value,
                    "Stage factory: ArrayPadStage"
                );
                Box::new(stages::array_pad::ArrayPadStage {
                    source_field: source_field.clone(),
                    output_field: output_field.clone(),
                    target_length: target_length.clone(),
                    pad_value: pad_value.clone(),
                    drop_source: *drop_source,
                })
            }

            StageConfig::ArrayEnrichLookup { source_field, output_field, config, transforms, drop_source } => {
                let alias = config.alias.as_deref().unwrap_or("unknown");
                let lookup_table = deps
                    .lookup_tables
                    .get(alias)
                    .ok_or_else(|| anyhow::anyhow!(
                        "ArrayEnrichLookup requires lookup table '{}' but it was not found in context",
                        alias
                    ))?;

                let transform_ops: Vec<crate::transform::column_transforms::TransformOp> = transforms
                    .iter()
                    .filter_map(|t| {
                        if let Some(inner) = t.strip_prefix("replace(").and_then(|s| s.strip_suffix(")")) {
                            let parts: Vec<&str> = inner.split(',').map(|s| s.trim()).collect();
                            if parts.len() == 2 {
                                return Some(crate::transform::column_transforms::TransformOp::Replace(
                                    parts[0].to_string(),
                                    parts[1].to_string(),
                                ));
                            }
                        }
                        None
                    })
                    .collect();

                info!(
                    index = i,
                    source = %source_field,
                    output = %output_field,
                    alias = %alias,
                    transforms = transforms.len(),
                    "Stage factory: ArrayEnrichLookupStage"
                );
                Box::new(stages::array_enrich_lookup::ArrayEnrichLookupStage {
                    source_field: source_field.clone(),
                    output_field: output_field.clone(),
                    lookup_table: lookup_table.clone(),
                    transforms: transform_ops,
                    drop_source: *drop_source,
                })
            }

            StageConfig::ArrayAggregate { source_field, output_field, operation, drop_source } => {
                let agg_op = stages::array_aggregate::AggregateOp::from_str(operation)
                    .ok_or_else(|| anyhow::anyhow!(
                        "Invalid aggregate operation '{}'. Valid: avg, sum, min, max, count, count_non_null",
                        operation
                    ))?;

                info!(
                    index = i,
                    source = %source_field,
                    output = %output_field,
                    operation = %operation,
                    "Stage factory: ArrayAggregateStage"
                );
                Box::new(stages::array_aggregate::ArrayAggregateStage {
                    source_field: source_field.clone(),
                    output_field: output_field.clone(),
                    operation: agg_op,
                    drop_source: *drop_source,
                })
            }

            StageConfig::ArrayExtractField { source_field, extract_field, output_field, target_type, drop_source } => {
                let data_type = match target_type.as_str() {
                    "string" | "utf8" => arrow::datatypes::DataType::Utf8,
                    "i32" | "int32" => arrow::datatypes::DataType::Int32,
                    "i64" | "int64" => arrow::datatypes::DataType::Int64,
                    "f64" | "float64" => arrow::datatypes::DataType::Float64,
                    _ => return Err(anyhow::anyhow!(
                        "Unsupported target_type '{}' for ArrayExtractField. Valid: string, i32, i64, f64",
                        target_type
                    )),
                };

                info!(
                    index = i,
                    source = %source_field,
                    extract = %extract_field,
                    output = %output_field,
                    target_type = %target_type,
                    "Stage factory: ArrayExtractFieldStage"
                );
                Box::new(stages::array_extract_field::ArrayExtractFieldStage {
                    source_field: source_field.clone(),
                    extract_field: extract_field.clone(),
                    output_field: output_field.clone(),
                    target_type: data_type,
                    drop_source: *drop_source,
                })
            }

            StageConfig::ArrayFilter { filters } => {
                let stage_filters: Result<Vec<stages::array_filter::ArrayFilterSpec>> = filters
                    .iter()
                    .map(|filter_config| {
                        let conditions: Result<Vec<stages::array_filter::FilterCondition>> = filter_config
                            .conditions
                            .iter()
                            .map(|cond_config| {
                                let op = stages::array_filter::FilterOp::from_str(&cond_config.op)
                                    .ok_or_else(|| anyhow::anyhow!(
                                        "Invalid filter operation '{}'. Valid: in, not_in, gte, lte, gt, lt, eq, ne",
                                        cond_config.op
                                    ))?;
                                Ok(stages::array_filter::FilterCondition {
                                    field: cond_config.field.clone(),
                                    op,
                                    value: cond_config.value.clone(),
                                    values: cond_config.values.clone(),
                                    column: cond_config.column.clone(),
                                })
                            })
                            .collect();

                        Ok(stages::array_filter::ArrayFilterSpec {
                            source_field: filter_config.source_field.clone(),
                            output_field: filter_config.output_field.clone(),
                            conditions: conditions?,
                        })
                    })
                    .collect();

                info!(
                    index = i,
                    filters = filters.len(),
                    "Stage factory: ArrayFilterStage"
                );
                Box::new(stages::array_filter::ArrayFilterStage {
                    filters: stage_filters?,
                })
            }

            StageConfig::ArrayTransform { source_field, output_field, expr, drop_source } => {
                info!(
                    index = i,
                    source = %source_field,
                    output = %output_field,
                    expr = %expr,
                    "Stage factory: ArrayTransformStage"
                );
                Box::new(stages::array_transform::ArrayTransformStage {
                    source_field: source_field.clone(),
                    output_field: output_field.clone(),
                    expr: expr.clone(),
                    drop_source: *drop_source,
                })
            }

            StageConfig::MapToArray { source_field, output_field, value_only, drop_source } => {
                info!(
                    index = i,
                    source = %source_field,
                    output = %output_field,
                    value_only = %value_only,
                    "Stage factory: MapToArrayStage"
                );
                Box::new(stages::map_to_array::MapToArrayStage {
                    source_field: source_field.clone(),
                    output_field: output_field.clone(),
                    value_only: *value_only,
                    drop_source: *drop_source,
                })
            }

            StageConfig::TableMerge { source_tables, target_table } => {
                info!(
                    index = i,
                    source_tables = ?source_tables,
                    target_table = %target_table,
                    "Stage factory: TableMergeStage"
                );
                Box::new(stages::table_merge::TableMergeStage {
                    source_tables: source_tables.clone(),
                    target_table: target_table.clone(),
                })
            }

            StageConfig::TableJoin {
                sources,
                key,
                target_table,
                passthrough,
                state_ttl,
            } => {
                validate_table_join(stage_config)?;
                info!(
                    index = i,
                    sources = ?sources,
                    key = ?key,
                    target_table = %target_table,
                    passthrough,
                    "Stage factory: TableJoinStage"
                );
                Box::new(stages::table_join::TableJoinStage {
                    sources: sources.clone(),
                    key_columns: key.clone(),
                    target_table: target_table.clone(),
                    passthrough: *passthrough,
                    state_ttl: *state_ttl,
                    state: Arc::new(dashmap::DashMap::new()),
                })
            }

            StageConfig::TemporalJoin { joins } => {
                let mut join_ops = Vec::new();
                for join_cfg in joins {
                    let alias = join_cfg.alias.clone().unwrap_or_else(|| join_cfg.source.clone());
                    if join_cfg.prefer_match.is_some()
                        && join_cfg.match_mode != crate::config::pipeline::TemporalMatchMode::Nearest
                    {
                        anyhow::bail!(
                            "temporal_join '{}': prefer_match requires match_mode: nearest",
                            alias
                        );
                    }
                    let lt = deps.temporal_lookup_tables.get(&alias)
                        .cloned()
                        .context(format!("Temporal lookup table not found for alias '{}'", alias))?;
                    let join_key = join_cfg.on.first()
                        .map(|k| k.left.clone())
                        .unwrap_or_default();
                    let prefer_match = match &join_cfg.prefer_match {
                        Some(pm) => {
                            let value_idx = lt.columns.iter().position(|c| c == &pm.right)
                                .with_context(|| format!(
                                    "temporal_join '{}': prefer_match.right '{}' must be one of the select columns",
                                    alias, pm.right
                                ))?;
                            Some(stages::temporal_join::PreferMatch {
                                left_column: pm.left.clone(),
                                value_idx,
                            })
                        }
                        None => None,
                    };
                    info!(
                        index = i,
                        alias = %alias,
                        join_key = %join_key,
                        target_ts = %join_cfg.left_ts_field,
                        max_lag_secs = join_cfg.max_lag_secs,
                        match_mode = ?join_cfg.match_mode,
                        prefer_match = ?join_cfg.prefer_match.as_ref().map(|p| (&p.left, &p.right)),
                        "Stage factory: TemporalJoinStage"
                    );
                    join_ops.push(stages::temporal_join::TemporalJoinOp {
                        alias,
                        lookup_table: lt,
                        join_key_column: join_key,
                        target_ts_column: join_cfg.left_ts_field.clone(),
                        max_lag_secs: join_cfg.max_lag_secs,
                        match_mode: join_cfg.match_mode,
                        prefer_match,
                    });
                }
                Box::new(stages::temporal_join::TemporalJoinStage { joins: join_ops })
            }

            StageConfig::LinearInterpolate {
                target_table,
                interval,
                key,
                time_field,
                delta_field,
                delta_default,
                delta_max,
                distribute_columns,
                replicate_columns,
            } => {
                use crate::engine::stages::linear_interpolate::{LinearInterpolateStage, DistributeColumn};

                info!(
                    index = i,
                    interval = interval,
                    key = ?key,
                    distribute_columns = distribute_columns.len(),
                    replicate_columns = replicate_columns.len(),
                    "Stage factory: LinearInterpolateStage"
                );

                let dist_cols: Vec<DistributeColumn> = distribute_columns.iter().map(|spec| {
                    DistributeColumn { source: spec.source.clone(), output: spec.output.clone() }
                }).collect();

                Box::new(LinearInterpolateStage {
                    target_table: target_table.clone(),
                    interval: *interval,
                    key_columns: key.clone(),
                    time_field: time_field.clone(),
                    delta_field: delta_field.clone(),
                    delta_default: *delta_default,
                    delta_max: *delta_max,
                    distribute_columns: dist_cols,
                    replicate_columns: replicate_columns.clone(),
                })
            }

            StageConfig::SlotWindowStateUpdate { target_table, key, epoch_field, window_timeout_ms, aggregations } => {
                use crate::engine::stages::slot_window_state_update::{SlotWindowStateUpdateStage, SlotAggregation};

                info!(
                    index = i,
                    key = ?key,
                    aggregations = aggregations.len(),
                    timeout_ms = window_timeout_ms,
                    "Stage factory: SlotWindowStateUpdateStage"
                );

                use crate::engine::stages::slot_window_state_update::SlotFilter;
                let aggs: Vec<SlotAggregation> = aggregations.iter().map(|spec| {
                    let filter = spec.filter.as_deref()
                        .map(|f| SlotFilter::parse(f).with_context(|| format!(
                            "slot_window_state_update: invalid filter for output '{}': {}", spec.output, f)))
                        .transpose()?;
                    Ok(SlotAggregation {
                        field: spec.field.clone(),
                        operation: spec.operation.clone(),
                        output: spec.output.clone(),
                        filter,
                    })
                }).collect::<Result<Vec<_>>>()?;

                Box::new(SlotWindowStateUpdateStage {
                    target_table: target_table.clone(),
                    key_columns: key.clone(),
                    epoch_field: epoch_field.clone(),
                    window_timeout_ms: *window_timeout_ms,
                    aggregations: aggs,
                    state: Arc::clone(&shared_slot_state),
                })
            }

            StageConfig::DirectStateUpdate { target_table, state_table, key, updates, pass_through_unmatched } => {
                use crate::engine::stages::direct_state_update::{DirectStateUpdateStage, DirectUpdate, StateFieldUpdate};

                info!(
                    index = i,
                    key = ?key,
                    updates = updates.len(),
                    "Stage factory: DirectStateUpdateStage"
                );

                let update_specs: Vec<DirectUpdate> = updates.iter().map(|spec| {
                    let state_fields: Vec<StateFieldUpdate> = spec.state_fields.iter().map(|field| {
                        StateFieldUpdate { field: field.field.clone(), output: field.output.clone() }
                    }).collect();
                    DirectUpdate { source_tag: spec.source_tag.clone(), source_index: spec.source_index, state_fields }
                }).collect();

                let table = match state_table {
                    Some(name) => {
                        let t = deps.state_tables.writer(name, "direct_state_update")?;
                        if t.arrow_store().is_some() {
                            anyhow::bail!(
                                "direct_state_update: state table `{}` uses storage: arrow; merge_batch needs storage: lookup",
                                name
                            );
                        }
                        if key.len() != t.key.len() {
                            anyhow::bail!(
                                "direct_state_update: `key` {:?} must have one column per key column of state table `{}` {:?}",
                                key, name, t.key
                            );
                        }
                        for f in update_specs.iter().flat_map(|u| &u.state_fields) {
                            if !t.columns.contains(&f.output) {
                                anyhow::bail!(
                                    "direct_state_update: output `{}` is not a column of state table `{}` (columns: {:?})",
                                    f.output, name, t.columns
                                );
                            }
                        }
                        Some(t)
                    }
                    None => None,
                };

                Box::new(DirectStateUpdateStage {
                    target_table: target_table.clone(),
                    key_columns: key.clone(),
                    updates: update_specs,
                    state: Arc::clone(&shared_direct_state),
                    table,
                    pass_through_unmatched: *pass_through_unmatched,
                })
            }

            StageConfig::StateEnrich { target_table, key, state_fields } => {
                use crate::engine::stages::state_enrich::{StateEnrichStage, StateField};
                use arrow::datatypes::DataType;

                info!(
                    index = i,
                    key = ?key,
                    state_fields = state_fields.len(),
                    "Stage factory: StateEnrichStage"
                );

                let fields: Vec<StateField> = state_fields.iter().map(|spec| {
                    let data_type = match spec.field_type.as_str() {
                        "int64" => DataType::Int64,
                        "float64" => DataType::Float64,
                        "string" => DataType::Utf8,
                        other => {
                            warn!("Unsupported state field type '{}', defaulting to string", other);
                            DataType::Utf8
                        }
                    };
                    StateField { name: spec.name.clone(), data_type, nullable: spec.nullable }
                }).collect();

                Box::new(StateEnrichStage {
                    target_table: target_table.clone(),
                    key_columns: key.clone(),
                    state_fields: fields,
                    state_slot: Arc::clone(&shared_slot_state),
                    state_direct: Arc::clone(&shared_direct_state),
                })
            }

            StageConfig::ValueMap { target_table, mappings } => {
                use crate::engine::stages::value_map::{ValueMapStage, ValueMapping, MapValue};
                use arrow::datatypes::DataType;

                info!(
                    index = i,
                    mappings = mappings.len(),
                    target_table = ?target_table,
                    "Stage factory: ValueMapStage"
                );

                let mut value_mappings = Vec::new();
                for spec in mappings {
                    let output_type = match spec.output_type.as_str() {
                        "int64" => DataType::Int64,
                        "float64" => DataType::Float64,
                        "string" => DataType::Utf8,
                        other => {
                            warn!("Unsupported value_map output_type '{}', defaulting to string", other);
                            DataType::Utf8
                        }
                    };

                    let mut map = std::collections::HashMap::new();
                    for (k, v) in &spec.map {
                        let map_val = match output_type {
                            DataType::Int64 => {
                                if let Some(n) = v.as_i64() { MapValue::Int64(n) }
                                else { warn!("Failed to parse '{}' as i64, skipping", v); continue; }
                            }
                            DataType::Float64 => {
                                if let Some(n) = v.as_f64() { MapValue::Float64(n) }
                                else { warn!("Failed to parse '{}' as f64, skipping", v); continue; }
                            }
                            DataType::Utf8 => {
                                if let Some(s) = v.as_str() { MapValue::String(s.to_string()) }
                                else { warn!("Failed to parse '{}' as string, skipping", v); continue; }
                            }
                            _ => continue,
                        };
                        map.insert(k.clone(), map_val);
                    }

                    let default = spec.default.as_ref().and_then(|v| match output_type {
                        DataType::Int64 => v.as_i64().map(MapValue::Int64),
                        DataType::Float64 => v.as_f64().map(MapValue::Float64),
                        DataType::Utf8 => v.as_str().map(|s| MapValue::String(s.to_string())),
                        _ => None,
                    });

                    value_mappings.push(ValueMapping {
                        source: spec.source.clone(),
                        output: spec.output.clone(),
                        output_type,
                        default,
                        map,
                    });
                }

                Box::new(ValueMapStage {
                    target_table: target_table.clone(),
                    mappings: value_mappings,
                })
            }

            StageConfig::TypeCast { target_table, casts } => {
                use crate::engine::stages::type_cast::{TypeCastStage, ColumnCast};
                use arrow::datatypes::DataType;

                info!(
                    index = i,
                    target_table = ?target_table,
                    casts = casts.len(),
                    "Stage factory: TypeCastStage"
                );

                let cast_specs: Vec<ColumnCast> = casts
                    .iter()
                    .map(|spec| {
                        let target_type = match spec.target_type.as_str() {
                            "i32" => DataType::Int32,
                            "i64" => DataType::Int64,
                            "f64" => DataType::Float64,
                            "bool" => DataType::Boolean,
                            _ => panic!("Unsupported target type in type_cast: {}", spec.target_type),
                        };
                        ColumnCast { column: spec.column.clone(), target_type }
                    })
                    .collect();

                Box::new(TypeCastStage {
                    target_table: target_table.clone(),
                    casts: cast_specs,
                })
            }

            // ─── Thermal triangulate: heat peaks → fixes / H3 cell rows per slot ───
            StageConfig::ThermalTriangulate { config: tt } => {
                info!(
                    index = i,
                    slot = %tt.slot,
                    lateness = %tt.lateness,
                    min_views = tt.min_views,
                    gate_m = tt.gate_m,
                    h3_resolution = tt.h3_resolution,
                    outputs = ?tt.outputs,
                    zones = ?tt.zones.as_ref().map(|z| match z {
                        stages::thermal_triangulate::ZonesConfig::Path(p) => p.as_str(),
                        stages::thermal_triangulate::ZonesConfig::Full { path, .. } => path.as_str(),
                    }),
                    "Stage factory: ThermalTriangulateStage"
                );
                Box::new(
                    stages::thermal_triangulate::ThermalTriangulateStage::new(tt)
                        .context("building thermal_triangulate stage")?,
                )
            }

            // ─── Acoustic locate: detections → TDOA fixes → tracks / contacts per slot ───
            StageConfig::AcousticLocate { config: al } => {
                info!(
                    index = i,
                    slot = %al.slot,
                    lateness = %al.lateness,
                    sound_speed_ms = al.sound_speed_ms,
                    min_sensors = al.min_sensors,
                    outputs = ?al.outputs,
                    "Stage factory: AcousticLocateStage"
                );
                Box::new(
                    stages::acoustic_locate::AcousticLocateStage::new(al)
                        .context("building acoustic_locate stage")?,
                )
            }

            // ─── Anomaly score: per-key baselines → score + reason columns ───
            StageConfig::AnomalyScore { config: ac } => {
                info!(
                    index = i,
                    key = ?ac.key,
                    metrics = ?ac.metrics.iter().map(|m| m.column.as_str()).collect::<Vec<_>>(),
                    emit = ?ac.emit,
                    "Stage factory: AnomalyScoreStage"
                );
                Box::new(stages::anomaly_score::AnomalyScoreStage::new(ac).context("building anomaly_score stage")?)
            }

            // ─── Track behaviour: position reports → alerts ───
            StageConfig::TrackBehaviour { config: tb } => {
                info!(
                    index = i,
                    entity = %tb.entity,
                    zones = ?tb.zones.iter().map(|z| z.path.as_str()).collect::<Vec<_>>(),
                    "Stage factory: TrackBehaviourStage"
                );
                Box::new(stages::track_behaviour::TrackBehaviourStage::new(tb).context("building track_behaviour stage")?)
            }

            // ─── Custom stage: dispatched to an overlay-registered factory ───
            StageConfig::Custom { type_name, config } => {
                let factory = crate::engine::stage::custom_stage_factory(type_name)
                    .ok_or_else(|| anyhow::anyhow!(
                        "no registered factory for custom stage type '{}' — \
                         call register_stage_factory(\"{}\", ...) at startup \
                         before loading the pipeline config",
                        type_name, type_name
                    ))?;
                info!(index = i, stage_type = %type_name, "Stage factory: custom (registry)");
                factory(config, deps)
                    .with_context(|| format!("building custom stage '{}'", type_name))?
            }
        };

        // Read error policy from stage config (defaulting to Skip)
        let error_policy = ErrorPolicy::default();
        stage_pairs.push((stage, error_policy));
    }

    let executor = StageChainExecutor::new(stage_pairs);
    info!(
        stages = executor.len(),
        names = ?executor.stage_names(),
        "Stage chain executor built from config"
    );

    Ok(BuiltExecutor { executor, window_build_info, shared_slot_state, shared_direct_state })
}

/// Validate a `table_join` config at startup, so typos fail on boot rather
/// than on the first batch of live data.
fn validate_table_join(cfg: &StageConfig) -> anyhow::Result<()> {
    let StageConfig::TableJoin {
        sources,
        key,
        target_table,
        ..
    } = cfg
    else {
        return Ok(());
    };

    if sources.len() < 2 {
        anyhow::bail!(
            "table_join: 'sources' needs at least two tables to join, got {}",
            sources.len()
        );
    }

    let mut seen = std::collections::HashSet::new();
    for s in sources {
        if !seen.insert(s) {
            anyhow::bail!("table_join: duplicate source table '{}'", s);
        }
    }

    if key.is_empty() {
        anyhow::bail!("table_join: 'key' must name at least one column");
    }

    if sources.contains(target_table) {
        anyhow::bail!(
            "table_join: 'target_table: {}' collides with a source table name — \
             pick a distinct name for the joined output",
            target_table
        );
    }

    Ok(())
}

/// Build an `EnrichStage` that reads a named state table. The `on` pairs'
/// `right` fields must be the table key, in order; `select` (default: every
/// non-key column) must name table columns.
fn enrich_from_state_table(
    name: &str,
    cfg: &crate::config::pipeline::JoinConfig,
    tables: &crate::state::table::StateTableRegistry,
) -> Result<(stages::enrich::EnrichStage, String)> {
    let who = format!("enrich (state_table `{}`)", name);
    let bq: Vec<&str> = [
        ("project", cfg.project.is_some()),
        ("dataset", cfg.dataset.is_some()),
        ("table", cfg.table.is_some()),
        ("query", cfg.query.is_some()),
        ("key", cfg.key.is_some()),
        ("refresh_interval", cfg.refresh_interval.is_some()),
    ]
    .into_iter()
    .filter(|(_, set)| *set)
    .map(|(f, _)| f)
    .collect();
    if !bq.is_empty() {
        anyhow::bail!("{}: remove {:?}; the table's own config says where its rows come from", who, bq);
    }
    let t = tables.reader(name, &who)?;
    let right: Vec<&String> = cfg.on.iter().map(|p| &p.right).collect();
    if right != t.key.iter().collect::<Vec<_>>() {
        anyhow::bail!("{}: `on` right fields {:?} must be the table key {:?}, in order", who, right, t.key);
    }
    let select = if cfg.select.is_empty() { t.columns.clone() } else { cfg.select.clone() };
    if let Some(bad) = select.iter().find(|c| !t.columns.contains(c)) {
        anyhow::bail!("{}: `select` names `{}`, which is not a column (columns: {:?})", who, bad, t.columns);
    }
    let selected = t.all_columns().iter().map(|c| select.contains(c)).collect();
    let stage = stages::enrich::EnrichStage {
        alias: cfg.alias.clone().unwrap_or_else(|| name.to_string()),
        lookup_table: Arc::clone(t.lookup_table().with_context(|| who.clone())?),
        join_key_columns: cfg.on.iter().map(|p| p.left.clone()).collect(),
        key_separator: crate::state::table::KEY_SEPARATOR.to_string(),
        selected: Some(selected),
    };
    Ok((stage, name.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use crate::config::pipeline::*;
    use crate::engine::stage::{StageBatch, StageContext};
    use std::collections::HashMap;

    fn test_ctx() -> StageContext {
        StageContext {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: HashMap::new(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
        }
    }

    fn state_table_pipeline(stages: &str) -> (PipelineConfig, ExecutorDependencies) {
        let cfg: PipelineConfig = serde_yaml::from_str(&format!(
            r#"
name: t
version: 1
source: {{ type: kafka, env: DEV, topic_id: a, topic_name: a, consumer_group: g }}
auth: {{ username_env: U, password_secret: S }}
state_tables:
  - name: sites
    key: [site]
    columns: [region, pop]
  - name: dim
    key: [site]
    columns: [region]
    refresh: {{ source: bigquery, project: p, query: q }}
  - name: graph
    key: [site]
    columns: [region]
    storage: arrow
    column_types: {{ site: string, region: string }}
stages:
{stages}
output: {{ format: none }}
"#
        ))
        .unwrap();
        let deps = ExecutorDependencies {
            gcs_writer: None,
            bq_writer_pool: None,
            lookup_tables: HashMap::new(),
            temporal_lookup_tables: HashMap::new(),
            partition_count: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
            ff3_cipher: None,
            lag_maps: HashMap::new(),
            state_tables: Arc::new(crate::state::table::StateTableRegistry::build(&cfg.state_tables).unwrap()),
        };
        (cfg, deps)
    }

    fn build_err(stages: &str) -> String {
        let (cfg, deps) = state_table_pipeline(stages);
        build_executor(&cfg.resolve_stages(), &cfg, &deps).err().map(|e| format!("{:#}", e)).unwrap()
    }

    fn sites_batch(sites: Vec<&str>, regions: Vec<Option<&str>>, pops: Vec<Option<i64>>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("site_id", DataType::Utf8, true),
                Field::new("region", DataType::Utf8, true),
                Field::new("pop", DataType::Int64, true),
            ])),
            vec![
                Arc::new(StringArray::from(sites)),
                Arc::new(StringArray::from(regions)),
                Arc::new(Int64Array::from(pops)),
            ],
        )
        .unwrap()
    }

    /// direct_state_update writes typed rows into the table; enrich reads them
    /// back with only the selected columns.
    #[tokio::test]
    async fn direct_state_update_writes_and_enrich_reads_a_state_table() {
        let (cfg, deps) = state_table_pipeline(
            r#"
  - type: direct_state_update
    state_table: sites
    key: [site_id]
    updates:
      - source_tag: snap
        state_fields: [{ field: region, output: region }, { field: pop, output: pop }]
  - type: enrich
    state_table: sites
    on: [{ left: site_id, right: site }]
    select: [pop]
"#,
        );
        let built = build_executor(&cfg.resolve_stages(), &cfg, &deps).unwrap();
        let writer = built.executor.stages_named("direct_state_update")[0];
        writer
            .seed_state("snap", "t", &sites_batch(vec!["s1", "s2"], vec![Some("west"), None], vec![Some(10), Some(20)]))
            .await
            .unwrap();
        assert!(built.shared_direct_state.is_empty(), "the legacy map is not used");

        let input = sites_batch(vec!["s2", "s9"], vec![None, None], vec![None, None]).project(&[0]).unwrap();
        let out = built.executor.stages_named("enrich")[0]
            .process(StageBatch { table_name: None, batch: input, epoch: 0 }, &test_ctx())
            .await
            .unwrap();
        let b = &out[0].batch;
        let names: Vec<_> = b.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["site_id", "pop"]);
        let pop = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(pop.value(0), 20);
        assert!(arrow::array::Array::is_null(pop, 1), "a miss enriches to null");
    }

    /// Reading a state table gives the same output as the inline dimension path
    /// over the same rows.
    #[tokio::test]
    async fn enrich_from_a_state_table_matches_inline_enrich() {
        let (cfg, mut deps) = state_table_pipeline(
            r#"
  - type: enrich
    state_table: sites
    on: [{ left: site_id, right: site }]
  - type: enrich
    alias: inline
    project: p
    query: q
    key: { dimension_fields: [site], stream_fields: [site_id] }
    select: [region, pop]
"#,
        );
        let sites = deps.state_tables.writer("sites", "test").unwrap();
        sites
            .upsert_batch(&{
                let b = sites_batch(vec!["s1"], vec![Some("west")], vec![Some(10)]);
                let mut cols = b.columns().to_vec();
                cols[0] = Arc::new(StringArray::from(vec!["s1"]));
                RecordBatch::try_new(
                    Arc::new(Schema::new(vec![
                        Field::new("site", DataType::Utf8, true),
                        Field::new("region", DataType::Utf8, true),
                        Field::new("pop", DataType::Int64, true),
                    ])),
                    cols,
                )
                .unwrap()
            })
            .unwrap();
        let inline = Arc::new(crate::engine::join::LookupTable::new(
            vec!["region".into(), "pop".into()],
            vec![DataType::Utf8, DataType::Int64],
            3600,
        ));
        inline.set_column_types(vec![DataType::Utf8, DataType::Int64]);
        inline.replace_all(vec![(
            "s1".into(),
            vec![crate::engine::join::LookupValue::Utf8("west".into()), crate::engine::join::LookupValue::Int64(10)],
        )]);
        deps.lookup_tables.insert("inline".into(), inline);
        let built = build_executor(&cfg.resolve_stages(), &cfg, &deps).unwrap();
        let [from_table, from_inline] = built.executor.stages_named("enrich")[..] else { panic!() };
        let input = sites_batch(vec!["s1", "s2"], vec![None, None], vec![None, None]).project(&[0]).unwrap();
        let a = from_table.process(StageBatch { table_name: None, batch: input.clone(), epoch: 0 }, &test_ctx()).await.unwrap();
        let b = from_inline.process(StageBatch { table_name: None, batch: input, epoch: 0 }, &test_ctx()).await.unwrap();
        assert_eq!(a[0].batch, b[0].batch);
    }

    #[test]
    fn state_table_references_are_validated_at_build() {
        let e = build_err("  - { type: enrich, state_table: nope, on: [{ left: a, right: site }] }");
        assert!(e.contains("no state table named `nope`"), "{}", e);
        let e = build_err("  - { type: enrich, state_table: sites, project: p, on: [{ left: a, right: site }] }");
        assert!(e.contains("remove [\"project\"]"), "{}", e);
        let e = build_err("  - { type: enrich, state_table: sites, on: [{ left: a, right: region }] }");
        assert!(e.contains("must be the table key"), "{}", e);
        let e = build_err("  - { type: enrich, state_table: sites, on: [{ left: a, right: site }], select: [site] }");
        assert!(e.contains("not a column"), "{}", e);
        let dsu = |table: &str, out: &str| {
            format!("  - {{ type: direct_state_update, state_table: {table}, key: [site_id], updates: [{{ source_tag: x, state_fields: [{{ field: f, output: {out} }}] }}] }}")
        };
        let e = build_err(&dsu("dim", "region"));
        assert!(e.contains("filled by its `refresh:` block"), "{}", e);
        let e = build_err(&dsu("sites", "zzz"));
        assert!(e.contains("output `zzz` is not a column"), "{}", e);
    }

    #[test]
    fn arrow_state_tables_reject_enrich_and_direct_state_update() {
        let e = build_err("  - { type: enrich, state_table: graph, on: [{ left: a, right: site }] }");
        assert!(e.contains("storage: arrow"), "{}", e);
        let e = build_err("  - { type: direct_state_update, state_table: graph, key: [site_id], updates: [{ source_tag: x, state_fields: [{ field: f, output: region }] }] }");
        assert!(e.contains("storage: arrow"), "{}", e);
    }

    #[test]
    fn temporal_join_prefer_match_requires_nearest() {
        let build = |match_mode: &str| {
            let (cfg, mut deps) = state_table_pipeline(&format!(
                "  - {{ type: temporal_join, joins: [{{ alias: ndr, source: ndr, on: [{{ left: mac, right: macaddr }}], \
                 select: [carrier_id], left_ts_field: win_end, match_mode: {match_mode}, \
                 prefer_match: {{ left: bsid, right: carrier_id }} }}] }}"
            ));
            deps.temporal_lookup_tables.insert(
                "ndr".into(),
                Arc::new(crate::engine::temporal_join::TemporalLookupTable::new(
                    vec!["carrier_id".into()],
                    vec![DataType::Utf8],
                    900,
                    3600,
                )),
            );
            build_executor(&cfg.resolve_stages(), &cfg, &deps).map(|_| ())
        };
        build("nearest").unwrap();
        let e = format!("{:#}", build("at_or_before").unwrap_err());
        assert!(e.contains("temporal_join 'ndr': prefer_match requires match_mode: nearest"), "{}", e);
    }

    /// Load real pipeline config for tests (factory ignores it, but we need a valid parse).
    fn stub_config() -> PipelineConfig {
        let yaml = std::fs::read_to_string(
            concat!(env!("CARGO_MANIFEST_DIR"), "/pipelines/level1-statpush-mmlb-gke.yaml.template")
        ).expect("pipeline YAML not found — requires pipelines/ from rtdp-flexstream-pipelines checked out alongside flexhub");
        let parsed_yaml = yaml.replace("${SOURCE_PRIMARY_ENV}", "PROD")
                              .replace("${LOOPBACK_DEV_ENV}", "PROD");
        serde_yaml::from_str(&parsed_yaml).unwrap()
    }

    /// Build a batch that resembles a raw Avro decode output (msid, tags, data, record_ts).
    fn raw_avro_batch(num_rows: usize) -> RecordBatch {
        let msid_values: Vec<String> = (0..num_rows).map(|i| format!("msid-{}", i)).collect();
        let tags_values: Vec<String> = (0..num_rows)
            .map(|_| r#"{"bsid":"aa:bb:cc","satellite":"sat-1","realm":"test"}"#.to_string())
            .collect();
        let data_values: Vec<String> = (0..num_rows)
            .map(|_| r#"{"data":{"stats":{"rlQs":[{"cid":1,"cidType":1}],"flQs":[{"cid":2,"cidType":2}]}}}"#.to_string())
            .collect();
        let ts_values: Vec<i64> = (0..num_rows).map(|i| 1700000000 + i as i64).collect();

        let schema = Schema::new(vec![
            Field::new("msid", DataType::Utf8, false),
            Field::new("tags", DataType::Utf8, true),
            Field::new("data", DataType::Utf8, true),
            Field::new("record_ts", DataType::Int64, false),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(msid_values)),
                Arc::new(StringArray::from(tags_values)),
                Arc::new(StringArray::from(data_values)),
                Arc::new(Int64Array::from(ts_values)),
            ],
        )
        .unwrap()
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_build_executor_avro_decode_only() {
        let stages = vec![StageConfig::AvroDecode { avro_fields: vec![] }];
        let config = stub_config();
        let deps = ExecutorDependencies { gcs_writer: None, bq_writer_pool: None, lookup_tables: std::collections::HashMap::new(), temporal_lookup_tables: std::collections::HashMap::new(), partition_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)), ff3_cipher: None, lag_maps: std::collections::HashMap::new(), state_tables: Default::default() };
        let executor = build_executor(&stages, &config, &deps).unwrap().executor;
        assert_eq!(executor.len(), 1);
        assert_eq!(executor.stage_names(), vec!["avro_decode"]);
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_build_executor_map_extract() {
        let stages = vec![
            StageConfig::AvroDecode { avro_fields: vec![] },
            StageConfig::MapExtract {
                source: "tags".to_string(),
                null_sentinel: Some("none".to_string()),
                columns: vec![
                    MapColumnSpec {
                        key: "bsid".to_string(),
                        output: "bsid".to_string(),
                        field_type: "string".to_string(),
                        format: vec![],
                    },
                ],
                table: None,
            },
        ];
        let config = stub_config();
        let deps = ExecutorDependencies { gcs_writer: None, bq_writer_pool: None, lookup_tables: std::collections::HashMap::new(), temporal_lookup_tables: std::collections::HashMap::new(), partition_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)), ff3_cipher: None, lag_maps: std::collections::HashMap::new(), state_tables: Default::default() };
        let executor = build_executor(&stages, &config, &deps).unwrap().executor;
        assert_eq!(executor.len(), 2);
        assert_eq!(executor.stage_names(), vec!["avro_decode", "map_extract"]);
    }

    #[tokio::test]
    async fn test_map_extract_stage_produces_columns() {
        let plan = MapExtractPlan::compile(
            "tags",
            &[
                MapColumnSpec {
                    key: "bsid".to_string(),
                    output: "bsid".to_string(),
                    field_type: "string".to_string(),
                    format: vec![],
                },
                MapColumnSpec {
                    key: "satellite".to_string(),
                    output: "satellite".to_string(),
                    field_type: "string".to_string(),
                    format: vec![],
                },
            ],
            Some("none"),
        );

        let stage = stages::map_extract::MapExtractStage { plan, target_table: None };
        let batch = raw_avro_batch(3);
        let input = StageBatch::new(batch, 1700000000);
        let ctx = test_ctx();

        let outputs = stage.process(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1);

        let out = &outputs[0].batch;
        assert_eq!(out.num_rows(), 3);
        // Original 4 columns + 2 extracted = 6
        assert_eq!(out.num_columns(), 6);

        // Verify the extracted bsid column
        let bsid_col = out.column(4).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(bsid_col.value(0), "aa:bb:cc");

        // Verify the extracted satellite column
        let sat_col = out.column(5).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(sat_col.value(0), "sat-1");
    }

    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn test_executor_avro_decode_passthrough() {
        // Simple test: avro_decode is pass-through, data should flow through unchanged
        let stages = vec![StageConfig::AvroDecode { avro_fields: vec![] }];
        let config = stub_config();
        let deps = ExecutorDependencies { gcs_writer: None, bq_writer_pool: None, lookup_tables: std::collections::HashMap::new(), temporal_lookup_tables: std::collections::HashMap::new(), partition_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)), ff3_cipher: None, lag_maps: std::collections::HashMap::new(), state_tables: Default::default() };
        let executor = build_executor(&stages, &config, &deps).unwrap().executor;

        let batch = raw_avro_batch(5);
        let input = StageBatch::new(batch, 1700000000);
        let ctx = test_ctx();

        let outputs = executor.execute(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].num_rows(), 5);
        assert_eq!(outputs[0].batch.num_columns(), 4); // unchanged
    }

    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn test_executor_map_extract_appends_columns() {
        // avro_decode → map_extract should append extracted columns
        let stages = vec![
            StageConfig::AvroDecode { avro_fields: vec![] },
            StageConfig::MapExtract {
                source: "tags".to_string(),
                null_sentinel: Some("none".to_string()),
                columns: vec![
                    MapColumnSpec {
                        key: "bsid".to_string(),
                        output: "bsid".to_string(),
                        field_type: "string".to_string(),
                        format: vec![],
                    },
                    MapColumnSpec {
                        key: "realm".to_string(),
                        output: "realm".to_string(),
                        field_type: "string".to_string(),
                        format: vec![],
                    },
                ],
                table: None,
            },
        ];
        let config = stub_config();
        let deps = ExecutorDependencies { gcs_writer: None, bq_writer_pool: None, lookup_tables: std::collections::HashMap::new(), temporal_lookup_tables: std::collections::HashMap::new(), partition_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)), ff3_cipher: None, lag_maps: std::collections::HashMap::new(), state_tables: Default::default() };
        let executor = build_executor(&stages, &config, &deps).unwrap().executor;

        let batch = raw_avro_batch(3);
        let input = StageBatch::new(batch, 1700000000);
        let ctx = test_ctx();

        let outputs = executor.execute(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].num_rows(), 3);
        // 4 original + 2 extracted = 6
        assert_eq!(outputs[0].batch.num_columns(), 6);
    }

    // ─── LAG stage fan-out test: forked RLQS/FLQS schemas ───

    /// Build a minimal RLQS-like batch with latency bucket columns that FLQS lacks.
    fn rlqs_batch(rows: usize) -> RecordBatch {
        use arrow::array::{Int64Array, StringArray, Int32Array};
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("msid", DataType::Utf8, false),
            Field::new("cid", DataType::Int32, false),
            Field::new("cid_type", DataType::Int32, false),
            Field::new("raw_packets", DataType::Int64, false),
            Field::new("packets", DataType::Int64, false),
            Field::new("raw_bytes", DataType::Int64, false),
            Field::new("bytes_count", DataType::Int64, false),
            Field::new("acc_bytes", DataType::Int64, false),
            Field::new("packets_upto_100ms", DataType::Int32, false),
            Field::new("packets_upto_200ms", DataType::Int32, false),
            Field::new("packets_upto_500ms", DataType::Int32, false),
            Field::new("packets_upto_1000ms", DataType::Int32, false),
            Field::new("packets_upto_2000ms", DataType::Int32, false),
            Field::new("packets_upto_5000ms", DataType::Int32, false),
            Field::new("packets_over_5000ms", DataType::Int32, false),
            Field::new("record_ts", DataType::Int64, false),
        ]));

        let msids: Vec<&str> = (0..rows).map(|_| "ms001").collect();
        let cids: Vec<i32> = (0..rows).map(|i| i as i32).collect();
        let cid_types: Vec<i32> = (0..rows).map(|_| 1).collect();
        let i64_vals: Vec<i64> = (0..rows).map(|i| (i as i64 + 1) * 100).collect();
        let i32_vals: Vec<i32> = (0..rows).map(|i| (i as i32 + 1) * 10).collect();
        let ts_vals: Vec<i64> = (0..rows).map(|i| 1700000000 + i as i64).collect();

        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(msids)),
            Arc::new(Int32Array::from(cids)),
            Arc::new(Int32Array::from(cid_types)),
            Arc::new(Int64Array::from(i64_vals.clone())),  // raw_packets
            Arc::new(Int64Array::from(i64_vals.clone())),  // packets
            Arc::new(Int64Array::from(i64_vals.clone())),  // raw_bytes
            Arc::new(Int64Array::from(i64_vals.clone())),  // bytes_count
            Arc::new(Int64Array::from(i64_vals.clone())),  // acc_bytes
            Arc::new(Int32Array::from(i32_vals.clone())),  // packets_upto_100ms
            Arc::new(Int32Array::from(i32_vals.clone())),  // packets_upto_200ms
            Arc::new(Int32Array::from(i32_vals.clone())),  // packets_upto_500ms
            Arc::new(Int32Array::from(i32_vals.clone())),  // packets_upto_1000ms
            Arc::new(Int32Array::from(i32_vals.clone())),  // packets_upto_2000ms
            Arc::new(Int32Array::from(i32_vals.clone())),  // packets_upto_5000ms
            Arc::new(Int32Array::from(i32_vals)),          // packets_over_5000ms
            Arc::new(Int64Array::from(ts_vals)),           // record_ts
        ]).unwrap()
    }

    /// Build a minimal FLQS-like batch — LACKS latency bucket columns.
    fn flqs_batch(rows: usize) -> RecordBatch {
        use arrow::array::{Int64Array, StringArray, Int32Array};
        use arrow::datatypes::{DataType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("msid", DataType::Utf8, false),
            Field::new("cid", DataType::Int32, false),
            Field::new("cid_type", DataType::Int32, false),
            Field::new("raw_packets", DataType::Int64, false),
            Field::new("packets", DataType::Int64, false),
            Field::new("raw_bytes", DataType::Int64, false),
            Field::new("bytes_count", DataType::Int64, false),
            Field::new("acc_bytes", DataType::Int64, false),
            // NOTE: no packets_upto_* columns — this is the schema fork
            Field::new("record_ts", DataType::Int64, false),
        ]));

        let msids: Vec<&str> = (0..rows).map(|_| "ms002").collect();
        let cids: Vec<i32> = (0..rows).map(|i| i as i32).collect();
        let cid_types: Vec<i32> = (0..rows).map(|_| 1).collect();
        let i64_vals: Vec<i64> = (0..rows).map(|i| (i as i64 + 1) * 200).collect();
        let ts_vals: Vec<i64> = (0..rows).map(|i| 1700000000 + i as i64).collect();

        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(msids)),
            Arc::new(Int32Array::from(cids)),
            Arc::new(Int32Array::from(cid_types)),
            Arc::new(Int64Array::from(i64_vals.clone())),  // raw_packets
            Arc::new(Int64Array::from(i64_vals.clone())),  // packets
            Arc::new(Int64Array::from(i64_vals.clone())),  // raw_bytes
            Arc::new(Int64Array::from(i64_vals.clone())),  // bytes_count
            Arc::new(Int64Array::from(i64_vals)),          // acc_bytes
            Arc::new(Int64Array::from(ts_vals)),           // record_ts
        ]).unwrap()
    }

    /// Test: RLQS-scoped LAG stage receives both RLQS and FLQS batches.
    /// - RLQS batch → LAG applied (delta columns appended)
    /// - FLQS batch → passed through unchanged (different schema, no latency cols)
    #[tokio::test]
    async fn test_lag_stage_passthrough_non_matching_table() {
        use crate::engine::stages::lag::LagStage;

        let shared_map = Arc::new(dashmap::DashMap::new());
        let rlqs_lag_config_columns = vec![
            LagColumnSpec { source: "raw_packets".into(), output: "raw_packets_delta".into(), ..Default::default() },
            LagColumnSpec { source: "packets".into(), output: "packets_delta".into(), ..Default::default() },
            LagColumnSpec { source: "packets_upto_100ms".into(), output: "packets_upto_100ms_delta".into(), ..Default::default() },
        ];
        let lag_state = crate::transform::lag::LagState::new_shared(
            vec!["msid".into(), "cid".into()],
            rlqs_lag_config_columns,
            shared_map,
            true,
        );
        let rlqs_output_columns = vec!["raw_packets_delta".into(), "packets_delta".into(), "packets_upto_100ms_delta".into()];
        let rlqs_lag = LagStage {
            target_table: Some("rlq".into()),
            filter: None,
            null_matches: false,
            output_columns_set: rlqs_output_columns.iter().cloned().collect(),
            output_columns: rlqs_output_columns,
            lag_state: Arc::new(lag_state),
        };
        let ctx = test_ctx();

        // FLQS batch through RLQS-scoped LAG → should pass through unchanged
        let flqs_input = StageBatch::named("flq", flqs_batch(3), 1700000000);
        let flqs_cols_before = flqs_input.batch.num_columns();
        let outputs = rlqs_lag.process(flqs_input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1, "FLQS should produce exactly 1 output (passthrough)");
        assert_eq!(outputs[0].table_name.as_deref(), Some("flq"), "Table name must be preserved");
        assert_eq!(outputs[0].batch.num_columns(), flqs_cols_before, "FLQS columns unchanged (no delta cols appended)");

        // RLQS batch through RLQS-scoped LAG → should append delta columns
        let rlqs_input = StageBatch::named("rlq", rlqs_batch(3), 1700000000);
        let rlqs_cols_before = rlqs_input.batch.num_columns();
        let outputs = rlqs_lag.process(rlqs_input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1, "RLQS should produce exactly 1 output");
        assert_eq!(outputs[0].table_name.as_deref(), Some("rlq"), "Table name must be preserved");
        assert_eq!(
            outputs[0].batch.num_columns(),
            rlqs_cols_before + 3,  // 3 delta columns appended
            "RLQS should have 3 extra delta columns (raw_packets_delta, packets_delta, packets_upto_100ms_delta)"
        );
    }

    /// Test: Full executor chain with two LAG stages for different tables.
    /// Simulates: json_unnest fans out → rlqs_lag only processes rlqs → flqs_lag only processes flqs.
    #[tokio::test]
    async fn test_executor_forked_schemas_lag_routing() {
        use crate::engine::stage::{StageChainExecutor, ErrorPolicy};
        use crate::engine::stages::lag::LagStage;

        // Stage that simulates json_unnest: produces two batches with different schemas
        struct ForkStage;
        #[async_trait::async_trait]
        impl crate::engine::stage::Stage for ForkStage {
            async fn process(&self, _input: StageBatch, _ctx: &StageContext) -> anyhow::Result<Vec<StageBatch>> {
                Ok(vec![
                    StageBatch::named("rlq", rlqs_batch(2), 1700000000),
                    StageBatch::named("flq", flqs_batch(2), 1700000000),
                ])
            }
            fn name(&self) -> &str { "fork" }
        }

        // RLQS LAG: references packets_upto_100ms (only in rlqs schema)
        let rlqs_lag_state = crate::transform::lag::LagState::new_shared(
            vec!["msid".into(), "cid".into()],
            vec![
                LagColumnSpec { source: "raw_packets".into(), output: "raw_packets_delta".into(), ..Default::default() },
                LagColumnSpec { source: "packets_upto_100ms".into(), output: "pkt100_delta".into(), ..Default::default() },
            ],
            Arc::new(dashmap::DashMap::new()),
            true,
        );
        let rlqs_output_cols = vec!["raw_packets_delta".into(), "bytes_delta".into(), "pkt100_delta".into()];
        let rlqs_lag = LagStage {
            target_table: Some("rlq".into()),
            filter: None,
            null_matches: false,
            output_columns_set: rlqs_output_cols.iter().cloned().collect(),
            output_columns: rlqs_output_cols,
            lag_state: Arc::new(rlqs_lag_state),
        };

        // FLQS LAG: only uses common columns
        let flqs_lag_state = crate::transform::lag::LagState::new_shared(
            vec!["msid".into(), "cid".into()],
            vec![
                LagColumnSpec { source: "raw_packets".into(), output: "raw_packets_delta".into(), ..Default::default() },
                LagColumnSpec { source: "bytes_count".into(), output: "bytes_delta".into(), ..Default::default() },
            ],
            Arc::new(dashmap::DashMap::new()),
            true,
        );
        let flqs_output_cols = vec!["raw_packets_delta".into(), "bytes_delta".into()];
        let flqs_lag = LagStage {
            target_table: Some("flq".into()),
            filter: None,
            null_matches: false,
            output_columns_set: flqs_output_cols.iter().cloned().collect(),
            output_columns: flqs_output_cols,
            lag_state: Arc::new(flqs_lag_state),
        };

        let executor = StageChainExecutor::new(vec![
            (Box::new(ForkStage), ErrorPolicy::Skip),
            (Box::new(rlqs_lag), ErrorPolicy::Skip),
            (Box::new(flqs_lag), ErrorPolicy::Skip),
        ]);

        let input = StageBatch::new(rlqs_batch(1), 1700000000); // dummy input — ForkStage ignores it
        let ctx = test_ctx();
        let outputs = executor.execute(input, &ctx).await.unwrap();

        assert_eq!(outputs.len(), 2, "Should produce 2 output batches (rlqs + flqs)");

        // Find rlqs and flqs outputs
        let rlqs_out = outputs.iter().find(|b| b.table_name.as_deref() == Some("rlq")).unwrap();
        let flqs_out = outputs.iter().find(|b| b.table_name.as_deref() == Some("flq")).unwrap();

        // RLQS: 16 original + 2 delta columns = 18
        assert_eq!(rlqs_out.batch.num_columns(), 18,
            "RLQS should have 16 original + 2 LAG delta = 18 columns");
        assert_eq!(rlqs_out.num_rows(), 2);

        // FLQS: 9 original + 2 delta columns = 11
        assert_eq!(flqs_out.batch.num_columns(), 11,
            "FLQS should have 9 original + 2 LAG delta = 11 columns");
        assert_eq!(flqs_out.num_rows(), 2);

        // Verify delta column names are present
        let rlqs_schema = rlqs_out.batch.schema();
        let rlqs_fields: Vec<&str> = rlqs_schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(rlqs_fields.contains(&"raw_packets_delta"), "RLQS should have raw_packets_delta");
        assert!(rlqs_fields.contains(&"pkt100_delta"), "RLQS should have pkt100_delta (from packets_upto_100ms)");

        let flqs_schema = flqs_out.batch.schema();
        let flqs_fields: Vec<&str> = flqs_schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(flqs_fields.contains(&"raw_packets_delta"), "FLQS should have raw_packets_delta");
        assert!(flqs_fields.contains(&"bytes_delta"), "FLQS should have bytes_delta");
        // FLQS should NOT have the RLQS-only delta
        assert!(!flqs_fields.contains(&"pkt100_delta"), "FLQS must NOT have pkt100_delta (rlqs-only column)");
    }

    // ─── End-to-End statpush pipeline test ───

    /// Build a realistic statpush Avro batch with all fields needed by the full stage chain.
    ///
    /// Schema matches the raw Avro output from `avro_decoder::decode_batch`:
    /// - msid (string), statpushVersion (i32), protocolVersion (string)
    /// - timestamp (i64, epoch seconds)
    /// - data (JSON string containing $.data.stats.rlQs[] and $.data.stats.flQs[])
    /// - tags (JSON MAP<string,string> with device metadata keys)
    /// - metadata (string)
    fn statpush_avro_batch(num_rows: usize) -> RecordBatch {
        use arrow::array::{Int32Array, Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};

        let msid_values: Vec<String> = (0..num_rows)
            .map(|i| format!("00:11:22:33:44:{:02x}", i))
            .collect();
        let version_values: Vec<i32> = vec![4; num_rows];
        let proto_values: Vec<String> = vec!["2.0".into(); num_rows];
        let ts_values: Vec<i64> = (0..num_rows)
            .map(|i| 1700000000 + (i as i64 * 10)) // 10s interval
            .collect();
        let metadata_values: Vec<String> = vec!["{}".into(); num_rows];

        // Realistic tags MAP (JSON-encoded) with all keys referenced by map_extract
        let tags_values: Vec<String> = (0..num_rows)
            .map(|i| format!(
                r#"{{"an-id":"100","beam-id":"{}","bsid":"aa:bb:cc:dd:ee:ff","carrierd-id":"1","macd-id":"2","realm":"test.example.com","satellite":"SAT-3","satellite-id":"3","service-area-id":"42","smac-fqdn":"smac01.test.com","smac-name":"SMAC-01","terminal-type":"UT","vasn":"12345","vno-id":"VNO1","vwa-cluster-name":"cluster-west","vwa-node-name":"node-1","waveform":"DVB-S2X"}}"#,
                i + 1
            ))
            .collect();

        // Realistic data JSON with rlQs and flQs arrays
        // rlQs has latency bucket columns; flQs does not
        let data_values: Vec<String> = (0..num_rows)
            .map(|i| {
                let base = (i as i64 + 1) * 1000;
                format!(
                    r#"{{"data":{{"stats":{{"rlQs":[{{"cid":1,"cidType":1,"schedType":0,"maxRate":100.0,"isAccounted":true,"sdfId":0,"rxPdus":{},"rawPackets":{},"rawBytes":{},"txPackets":{},"txBytes":{},"dropPduFrags":0,"unfragmented_sdus":{},"sduFragments":0,"accBytes":{},"accPkts":{},"sfId":1,"latencyStats":{{"totalLatencyMs":{},"packetsUpTo100ms":{},"packetsUpTo200ms":{},"packetsUpTo500ms":{},"packetsUpTo1000ms":{},"packetsUpTo2000ms":0,"packetsUpTo5000ms":0,"packetsOver5000ms":0}},"isHotspotFlow":false}}],"flQs":[{{"cid":2,"cidType":1,"schedType":0,"maxRate":200.0,"isAccounted":true,"sdfId":0,"rxPdus":{},"rawPackets":{},"rawBytes":{},"rxPackets":{},"rxBytes":{},"dropPduFrags":0,"unfragmented_sdus":{},"sduFragments":0,"accBytes":{},"accPkts":{},"sfId":2,"isHotspotFlow":false}}]}}}}}}"#,
                    // rlQs values
                    base, base * 2, base * 1500, base * 2, base * 1500,
                    base, base * 1500, base * 2,
                    base / 10, base / 20, base / 30, base / 50, base / 100,
                    // flQs values
                    base / 2, base, base * 800, base, base * 800,
                    base / 2, base * 800, base,
                )
            })
            .collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("msid", DataType::Utf8, false),
            Field::new("statpushVersion", DataType::Int32, false),
            Field::new("protocolVersion", DataType::Utf8, false),
            Field::new("timestamp", DataType::Int64, false),
            Field::new("data", DataType::Utf8, true),
            Field::new("tags", DataType::Utf8, true),
            Field::new("metadata", DataType::Utf8, true),
        ]));

        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(msid_values)),
            Arc::new(Int32Array::from(version_values)),
            Arc::new(StringArray::from(proto_values)),
            Arc::new(Int64Array::from(ts_values)),
            Arc::new(StringArray::from(data_values)),
            Arc::new(StringArray::from(tags_values)),
            Arc::new(StringArray::from(metadata_values)),
        ]).unwrap()
    }

    /// End-to-end test: full statpush composable pipeline.
    ///
    /// Mocks realistic Avro source → builds executor from real YAML config →
    /// runs through all 8 stages → verifies RLQS and FLQS outputs with
    /// correct schemas, LAG deltas, and derived columns.
    #[cfg(feature = "integration-tests")]
    #[tokio::test]
    async fn test_e2e_statpush_full_pipeline() {
        // 1. Load real statpush config and build executor from YAML
        let config = stub_config();
        let stage_configs = &config.stages;
        let deps = ExecutorDependencies { gcs_writer: None, bq_writer_pool: None, lookup_tables: std::collections::HashMap::new(), temporal_lookup_tables: std::collections::HashMap::new(), partition_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)), ff3_cipher: None, lag_maps: std::collections::HashMap::new(), state_tables: Default::default() };
        let executor = build_executor(stage_configs, &config, &deps)
            .expect("build_executor should succeed for statpush config")
            .executor;

        assert_eq!(executor.len(), 8, "statpush pipeline should have 8 stages");
        assert_eq!(
            executor.stage_names(),
            vec!["avro_decode", "map_extract", "json_unnest", "lag", "lag", "lag", "lag", "derive"],
            "Stage names must match expected order"
        );

        // 2. Create a realistic statpush Avro batch (3 rows)
        let batch = statpush_avro_batch(3);
        assert_eq!(batch.num_columns(), 7, "Raw Avro batch should have 7 columns");
        assert_eq!(batch.num_rows(), 3);

        // 3. Run through the full executor
        let ctx = test_ctx();
        let input = StageBatch::new(batch, 1700000000);
        let outputs = executor.execute(input, &ctx).await
            .expect("Executor should succeed");

        // 4. Verify fan-out: should produce RLQS and FLQS sub-tables
        assert!(outputs.len() >= 2, "Should produce at least 2 output batches (rlqs + flqs), got {}", outputs.len());

        let rlqs_outputs: Vec<&StageBatch> = outputs.iter()
            .filter(|b| b.table_name.as_deref() == Some("rlq"))
            .collect();
        let flqs_outputs: Vec<&StageBatch> = outputs.iter()
            .filter(|b| b.table_name.as_deref() == Some("flq"))
            .collect();

        assert!(!rlqs_outputs.is_empty(), "Must have at least one RLQS output");
        assert!(!flqs_outputs.is_empty(), "Must have at least one FLQS output");

        let rlqs = rlqs_outputs[0];
        let flqs = flqs_outputs[0];

        // 5. Verify RLQS schema: should have broadcast + unnest + LAG delta + derive columns
        let rlqs_schema = rlqs.batch.schema();
        let rlqs_fields: Vec<&str> = rlqs_schema.fields().iter()
            .map(|f| f.name().as_str()).collect();

        // Broadcast columns — avro_decode renames raw Avro fields to canonical names
        assert!(rlqs_fields.contains(&"msid"), "RLQS missing broadcast column: msid");
        assert!(rlqs_fields.contains(&"record_ts"), "RLQS missing coerced broadcast column: record_ts (was 'timestamp')");

        // Heavyweight columns should be PRUNED by json_unnest (OOM prevention)
        assert!(!rlqs_fields.contains(&"data"), "RLQS must NOT contain raw 'data' JSON (~50KB/row)");
        assert!(!rlqs_fields.contains(&"tags"), "RLQS must NOT contain raw 'tags' MAP");
        assert!(!rlqs_fields.contains(&"metadata"), "RLQS must NOT contain raw 'metadata'");

        // MAP extract columns
        assert!(rlqs_fields.contains(&"beam_id"), "RLQS missing map_extract column: beam_id");
        assert!(rlqs_fields.contains(&"satellite"), "RLQS missing map_extract column: satellite");
        assert!(rlqs_fields.contains(&"bsid"), "RLQS missing map_extract column: bsid");

        // JSON unnest columns
        assert!(rlqs_fields.contains(&"cid"), "RLQS missing unnest column: cid");
        assert!(rlqs_fields.contains(&"raw_packets"), "RLQS missing unnest column: raw_packets");
        assert!(rlqs_fields.contains(&"packets_upto_100ms"), "RLQS missing unnest column: packets_upto_100ms");

        // Literal column from json_unnest
        assert!(rlqs_fields.contains(&"direction"), "RLQS missing literal column: direction");

        // LAG delta columns (only present after 2nd batch for same entity)
        assert!(rlqs_fields.contains(&"raw_packets_delta"), "RLQS missing LAG delta: raw_packets_delta");
        assert!(rlqs_fields.contains(&"delta_record_ts"), "RLQS missing LAG delta: delta_record_ts");
        assert!(rlqs_fields.contains(&"packets_upto_100ms_delta"), "RLQS missing LAG delta: packets_upto_100ms_delta");

        // Derived columns
        assert!(rlqs_fields.contains(&"ts_year"), "RLQS missing derived column: ts_year");
        assert!(rlqs_fields.contains(&"ts_hour"), "RLQS missing derived column: ts_hour");

        // 6. Verify FLQS schema: should NOT have latency bucket columns
        let flqs_schema = flqs.batch.schema();
        let flqs_fields: Vec<&str> = flqs_schema.fields().iter()
            .map(|f| f.name().as_str()).collect();

        // Broadcast + MAP extract
        assert!(flqs_fields.contains(&"msid"), "FLQS missing broadcast column: msid");
        assert!(flqs_fields.contains(&"record_ts"), "FLQS missing coerced broadcast column: record_ts");
        assert!(flqs_fields.contains(&"beam_id"), "FLQS missing map_extract column: beam_id");

        // FLQS also must NOT contain heavyweight pruned columns
        assert!(!flqs_fields.contains(&"data"), "FLQS must NOT contain raw 'data' JSON");
        assert!(!flqs_fields.contains(&"tags"), "FLQS must NOT contain raw 'tags' MAP");

        // JSON unnest columns
        assert!(flqs_fields.contains(&"cid"), "FLQS missing unnest column: cid");
        assert!(flqs_fields.contains(&"raw_packets"), "FLQS missing unnest column: raw_packets");

        // FLQS must NOT have RLQS-only latency columns
        assert!(!flqs_fields.contains(&"packets_upto_100ms"),
            "FLQS must NOT have RLQS-only column: packets_upto_100ms");

        // LAG delta columns
        assert!(flqs_fields.contains(&"raw_packets_delta"), "FLQS missing LAG delta: raw_packets_delta");
        assert!(flqs_fields.contains(&"delta_record_ts"), "FLQS missing LAG delta: delta_record_ts");
        // FLQS must NOT have RLQS-only LAG delta
        assert!(!flqs_fields.contains(&"packets_upto_100ms_delta"),
            "FLQS must NOT have RLQS-only LAG delta: packets_upto_100ms_delta");

        // Derived columns
        assert!(flqs_fields.contains(&"ts_year"), "FLQS missing derived column: ts_year");

        // 7. Verify row counts are non-zero
        assert!(rlqs.num_rows() > 0, "RLQS must have rows");
        assert!(flqs.num_rows() > 0, "FLQS must have rows");

        // 8. ── BQ Schema Validation ──
        // This catches "X is already defined in table_schema" errors before deploy.
        // BQ rejects proto schemas with duplicate field names.
        use std::collections::HashSet;
        use crate::sink::bq_writer::{
            schema_to_table_descriptor, build_proto_schema, encode_batch_to_proto_rows,
        };

        for (table_name, batch_ref) in &[("rlq", &rlqs), ("flq", &flqs)] {
            let schema = batch_ref.batch.schema();

            // 8a. Verify NO duplicate column names
            let mut seen = HashSet::new();
            let mut duplicates = Vec::new();
            for field in schema.fields() {
                if !seen.insert(field.name().clone()) {
                    duplicates.push(field.name().clone());
                }
            }
            assert!(
                duplicates.is_empty(),
                "BQ SCHEMA ERROR: {} has duplicate columns: {:?}\n  \
                 Full schema: {:?}\n  \
                 This would cause BQ 'already defined' proto rejection.",
                table_name,
                duplicates,
                schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
            );

            // 8b. Build BQ proto schema — verifies type mapping
            let table_descriptor = schema_to_table_descriptor(&schema);
            assert_eq!(
                table_descriptor.field_descriptors.len(),
                schema.fields().len(),
                "{}: BQ table descriptor field count mismatch",
                table_name
            );
            let proto_schema = build_proto_schema(&table_descriptor);
            let proto_desc = proto_schema.proto_descriptor
                .expect(&format!("{}: Proto descriptor must be present", table_name));
            assert_eq!(
                proto_desc.field.len(),
                schema.fields().len(),
                "{}: Proto field count must match Arrow schema",
                table_name
            );

            // 8c. Verify proto field names are unique (BQ-level uniqueness)
            let mut proto_names = HashSet::new();
            let mut proto_dupes = Vec::new();
            for f in &proto_desc.field {
                if let Some(ref name) = f.name {
                    if !proto_names.insert(name.clone()) {
                        proto_dupes.push(name.clone());
                    }
                }
            }
            assert!(
                proto_dupes.is_empty(),
                "BQ PROTO ERROR: {} has duplicate proto field names: {:?}",
                table_name, proto_dupes
            );

            // 8d. Encode at least one row to proto wire format
            let proto_rows = encode_batch_to_proto_rows(&batch_ref.batch, &table_descriptor, &[]);
            assert_eq!(proto_rows.len(), batch_ref.num_rows(),
                "{}: Proto row count must match batch row count", table_name);
            for (i, row) in proto_rows.iter().enumerate() {
                assert!(!row.is_empty(),
                    "{}: Proto row {} is empty — no fields encoded", table_name, i);
            }

            eprintln!("  BQ schema validation PASSED for {}: {} fields, {} proto rows",
                table_name, schema.fields().len(), proto_rows.len());
        }

        // 9. Print summary for debugging
        eprintln!("=== E2E statpush pipeline test PASSED ===");
        eprintln!("  RLQS: {} rows, {} columns", rlqs.num_rows(), rlqs.batch.num_columns());
        eprintln!("  FLQS: {} rows, {} columns", flqs.num_rows(), flqs.batch.num_columns());
        eprintln!("  RLQS fields: {:?}", rlqs_fields);
        eprintln!("  FLQS fields: {:?}", flqs_fields);
    }

    /// The `level1-smts-macd-metrics` shape: six named sub-tables flow down one
    /// chain. An `array_collect` collecting from `rl_sym_rate` must leave the
    /// other five completely untouched — they feed the rl_scheduler,
    /// fl_scheduler and mmlb_rl output topics.
    #[tokio::test]
    async fn array_collect_leaves_sibling_sub_tables_intact() {
        use crate::engine::stages::array_collect::*;
        use arrow::array::{ArrayRef, Int32Array, TimestampMillisecondArray};
        use arrow::datatypes::TimeUnit;
        use dashmap::DashMap;

        fn sub_table(name: &str, extra: (&str, ArrayRef)) -> StageBatch {
            let schema = Arc::new(Schema::new(vec![
                Field::new("bsid", DataType::Utf8, true),
                Field::new(
                    "record_ts",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    true,
                ),
                Field::new(extra.0, extra.1.data_type().clone(), true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["bs-a", "bs-a"])),
                    Arc::new(TimestampMillisecondArray::from(vec![10i64, 10])),
                    extra.1,
                ],
            )
            .unwrap();
            StageBatch::named(name, batch, 0)
        }

        let inputs = vec![
            sub_table(
                "rl",
                (
                    "total_rl_bytes_granted",
                    Arc::new(Int64Array::from(vec![1i64, 2])),
                ),
            ),
            sub_table(
                "fl",
                ("fl_pct_scheduled", Arc::new(Int32Array::from(vec![3, 4]))),
            ),
            sub_table(
                "stats",
                ("rl_burst_count", Arc::new(Int64Array::from(vec![5i64, 6]))),
            ),
            sub_table(
                "term_type",
                ("term_type_id", Arc::new(Int32Array::from(vec![7, 8]))),
            ),
            sub_table(
                "fl_code_pt",
                (
                    "fl_mod_code_pt",
                    Arc::new(StringArray::from(vec!["m", "n"])),
                ),
            ),
            sub_table(
                "rl_sym_rate",
                (
                    "rl_symbol_rate",
                    Arc::new(StringArray::from(vec!["r1", "r2"])),
                ),
            ),
        ];

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into(), "record_ts".into()],
            // Present in every sub-table via the json_unnest parent broadcast.
            carry_columns: vec![],
            specs: vec![CollectSpec {
                source: "rl_symbol_rate".into(),
                output: "rl_symbol_rates".into(),
                elem_type: CollectType::Str,
            }],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let ctx = test_ctx();
        for input in inputs {
            let name = input.table_name.clone().unwrap();
            let original_rows = input.batch.num_rows();
            let original_schema = input.batch.schema();

            let out = stage
                .process(input, &ctx)
                .await
                .unwrap_or_else(|e| panic!("sub-table {name} errored: {e:#}"));

            assert_eq!(out.len(), 1, "{name}: exactly one output batch");

            if name == "rl_sym_rate" {
                assert_eq!(out[0].batch.num_rows(), 1, "collapsed to one row per key");
                assert!(out[0].batch.schema().index_of("rl_symbol_rates").is_ok());
            } else {
                assert_eq!(
                    out[0].batch.num_rows(),
                    original_rows,
                    "{name}: must pass through with all rows"
                );
                assert_eq!(
                    out[0].batch.schema(),
                    original_schema,
                    "{name}: must pass through with an unchanged schema"
                );
                assert_eq!(out[0].table_name.as_deref(), Some(name.as_str()));
            }
        }
    }

    /// The specific landmine: a carry column that exists in only one sub-table
    /// must not take the other five down.
    #[tokio::test]
    async fn sibling_specific_carry_column_does_not_kill_other_tables() {
        use crate::engine::stages::array_collect::*;
        use arrow::array::TimestampMillisecondArray;
        use arrow::datatypes::TimeUnit;
        use dashmap::DashMap;

        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new(
                "record_ts",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
            Field::new("total_rl_bytes_granted", DataType::Int64, true),
        ]));
        let rl = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["bs-a"])),
                Arc::new(TimestampMillisecondArray::from(vec![10i64])),
                Arc::new(Int64Array::from(vec![1i64])),
            ],
        )
        .unwrap();

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into(), "record_ts".into()],
            // Lives only in the `rl` sub-table.
            carry_columns: vec!["total_rl_bytes_granted".into()],
            specs: vec![CollectSpec {
                source: "rl_symbol_rate".into(),
                output: "rl_symbol_rates".into(),
                elem_type: CollectType::Str,
            }],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: None,
            state: Arc::new(DashMap::new()),
        };

        let out = stage
            .process(StageBatch::named("rl", rl, 0), &test_ctx())
            .await
            .expect("the rl sub-table must survive");
        assert_eq!(out[0].batch.num_rows(), 1);
        assert_eq!(out[0].table_name.as_deref(), Some("rl"));
    }

    /// The explicit `table:` guard. Without it, an array_collect whose key and
    /// source columns happen to exist in a sibling table would collapse that
    /// sibling too. With it, only the named table is touched.
    #[tokio::test]
    async fn array_collect_table_guard_skips_non_matching_tables() {
        use crate::engine::stages::array_collect::*;
        use dashmap::DashMap;

        fn two_row(name: &str) -> StageBatch {
            let schema = Arc::new(Schema::new(vec![
                Field::new("bsid", DataType::Utf8, true),
                Field::new("rl_symbol_rate", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["bs-a", "bs-a"])),
                    Arc::new(StringArray::from(vec!["r1", "r2"])),
                ],
            )
            .unwrap();
            StageBatch::named(name, batch, 0)
        }

        let stage = ArrayCollectStage {
            mode: CollectMode::Batch,
            key_columns: vec!["bsid".into()],
            carry_columns: vec![],
            specs: vec![CollectSpec {
                source: "rl_symbol_rate".into(),
                output: "rl_symbol_rates".into(),
                elem_type: CollectType::Str,
            }],
            shape: CollectShape::Columns,
            output: None,
            emit_on: None,
            window_ms: 0,
            timestamp_field: None,
            max_items: None,
            state_ttl: 600,
            table: Some("rl_sym_rate_agg".into()),
            state: Arc::new(DashMap::new()),
        };
        let ctx = test_ctx();

        // The named table collapses.
        let out = stage
            .process(two_row("rl_sym_rate_agg"), &ctx)
            .await
            .unwrap();
        assert_eq!(out[0].batch.num_rows(), 1);
        assert!(out[0].batch.schema().index_of("rl_symbol_rates").is_ok());

        // A sibling with the identical schema does NOT — this is the live
        // rl_sym_rate output, which must stay one row per symbol rate.
        let out = stage.process(two_row("rl_sym_rate"), &ctx).await.unwrap();
        assert_eq!(out[0].batch.num_rows(), 2, "sibling must not be collapsed");
        assert!(out[0].batch.schema().index_of("rl_symbol_rates").is_err());
        assert_eq!(out[0].table_name.as_deref(), Some("rl_sym_rate"));
    }

    #[test]
    fn table_join_rejects_fewer_than_two_sources() {
        let cfg = StageConfig::TableJoin {
            sources: vec!["rl".into()],
            key: vec!["bsid".into()],
            target_table: "combined".into(),
            passthrough: true,
            state_ttl: 600,
        };
        let err = validate_table_join(&cfg).unwrap_err();
        assert!(format!("{err:#}").contains("at least two"));
    }

    #[test]
    fn table_join_rejects_empty_key() {
        let cfg = StageConfig::TableJoin {
            sources: vec!["rl".into(), "fl".into()],
            key: vec![],
            target_table: "combined".into(),
            passthrough: true,
            state_ttl: 600,
        };
        let err = validate_table_join(&cfg).unwrap_err();
        assert!(format!("{err:#}").contains("key"));
    }

    #[test]
    fn table_join_rejects_duplicate_sources() {
        let cfg = StageConfig::TableJoin {
            sources: vec!["rl".into(), "rl".into()],
            key: vec!["bsid".into()],
            target_table: "combined".into(),
            passthrough: true,
            state_ttl: 600,
        };
        let err = validate_table_join(&cfg).unwrap_err();
        assert!(format!("{err:#}").contains("duplicate"));
    }

    #[test]
    fn table_join_rejects_target_colliding_with_a_source() {
        let cfg = StageConfig::TableJoin {
            sources: vec!["rl".into(), "fl".into()],
            key: vec!["bsid".into()],
            target_table: "rl".into(),
            passthrough: true,
            state_ttl: 600,
        };
        let err = validate_table_join(&cfg).unwrap_err();
        assert!(format!("{err:#}").contains("target_table"));
    }

    /// The `level1-smts-macd-metrics` shape end to end: three sub-tables in,
    /// one combined row out, and every source still flowing to its own sink.
    #[tokio::test]
    async fn macd_shaped_join_emits_one_row_and_preserves_sources() {
        use crate::engine::stages::table_join::TableJoinStage;
        use arrow::array::{ArrayRef, ListBuilder, StringBuilder};
        use dashmap::DashMap;

        let s = TableJoinStage {
            sources: vec!["rl".into(), "fl".into(), "rl_sym_rate".into()],
            key_columns: vec!["bsid".into(), "record_ts".into()],
            target_table: "combined".into(),
            passthrough: true,
            state_ttl: 600,
            state: Arc::new(DashMap::new()),
        };
        let ctx = test_ctx();

        fn sub(table: &str, extra: Vec<(&str, ArrayRef)>) -> StageBatch {
            let mut cols: Vec<(&str, ArrayRef)> = vec![
                ("bsid", Arc::new(StringArray::from(vec!["bs-a"])) as ArrayRef),
                (
                    "record_ts",
                    Arc::new(Int64Array::from(vec![10i64])) as ArrayRef,
                ),
            ];
            cols.extend(extra);
            let schema = Arc::new(Schema::new(
                cols.iter()
                    .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                    .collect::<Vec<_>>(),
            ));
            let batch =
                RecordBatch::try_new(schema, cols.into_iter().map(|(_, a)| a).collect()).unwrap();
            StageBatch::named(table, batch, 0)
        }

        let mut lb = ListBuilder::new(StringBuilder::new());
        lb.values().append_value("r1");
        lb.values().append_value("r2");
        lb.append(true);
        let rates: ArrayRef = Arc::new(lb.finish());

        let batches = vec![
            sub(
                "rl",
                vec![(
                    "total_rl_bytes_granted",
                    Arc::new(Int64Array::from(vec![100i64])) as ArrayRef,
                )],
            ),
            sub(
                "fl",
                vec![(
                    "fl_pct_scheduled",
                    Arc::new(Int64Array::from(vec![55i64])) as ArrayRef,
                )],
            ),
            sub("rl_sym_rate", vec![("rl_symbol_rates", rates)]),
        ];

        let mut all_out = Vec::new();
        for b in batches {
            all_out.extend(s.process(b, &ctx).await.unwrap());
        }

        // Every source still flows to its own sink.
        for t in ["rl", "fl", "rl_sym_rate"] {
            assert!(
                all_out.iter().any(|b| b.table_name.as_deref() == Some(t)),
                "source table {t} must still be emitted"
            );
        }

        // And exactly one combined row appears.
        let combined: Vec<_> = all_out
            .iter()
            .filter(|b| b.table_name.as_deref() == Some("combined"))
            .collect();
        assert_eq!(combined.len(), 1);
        assert_eq!(combined[0].batch.num_rows(), 1);

        let names: Vec<String> = combined[0]
            .batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(
            names,
            vec![
                "bsid",
                "record_ts",
                "total_rl_bytes_granted",
                "fl_pct_scheduled",
                "rl_symbol_rates"
            ]
        );
    }
}
