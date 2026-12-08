//! Composable pipeline stage architecture.
//!
//! Replaces the hardcoded L1/L2 branching with a generic stage chain.
//! Each stage implements the `Stage` trait, taking `StageBatch` in and
//! producing `Vec<StageBatch>` out. The `StageChainExecutor` runs stages
//! sequentially, fanning out on multi-output stages.

use anyhow::Result;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, warn};

use crate::engine::merge::MergeCollector;
use crate::sink::bq_writer::BqWindowCollector;
use crate::config::pipeline::{
    AggregationSpec, DeriveConfig, JoinConfig, LagConfig, PostAggExpression, TemporalJoinConfig,
    TypeCastSpec, WindowConfig,
};
use crate::metrics::prometheus::FlexStreamMetrics;
use crate::transform::lag::LagEntry;

// ─── StageBatch ───

/// A batch flowing through the stage chain, with optional table routing.
///
/// Most stages produce a single unnamed batch (`table_name: None`).
/// Fan-out stages (e.g., json_unnest) produce multiple named batches.
/// Downstream stages can filter by `table_name` to process only specific sub-tables.
#[derive(Debug, Clone)]
pub struct StageBatch {
    /// Table name for routing. `None` = default stream.
    /// Set by fan-out stages like json_unnest.
    pub table_name: Option<String>,
    /// The Arrow RecordBatch payload.
    pub batch: RecordBatch,
    /// Epoch timestamp for this batch (used by LAG, window assignment).
    pub epoch: i64,
}

impl StageBatch {
    /// Create a new unnamed batch.
    pub fn new(batch: RecordBatch, epoch: i64) -> Self {
        Self {
            table_name: None,
            batch,
            epoch,
        }
    }

    /// Create a named batch (from fan-out stages).
    pub fn named(name: impl Into<String>, batch: RecordBatch, epoch: i64) -> Self {
        Self {
            table_name: Some(name.into()),
            batch,
            epoch,
        }
    }

    /// Number of rows in the batch.
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }
}

// ─── LoopbackMap type ───
pub type LoopbackMap = std::collections::HashMap<
    String,
    Vec<(std::sync::Arc<crate::sink::kafka_producer::ManagedProducer>, Option<crate::engine::stages::lag::CompiledFilter>)>,
>;

// ─── StageContext ───

/// Shared context available to all stages in the chain.
///
/// Contains references to stateful resources (LAG maps, lookup tables,
/// window stores) and pipeline-wide configuration. Created once at
/// pipeline startup and shared across all partition tasks.
#[derive(Clone)]
pub struct StageContext {
    /// Prometheus metrics.
    pub metrics: Arc<FlexStreamMetrics>,
    /// Avro schema (for decode stage).
    pub avro_schema: Option<Arc<apache_avro::Schema>>,
    /// Arrow schema (target schema after decode).
    pub arrow_schema: Option<Arc<Schema>>,
    /// Per-LAG-config shared state maps.
    /// Key: lag config index, Value: shared DashMap for entity tracking.
    pub lag_states: Vec<Arc<DashMap<String, LagEntry>>>,
    /// Lookup tables for stream/dimension JOINs.
    /// Key: join alias, Value: lookup table.
    pub lookup_tables: HashMap<String, Arc<crate::engine::join::LookupTable>>,
    /// Current partition ID.
    pub partition: i32,
    /// Handle for submitting batches to the merge collector (for single-file shards).
    pub merge_collector: Option<MergeCollector>,
    /// Global access to Kafka loopback producers.
    /// Multiple loopbacks per table are supported (e.g., RL scheduler + MMLB from same table).
    /// Each entry: (producer, optional compiled filter).
    pub loopback_map: Arc<LoopbackMap>,
    /// Low-latency BQ write channel for `on_window_flush` (L2) pipelines.
    /// The AggregateStage background ticker submits window batches here immediately
    /// on window close — same timing as loopback, before the shard-merge cycle.
    pub bq_window_collector: Option<BqWindowCollector>,
}

impl StageContext {
    /// Minimal StageContext for unit tests — no BQ, no merge collector, no
    /// loopbacks. Intended for unit-testing [`Stage`] implementations,
    /// including custom stages defined in overlay crates.
    pub fn test_default() -> Self {
        Self {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: std::collections::HashMap::new(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
        }
    }
}

// ─── Stage Trait ───

/// A composable pipeline stage.
///
/// Each stage processes one `StageBatch` and produces zero or more output
/// batches. Most stages produce exactly one output. Fan-out stages
/// (json_unnest) produce multiple. Accumulating stages (window_assign)
/// may produce zero outputs during accumulation and flush later.
#[async_trait]
pub trait Stage: Send + Sync {
    /// Process a single input batch and produce zero or more output batches.
    async fn process(
        &self,
        input: StageBatch,
        ctx: &StageContext,
    ) -> Result<Vec<StageBatch>>;

    /// Human-readable name for logging and metrics.
    fn name(&self) -> &str;

    /// Optional initialization (e.g., BQ dimension table load).
    /// Called once before the first batch.
    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        Ok(())
    }

    /// Accept or reject `state_bootstrap` loads for `role` targeting this stage.
    ///
    /// Called at startup for every load, before anything is fetched. Stateless
    /// stages keep the default, so a misplaced `target:` fails fast.
    fn check_state_seed(&self, _role: &str) -> Result<()> {
        anyhow::bail!("stage `{}` has no state that `state_bootstrap` can seed", self.name())
    }

    /// Load one `state_bootstrap` snapshot table into in-memory state.
    ///
    /// Called once per table, in YAML order, before `init()` and the first batch.
    /// Must not emit anything: the rows are history, not new events.
    async fn seed_state(&self, role: &str, _table: &str, _batch: &RecordBatch) -> Result<()> {
        self.check_state_seed(role)
    }

    /// Drop buffered state that is too far behind the pipeline watermark.
    ///
    /// The executor calls this down the chain every 60s with `flushed_epoch` set
    /// to the *minimum* event-time watermark across partitions, so a lagging
    /// partition never causes early eviction. It is a watermark, not a deadline:
    /// each stage subtracts its own `state_ttl` from it, and a non-positive TTL
    /// means retain everything.
    ///
    /// The hook returns `()` and so cannot emit batches — whatever it drops is
    /// dropped, not flushed. Log what you discard.
    fn evict_state(&self, _flushed_epoch: i64) {}
}

// ─── Custom Stage Registry ───
//
// Open core ships a fixed set of builtin stages (the `StageConfig` variants).
// To let an overlay/plugin binary add its own stages *without editing open
// core*, a binary can register a factory under a `type:` name at startup. A
// `type:` value in the pipeline YAML that matches a registered name is routed
// to that factory (see `config::pipeline::deserialize_stages` and
// `stage_factory::build_executor`) instead of the builtin set.
//
// This mirrors the topology-hydrator registry in flexlog: no compile-time
// feature flag and no dependency from open core onto the overlay crate.

/// Factory for a custom stage. Receives the raw stage YAML mapping (`config`)
/// and the shared executor dependencies (`deps`), and returns a boxed `Stage`.
pub type StageFactoryFn = fn(
    config: &serde_yaml::Value,
    deps: &crate::engine::stage_factory::ExecutorDependencies,
) -> Result<Box<dyn Stage>>;

static STAGE_REGISTRY: std::sync::OnceLock<
    std::sync::RwLock<HashMap<String, StageFactoryFn>>,
> = std::sync::OnceLock::new();

fn stage_registry() -> &'static std::sync::RwLock<HashMap<String, StageFactoryFn>> {
    STAGE_REGISTRY.get_or_init(|| std::sync::RwLock::new(HashMap::new()))
}

/// Register a custom stage factory under `type_name`.
///
/// Overlay binaries call this at startup, **before** loading the pipeline
/// config, so the config parser recognizes the custom `type:` value. Re-
/// registering the same name overwrites the previous factory.
pub fn register_stage_factory(type_name: impl Into<String>, factory: StageFactoryFn) {
    stage_registry()
        .write()
        .expect("stage registry poisoned")
        .insert(type_name.into(), factory);
}

/// Whether a custom stage factory is registered under `type_name`.
pub fn is_custom_stage(type_name: &str) -> bool {
    stage_registry()
        .read()
        .expect("stage registry poisoned")
        .contains_key(type_name)
}

/// Look up a registered custom stage factory by `type_name`.
pub fn custom_stage_factory(type_name: &str) -> Option<StageFactoryFn> {
    stage_registry()
        .read()
        .expect("stage registry poisoned")
        .get(type_name)
        .copied()
}

// ─── ErrorPolicy ───

/// Per-stage error handling policy.
///
/// Controls what happens when a stage fails to process a batch.
/// Configured per-stage in YAML via `on_error:`.
#[derive(Debug, Clone, Copy, serde::Deserialize, serde::Serialize, Default, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorPolicy {
    /// Drop the batch and continue (default). Logs a warning.
    /// Use for non-critical stages where data loss is acceptable.
    #[default]
    Skip,
    /// Retry up to N times with exponential backoff, then skip.
    /// Use for transient failures (e.g., BQ enrichment timeout).
    Retry {
        #[serde(default = "default_retries")]
        max_retries: u32,
    },
    /// Halt the pipeline on failure. Use for critical stages
    /// where data integrity must be guaranteed.
    Halt,
}

fn default_retries() -> u32 { 3 }

impl ErrorPolicy {
    pub fn label(&self) -> &str {
        match self {
            Self::Skip => "skip",
            Self::Retry { .. } => "retry",
            Self::Halt => "halt",
        }
    }
}

// ─── StageChainExecutor ───

/// A stage along with its metadata for instrumented execution.
struct InstrumentedStage {
    stage: Box<dyn Stage>,
    /// Stage position in the chain (for metrics label).
    index: String,
    /// Error handling policy.
    error_policy: ErrorPolicy,
}

/// Executes an ordered chain of stages sequentially.
///
/// Features:
/// - **Per-stage metrics**: each stage emits `stage_duration_seconds`, `stage_rows_in`, `stage_rows_out`
/// - **Independent error handling**: each stage has its own `ErrorPolicy` (skip/retry/halt)
/// - **Sub-table routing**: fan-out stages produce named batches; downstream stages
///   process ALL sub-tables, each flowing through the full remainder of the chain
/// - **Hot-reloadable**: stage chain can be rebuilt from updated YAML without restart
pub struct StageChainExecutor {
    stages: Vec<InstrumentedStage>,
}

impl StageChainExecutor {
    /// Create a new executor from an ordered list of stages with error policies.
    pub fn new(stages: Vec<(Box<dyn Stage>, ErrorPolicy)>) -> Self {
        let instrumented: Vec<InstrumentedStage> = stages
            .into_iter()
            .enumerate()
            .map(|(i, (stage, error_policy))| {
                debug!(stage = stage.name(), index = i, error_policy = ?error_policy, "Stage registered");
                InstrumentedStage {
                    stage,
                    index: i.to_string(),
                    error_policy,
                }
            })
            .collect();
        let names: Vec<&str> = instrumented.iter().map(|s| s.stage.name()).collect();
        debug!(stages = ?names, count = instrumented.len(), "Stage chain built");
        Self { stages: instrumented }
    }

    /// Stages whose `name()` equals `name`, in chain order.
    pub fn stages_named(&self, name: &str) -> Vec<&dyn Stage> {
        self.stages.iter().filter(|s| s.stage.name() == name).map(|s| s.stage.as_ref()).collect()
    }

    /// Initialize all stages (called once at startup).
    pub async fn init(&self, ctx: &StageContext) -> Result<()> {
        for s in &self.stages {
            s.stage.init(ctx).await?;
        }
        Ok(())
    }

    /// Propagate state eviction down the execution chain
    pub fn evict_state(&self, flushed_epoch: i64) {
        for s in &self.stages {
            s.stage.evict_state(flushed_epoch);
        }
    }

    /// Execute the full stage chain on one input batch.
    ///
    /// Per-stage instrumentation:
    /// - `flexstream_stage_duration_seconds{stage_type, stage_index}` — latency histogram
    /// - `flexstream_stage_rows_in_total{stage_type, stage_index}` — input row counter
    /// - `flexstream_stage_rows_out_total{stage_type, stage_index}` — output row counter
    /// - `flexstream_stage_errors_total{stage_type, error_policy}` — error counter
    ///
    /// Sub-table routing: when a stage produces multiple named batches (fan-out),
    /// ALL downstream stages process each sub-table independently. Each sub-table
    /// flows through the full remainder of the chain.
    pub async fn execute(
        &self,
        input: StageBatch,
        ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let mut batches = vec![input];

        for instrumented in &self.stages {
            if batches.is_empty() {
                break;
            }

            let stage = &instrumented.stage;
            let stage_name = stage.name();
            let stage_index = &instrumented.index;

            let mut next_batches = Vec::new();
            for batch in batches {
                let input_rows = batch.num_rows();
                let input_table = batch.table_name.clone();

                // Record input rows
                ctx.metrics.stage_rows_in
                    .with_label_values(&[stage_name, stage_index])
                    .inc_by(input_rows as u64);

                // Instrument stage execution
                let start = Instant::now();
                let result = stage.process(batch, ctx).await;
                let elapsed = start.elapsed();

                // Record duration
                ctx.metrics.stage_duration_seconds
                    .with_label_values(&[stage_name, stage_index])
                    .observe(elapsed.as_secs_f64());

                match result {
                    Ok(outputs) => {
                        let output_rows: usize = outputs.iter().map(|b| b.num_rows()).sum();
                        let output_count = outputs.len();

                        // Record output rows
                        ctx.metrics.stage_rows_out
                            .with_label_values(&[stage_name, stage_index])
                            .inc_by(output_rows as u64);

                        debug!(
                            stage = stage_name,
                            index = %stage_index,
                            input_table = ?input_table,
                            input_rows,
                            output_count,
                            output_rows,
                            elapsed_us = elapsed.as_micros() as u64,
                            "Stage executed"
                        );
                        next_batches.extend(outputs);
                    }
                    Err(e) => {
                        // Record error with policy label
                        ctx.metrics.stage_errors_total
                            .with_label_values(&[stage_name, instrumented.error_policy.label()])
                            .inc();

                        match instrumented.error_policy {
                            ErrorPolicy::Skip => {
                                warn!(
                                    stage = stage_name,
                                    index = %stage_index,
                                    input_table = ?input_table,
                                    error = %e,
                                    "Stage failed — skipping batch (on_error: skip)"
                                );
                                // Batch is dropped, pipeline continues
                            }
                            ErrorPolicy::Retry { max_retries } => {
                                warn!(
                                    stage = stage_name,
                                    index = %stage_index,
                                    max_retries,
                                    error = %e,
                                    "Stage failed — retry not yet implemented, skipping"
                                );
                                // TODO: implement retry with exponential backoff
                            }
                            ErrorPolicy::Halt => {
                                error!(
                                    stage = stage_name,
                                    index = %stage_index,
                                    input_table = ?input_table,
                                    error = %e,
                                    "Stage failed — halting pipeline (on_error: halt)"
                                );
                                return Err(e.context(format!(
                                    "Stage '{}' (index {}) failed with halt policy",
                                    stage_name, stage_index
                                )));
                            }
                        }
                    }
                }
            }
            batches = next_batches;
        }

        Ok(batches)
    }

    /// Number of stages in the chain.
    pub fn len(&self) -> usize {
        self.stages.len()
    }

    /// Stage names for logging.
    pub fn stage_names(&self) -> Vec<&str> {
        self.stages.iter().map(|s| s.stage.name()).collect()
    }
}

// ─── ConfigWatcher (Hot Reload) ───

/// Watches a pipeline YAML file for changes and signals the executor to rebuild.
///
/// On file change:
/// 1. Re-parse the YAML
/// 2. Resolve stages via `resolve_stages()`
/// 3. Send the new `Vec<StageConfig>` through a channel
/// 4. The pipeline orchestrator rebuilds the `StageChainExecutor`
///
/// This enables hot-reloading stage chains without restarting the Kafka consumer.
pub struct ConfigWatcher {
    config_path: String,
    /// Sender for reloaded stage configs.
    tx: tokio::sync::watch::Sender<Vec<StageConfig>>,
}

impl ConfigWatcher {
    /// Create a new config watcher.
    ///
    /// Returns the watcher and a receiver that the pipeline orchestrator
    /// polls for updated stage configs.
    pub fn new(
        config_path: String,
        initial_stages: Vec<StageConfig>,
    ) -> (Self, tokio::sync::watch::Receiver<Vec<StageConfig>>) {
        let (tx, rx) = tokio::sync::watch::channel(initial_stages);
        (Self { config_path, tx }, rx)
    }

    /// Spawn the file watcher task.
    ///
    /// Polls the config file every `poll_interval` for changes (by mtime).
    /// On change, re-parses and sends the new stages through the watch channel.
    pub fn spawn(self, poll_interval: std::time::Duration) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut last_modified = std::fs::metadata(&self.config_path)
                .and_then(|m| m.modified())
                .ok();

            loop {
                tokio::time::sleep(poll_interval).await;

                let current_modified = std::fs::metadata(&self.config_path)
                    .and_then(|m| m.modified())
                    .ok();

                if current_modified != last_modified {
                    last_modified = current_modified;
                    match crate::config::pipeline::PipelineConfig::from_file(&self.config_path) {
                        Ok(config) => {
                            let stages = config.resolve_stages();
                            let names: Vec<&str> = stages.iter().map(|s| s.type_name()).collect();
                            warn!(
                                stages = ?names,
                                count = stages.len(),
                                "Config changed — hot-reloading stage chain"
                            );
                            let _ = self.tx.send(stages);
                        }
                        Err(e) => {
                            error!(
                                path = %self.config_path,
                                error = %e,
                                "Config reload failed — keeping current stages"
                            );
                        }
                    }
                }
            }
        })
    }
}

// ─── FanOutTargetConfig ───

/// One target in a `fan_out` stage — a named output table with an independent
/// filter predicate and optional column projection.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct FanOutTargetConfig {
    /// Output table name — matched by `output.bq_sink.tables:`.
    pub name: String,
    /// SQL-style filter predicate (same syntax as `row_filter`).
    /// When absent, ALL rows are emitted to this target.
    #[serde(default)]
    pub filter: Option<String>,
    /// Optional column allowlist for projection.
    /// When empty, all columns are emitted.
    #[serde(default)]
    pub columns: Vec<String>,
}

// ─── StageConfig ───

/// Declarative stage configuration parsed from YAML.
///
/// Each variant corresponds to a stage type. The `stages:` array in
/// the pipeline YAML is deserialized into `Vec<StageConfig>`.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StageConfig {
    /// Avro decode — converts raw Kafka payloads to RecordBatch.
    /// `avro_fields` specifies which Avro columns to extract as broadcast columns.
    AvroDecode {
        #[serde(default)]
        avro_fields: Vec<crate::config::pipeline::FieldMapping>,
    },

    /// MAP<STRING,STRING> extraction.
    MapExtract {
        source: String,
        #[serde(default)]
        null_sentinel: Option<String>,
        columns: Vec<crate::config::pipeline::MapColumnSpec>,
        /// Optional: only process batches with this `table_name`.
        /// Non-matching batches pass through unchanged.
        /// Used for per-table schema extraction after `route_by_field`.
        #[serde(default)]
        table: Option<String>,
    },

    /// JSON array unnest — fan-out stage.
    JsonUnnest {
        unnests: Vec<crate::config::pipeline::JsonUnnestConfig>,
    },

    /// Single-pass JSON extraction into scalar, nested `StructArray`, and
    /// `ListArray<StructArray>` columns (1 input row → 1 output row).
    JsonToStruct {
        #[serde(default)]
        target_table: Option<String>,
        #[serde(default)]
        rename_table: Option<String>,
        source_field: String,
        #[serde(default)]
        drop_source: bool,
        columns: Vec<crate::engine::stages::json_to_struct::JsonFieldSpec>,
    },

    /// Route records into named sub-tables based on a string field value.
    ///
    /// Each unique value in `field` produces a separate `StageBatch` with
    /// `table_name` set to that value. Downstream stages (map_extract, lag,
    /// derive) and the BQ sink route by `table_name`.
    RouteByField {
        /// Column to partition on (must be Utf8 / StringArray).
        field: String,
        /// Optional whitelist. Empty = route all unique values.
        /// When set, only listed values are emitted; others go to `fallback`
        /// or are dropped.
        #[serde(default)]
        known_values: Vec<String>,
        /// Optional catch-all table name for values not in `known_values`.
        /// If absent, unknown values are dropped silently.
        #[serde(default)]
        fallback: Option<String>,
        /// Optional table name for an additional un-split copy.
        #[serde(default)]
        also_emit_unified: Option<String>,
        /// Optional table guard; None = apply to all batches (backward-compatible default).
        #[serde(default)]
        target_table: Option<String>,
    },

    /// Predicate-based fan-out — emits each input record to EVERY target whose
    /// filter matches (true parallel fan-out, not first-match routing).
    ///
    /// Unlike `route_by_field`, a single record can appear in multiple output
    /// batches simultaneously. Each target has an independent filter expression
    /// and optional column projection.
    ///
    /// This is the canonical stage for multi-table BQ sinks where different
    /// filtered subsets of the same stream must land in separate BQ tables
    /// without round-tripping through Kafka loopback consumers.
    FanOut {
        targets: Vec<FanOutTargetConfig>,
    },

    /// Per-key stateful LAG delta computation.
    Lag {
        #[serde(flatten)]
        config: LagConfig,
    },

    /// String column transforms (lowercase, strip_colons, etc).
    ColumnTransform {
        transforms: Vec<crate::config::pipeline::ColumnTransform>,
    },

    /// Arithmetic/IF-ELSE expression evaluation.
    /// Used for both pre-aggregation and post-aggregation expressions.
    Expression {
        #[serde(default)]
        target_table: Option<String>,
        columns: Vec<PostAggExpression>,
    },

    /// Dimension enrichment JOIN: a BQ lookup, or a named state table (`state_table:`).
    Enrich {
        /// Read this named state table instead of loading from BigQuery.
        #[serde(default)]
        state_table: Option<String>,
        #[serde(flatten)]
        config: JoinConfig,
    },

    /// Window assignment — accumulates batches into window store.
    /// Returns empty output during accumulation.
    /// Optional `target_table`: only batches matching this table name are aggregated;
    /// non-matching batches bypass the store and are forwarded through the downstream
    /// executor unchanged (used when pre-aggregated data is merged back after flush).
    WindowAssign {
        window: WindowConfig,
        #[serde(default)]
        aggregations: Vec<AggregationSpec>,
        #[serde(default)]
        target_table: Option<String>,
    },

    /// Window flush — yields flushed window batches.
    /// Triggered by timer, not by incoming data.
    WindowFlush,

    /// Stream or dimension JOIN (post-aggregation).
    Join {
        joins: Vec<JoinConfig>,
    },

    /// Derived columns (arithmetic expressions on output).
    Derive {
        #[serde(default)]
        target_table: Option<String>,
        columns: Vec<DeriveConfig>,
    },

    /// Melt (unpivot) — converts wide rows into narrow metric rows.
    /// Each value column becomes one output row: { timestamp, metric, value, tags }.
    /// Returns both the original input batch (for GCS) and a new named metrics batch (for loopback).
    Melt {
        /// Only process batches with this table name (None = all tables).
        input_table: Option<String>,
        /// Table name assigned to the output metrics batch.
        output_table: String,
        /// Arrow column used as the `timestamp` field (i64 unix seconds).
        timestamp_column: String,
        /// Columns serialised into the `tags` JSON map string.
        #[serde(default)]
        tag_columns: Vec<String>,
        /// Value columns to melt — each produces one metric row per input row.
        value_columns: Vec<crate::config::pipeline::MeltValueColumn>,
    },

    /// H3 spatial index enrichment — derives H3 cell IDs from lat/lon columns.
    /// Appends one output string column per configured resolution level.
    H3Enrich {
        /// Name of the latitude column (float64 or float32).
        lat_column: String,
        /// Name of the longitude column (float64 or float32).
        lon_column: String,
        /// H3 resolution levels to compute.
        levels: Vec<crate::engine::stages::h3_enrich::H3LevelSpec>,
    },

    /// Avro schema translation — converts JSON string column to pre-serialized
    /// Avro datum bytes using the sink schema. Handles int→Fixed, named type refs, etc.
    AvroTranslate {
        source_column: String,
        sink_schema_path: String,
    },

    /// Log Bloom filter — tokenize message column and generate per-batch Bloom filter.
    LogBloom {
        #[serde(default = "default_message_column")]
        source_column: String,
        #[serde(default = "default_fp_rate")]
        false_positive_rate: f64,
    },

    /// Log embedding — generate semantic embedding vectors for log messages.
    LogEmbed {
        #[serde(default = "default_embed_model")]
        model: String,
        #[serde(default = "default_severity_filter")]
        severity_filter: String,
        #[serde(default = "default_embed_batch_size")]
        batch_size: usize,
    },

    /// Log anomaly detection — z-score based anomaly detection on message rates.
    LogAnomaly {
        #[serde(default = "default_baseline_window")]
        baseline_window: String,
        #[serde(default = "default_z_score")]
        threshold_z_score: f64,
        #[serde(default)]
        group_by: Vec<String>,
    },

    /// Log alert — threshold-based alerting with webhook delivery.
    LogAlert {
        rules: Vec<crate::engine::stages::log_alert::AlertRuleConfig>,
    },

    // /// Hive-Mind: ML→AI Bayesian-Grounded Causal Clustering via flex-rca + Vertex AI Gemini.
    // AiCausalClustering {
    //     /// Minimum distinct zones required to emit a fault group (default 2)
    //     #[serde(default = "default_min_zones")]
    //     min_zones: usize,
    //     /// Centroid similarity threshold for ongoing-incident detection (default 0.80)
    //     #[serde(default = "default_ongoing_threshold")]
    //     ongoing_threshold: f32,
    //     #[serde(default = "default_gemini_model")]
    //     gemini_model: String,
    //     /// How long (seconds) a global incident stays in the cooldown cache (default 900)
    //     #[serde(default = "default_cooldown_window_secs")]
    //     cooldown_window_secs: i64,
    //     #[serde(default = "default_llm_temperature")]
    //     llm_temperature: f32,
    //     #[serde(default = "default_llm_max_output_tokens")]
    //     llm_max_output_tokens: i32,
    //     /// GCS URI for the CMDB topology YAML (default: gs://my-bucket/topology.yaml)
    //     #[serde(default = "default_topology_uri")]
    //     topology_uri: String,
    //     /// Bayesian spatio-temporal correlation tuning (all fields have defaults)
    //     #[serde(default)]
    //     bayesian: BayesianYamlConfig,
    // },

    /// Hive-Mind: Dual-channel dispatch — Slack Block Kit + PagerDuty Events API v2.
    WebhookDispatch {
        /// Minimum hosts affected across cluster to escalate to PagerDuty (default 5)
        #[serde(default = "default_min_hosts_for_pagerduty")]
        min_hosts_for_pagerduty: i64,
        /// Cooldown in seconds before triggering another payload for the same incident
        #[serde(default = "default_webhook_cooldown_seconds")]
        cooldown_seconds: u64,
    },

    /// Row filter — drops rows that don't match a predicate.
    RowFilter {
        filter: String,
        /// Optional table guard; None = apply to all batches (backward-compatible default).
        #[serde(default)]
        target_table: Option<String>,
    },

    /// Conditional column — appends bool or string columns based on if/else equality rules.
    ConditionalColumn {
        rules: Vec<crate::engine::stages::conditional_column::ConditionalRule>,
    },

    /// Project struct fields out of an Arrow List<Struct> column into parallel List<scalar> columns.
    ArrayProject {
        source: String,
        fields: Vec<crate::engine::stages::array_project::ArrayProjectField>,
    },

    /// Enrich each element of a `List<Int32>` column by looking up a BQ-loaded HashMap.
    ArrayEnrich {
        #[serde(flatten)]
        config: crate::engine::stages::array_enrich::ArrayEnrichConfig,
    },

    /// Stateful pivot — per-entity carry-forward metric combining.
    /// Replaces Flink IntervalJoin for statpush sources.
    StatefulPivot {
        /// Composite key columns for entity identity
        key: Vec<String>,
        /// Emit mode: "complete" emits when all pivot columns received (no timing).
        /// "window" uses emit_window-based timing (legacy Flink IntervalJoin behavior).
        /// Default: "window" for backward compatibility.
        #[serde(default = "default_emit_mode")]
        emit_mode: String,
        /// Flag column that triggers output emission with carry-forward.
        /// Required for "window" mode; ignored in "complete" mode.
        #[serde(default)]
        emit_on: Option<String>,
        /// Columns whose non-zero values are stored and carried forward
        pivot_columns: Vec<String>,
        /// Flag columns (1:1 with pivot_columns) indicating which metric a row carries.
        /// Required for "complete" mode where metric values can legitimately be 0.
        /// In the EAV pivot pattern, these are the `is_*` flag columns (Float64 1.0/0.0).
        /// In "window" mode (optional): when set, a row whose flag is non-zero updates that
        /// pivot column's state even when the value is 0 (NULL values are still skipped).
        /// Unset → legacy window behaviour: only non-zero values update state, so a real 0
        /// (e.g. an idle counter delta) is treated as absent and the previous value is carried.
        #[serde(default)]
        pivot_flags: Vec<String>,
        /// Flag columns that trigger passthrough emission (no carry-forward)
        #[serde(default)]
        passthrough_flags: Vec<String>,
        /// Timestamp column for dedup (suppresses duplicate emits for same entity+ts)
        #[serde(default)]
        dedup_ts_column: Option<String>,
        /// Key columns for dedup (if different from state key).
        /// Use when the state key is coarser than the dedup key
        /// (e.g., state on [carrierd_id, smacd_id] but dedup on [carrierd_id, smacd_id, an_id]).
        #[serde(default)]
        dedup_key_columns: Option<Vec<String>>,
        /// "Current" tolerance for companion metrics, in `dedup_ts_column` units
        /// (default 0 = emit immediately). NOT a wait time: buffers the emit trigger until
        /// all pivot columns have timestamps within ±emit_window of the trigger's record_ts
        /// (Flink IntervalJoin ±N). If it exceeds the reading interval, the previous
        /// reading counts as current and stale values are emitted. See `pending_timeout_ms`.
        #[serde(default)]
        emit_window: Option<i64>,
        /// Optional asymmetric window (window mode, requires emit_window > 0), in
        /// `dedup_ts_column` units: a companion counts as current when
        /// `trigger_ts - emit_window_before <= companion_ts <= trigger_ts + emit_window_after`
        /// (Flink IntervalJoin `between(-before, +after)`). Each side defaults to emit_window,
        /// so leaving both unset keeps the symmetric ±emit_window behaviour.
        #[serde(default)]
        emit_window_before: Option<i64>,
        #[serde(default)]
        emit_window_after: Option<i64>,
        /// Column containing a non-null timestamp (ms epoch) for companion (non-trigger) rows.
        /// Used instead of dedup_ts_column for tracking when pivot state was last updated.
        /// Required when dedup_ts_column is null for companion rows (e.g., decoder record_ts).
        #[serde(default)]
        companion_ts_column: Option<String>,
        /// Max age in milliseconds for pivot state to be considered fresh on emit.
        /// When set, pivot values whose companion_ts is older than pivot_max_age ms relative
        /// to the trigger row's companion_ts are zeroed out on emit (Flink tumble semantics).
        #[serde(default)]
        pivot_max_age: Option<i64>,
        /// Max time in milliseconds a buffered trigger waits for companions (only when
        /// emit_window > 0) before it is emitted with carried-forward values. Measured on
        /// the batch epoch, normalised to ms for both second- and ms-epoch sources.
        /// Unset → legacy 50 epoch units (50 s on second epochs, only 50 ms on Kafka).
        #[serde(default)]
        pending_timeout_ms: Option<i64>,
        /// Max buffered triggers per key; the oldest is force-emitted when exceeded.
        /// Unset → unbounded.
        #[serde(default)]
        max_pending_per_key: Option<usize>,
        /// State TTL in seconds (default 60)
        #[serde(default = "default_pivot_state_ttl")]
        state_ttl: i64,
    },

    /// Array collect — build `ListArray` columns by collecting scalar values from
    /// records sharing a composite key, emitting once per batch (batch mode), on a
    /// trigger column (trigger mode), at a window boundary (tumbling), or per-record
    /// over a rolling window (sliding).
    ArrayCollect {
        /// Collection mode: "batch", "trigger", "tumbling", or "sliding".
        mode: String,
        /// Composite key columns for entity identity.
        key: Vec<String>,
        /// Optional: only process batches with this `table_name`. Non-matching
        /// batches pass through unchanged. Recommended in `json_unnest`
        /// pipelines to make the intended sub-table explicit, since one stage
        /// otherwise sees every sub-table in the chain.
        #[serde(default)]
        table: Option<String>,
        /// Scalar columns carried straight through to the output, one value per
        /// emitted row (last value seen for that key wins).
        #[serde(default)]
        carry: Vec<String>,
        /// Columns to collect into `ListArray`s (source → output, with element type).
        collect: Vec<crate::engine::stages::array_collect::ArrayCollectSpec>,
        /// Output shape: "columns" (default, one list column per collect entry) or
        /// "struct" (one `List<Struct<..>>` column named by `output`). Written to
        /// BigQuery as `ARRAY<STRUCT<..>>`, and to GCS/MFB as one shredded `list_*`
        /// column per struct member (see `shard_v3_types::StructGroup`).
        #[serde(default)]
        shape: Option<String>,
        /// Name of the single output column under `shape: struct`.
        #[serde(default)]
        output: Option<String>,
        /// Trigger column (mode = trigger): emit when this column is non-null/non-zero.
        #[serde(default)]
        emit_on: Option<String>,
        /// Window size (e.g. "300s", "5m") — required for tumbling and sliding.
        #[serde(default)]
        window_size: Option<String>,
        /// Timestamp column (ms epoch) for window/eviction math — required for sliding.
        #[serde(default)]
        timestamp_field: Option<String>,
        /// Optional cap on array length per key (drops oldest when exceeded).
        #[serde(default)]
        max_items: Option<usize>,
        /// Idle-key state TTL in seconds (default 600).
        #[serde(default = "default_collect_state_ttl")]
        state_ttl: i64,
    },

    /// Regional incident flatten — Flattens statistical_profile and stringifies nested arrays
    RegionalIncidentFlatten,

    /// KV array extraction — parse JSON array of {field_name, field_value} objects
    /// into typed Arrow columns with optional encrypted value forwarding.
    KvArrayExtract {
        source_field: String,
        #[serde(default = "default_name_key")]
        name_key: String,
        #[serde(default = "default_value_key")]
        value_key: String,
        #[serde(default)]
        encrypted_value_key: Option<String>,
        #[serde(default)]
        emit_encrypted_columns: bool,
        #[serde(default)]
        drop_source: bool,
        columns: Vec<crate::config::pipeline::KvArrayColumnSpec>,
        #[serde(default)]
        target_table: Option<String>,
    },

    /// Column selection / projection — prune batch to a subset of columns.
    ColumnSelect {
        #[serde(default)]
        target_table: Option<String>,
        columns: Vec<String>,
        #[serde(default)]
        error_on_missing: bool,
    },

    /// Vstat deep-unnest — single-level JSON array unnest using the vstat flattener.
    /// Chain three of these to unnest devices → results → DSCP.
    /// Uses inverted path convention: `$`-prefixed paths navigate from the array element;
    /// unprefixed paths navigate from the document root (for root-level scalars).
    VstatUnnest {
        source_field: String,
        array_path: String,
        columns: Vec<crate::config::pipeline::JsonColumnSpec>,
        #[serde(default)]
        drop_columns: Vec<String>,
        /// Optional post-unnest computed columns: simple col-op-col arithmetic.
        /// Example: `{ output: ts_start, lhs: ts_end, op: "-", rhs: total_seconds }`
        #[serde(default)]
        compute: Vec<crate::config::pipeline::VstatComputeSpec>,
    },

    /// Array Pad — extends List array to minimum length by appending pad values.
    ArrayPad {
        source_field: String,
        output_field: String,
        /// Target length: either a literal integer or name of an Int32/Int64 column.
        target_length: crate::config::pipeline::ArrayPadTarget,
        pad_value: String,
        #[serde(default)]
        drop_source: bool,
    },

    /// Array Enrich (lookup) — lookup each element in List<Utf8> array against a BQ dimension table.
    ArrayEnrichLookup {
        source_field: String,
        output_field: String,
        #[serde(flatten)]
        config: JoinConfig,
        /// Column transforms to apply before lookup (e.g., replace(_, -))
        #[serde(default)]
        transforms: Vec<String>,
        #[serde(default)]
        drop_source: bool,
    },

    /// Array Aggregate — calculates aggregate (avg, sum, min, max, count) on List array.
    ArrayAggregate {
        source_field: String,
        output_field: String,
        operation: String,
        #[serde(default)]
        drop_source: bool,
    },

    /// Array Extract Field — extracts a specific field from List<Struct> into List<primitive>.
    /// Handles ARRAY<RECORD> from Avro (JSON array of objects) and extracts one field.
    ArrayExtractField {
        source_field: String,
        extract_field: String,
        output_field: String,
        target_type: String,
        #[serde(default)]
        drop_source: bool,
    },

    /// Array Filter — filters elements in JSON array columns based on field conditions.
    /// Takes JSON string columns containing arrays of records and outputs filtered arrays.
    ArrayFilter {
        filters: Vec<crate::config::pipeline::ArrayFilterSpec>,
    },

    /// Array Transform — applies mathematical expression to each array element.
    /// Takes List<numeric> and produces List<Float64> with transformed values.
    ArrayTransform {
        source_field: String,
        output_field: String,
        expr: String,
        #[serde(default)]
        drop_source: bool,
    },

    /// Map to Array — extracts values from JSON object (Avro MAP) into List<Utf8> array.
    MapToArray {
        source_field: String,
        output_field: String,
        #[serde(default)]
        value_only: bool,
        #[serde(default)]
        drop_source: bool,
    },

    /// Table Merge — merges multiple named tables into a single output table.
    TableMerge {
        source_tables: Vec<String>,
        target_table: String,
    },

    /// Horizontal join across named sub-tables produced by `json_unnest`.
    /// Emits one row per composite key once every source has contributed.
    /// Requires 1:1 sources — collapse any 1:N sub-table with `array_collect`
    /// first.
    ///
    /// Distinct from `TableMerge`, which is a vertical relabel-and-union and
    /// does not combine columns.
    TableJoin {
        /// Source table names, in output column order. All are required.
        sources: Vec<String>,
        /// Composite key columns. Must exist in every source.
        key: Vec<String>,
        /// Table name stamped on the joined output batch.
        target_table: String,
        /// Re-emit each source batch unchanged so existing sinks keep working.
        #[serde(default = "default_true")]
        passthrough: bool,
        /// Idle-key state TTL in seconds (default 600).
        #[serde(default = "default_join_state_ttl")]
        state_ttl: i64,
    },

    /// Temporal JOIN — aligns each main-batch row to the reference record nearest its
    /// timestamp (or the latest at-or-before it, per `match_mode`) within
    /// max_lag_secs. Backed by TemporalLookupTable (history per key).
    TemporalJoin {
        joins: Vec<TemporalJoinConfig>,
    },

    /// Linear Interpolate — distributes bytes/counts across time buckets.
    LinearInterpolate {
        #[serde(default)]
        target_table: Option<String>,
        interval: u64,
        key: Vec<String>,
        time_field: String,
        delta_field: String,
        delta_default: i64,
        delta_max: i64,
        distribute_columns: Vec<crate::config::pipeline::DistributeColumnSpec>,
        replicate_columns: Vec<String>,
    },

    /// Slot Window State Update — mini-window aggregation with timeout.
    SlotWindowStateUpdate {
        #[serde(default)]
        target_table: Option<String>,
        key: Vec<String>,
        epoch_field: String,
        window_timeout_ms: u64,
        aggregations: Vec<crate::config::pipeline::SlotAggregationSpec>,
    },

    /// Direct State Update — per-record state updates without aggregation.
    DirectStateUpdate {
        #[serde(default)]
        target_table: Option<String>,
        /// Write to this named state table instead of the shared untyped map.
        #[serde(default)]
        state_table: Option<String>,
        key: Vec<String>,
        updates: Vec<crate::config::pipeline::DirectStateUpdateSpec>,
        /// Forward batches no `updates` entry matched (default: drop them, as
        /// matched batches always are). Needed when the stage shares a chain
        /// with a stream that must keep flowing, e.g. a union of an event
        /// source that updates state and a primary source that is enriched.
        #[serde(default)]
        pass_through_unmatched: bool,
    },

    /// State Enrich — enriches records with in-memory state fields.
    StateEnrich {
        #[serde(default)]
        target_table: Option<String>,
        key: Vec<String>,
        state_fields: Vec<crate::config::pipeline::StateFieldSpec>,
    },

    /// Value Map — inline key-value lookup/mapping.
    /// Maps string values to typed outputs using inline map definitions.
    ValueMap {
        #[serde(default)]
        target_table: Option<String>,
        mappings: Vec<crate::config::pipeline::ValueMappingSpec>,
    },

    /// Type cast — convert columns from one Arrow type to another.
    /// Primary use: convert String group_by columns back to Int32/Int64 after aggregation.
    TypeCast {
        #[serde(default)]
        target_table: Option<String>,
        casts: Vec<crate::config::pipeline::TypeCastSpec>,
    },

    /// Thermal triangulation — fuses the heat peaks of many moving thermal
    /// sensors into located, classified and scored fixes per slot of event time,
    /// emitted as fixes and/or rows per H3 cell (see `stages::thermal_triangulate`).
    ThermalTriangulate {
        #[serde(flatten)]
        config: Box<crate::engine::stages::thermal_triangulate::ThermalTriangulateConfig>,
    },

    /// Acoustic locate — locates and tracks sound sources from many fixed acoustic
    /// sensors' detections (TDOA multilateration, Kalman tracks, class, predicted
    /// target); emits tracks, sensor contacts and/or fixes per slot of event time
    /// (see `stages::acoustic_locate`).
    AcousticLocate {
        #[serde(flatten)]
        config: Box<crate::engine::stages::acoustic_locate::AcousticLocateConfig>,
    },

    /// Anomaly score — per-key statistical baselines (EWMA z, CUSUM, peer-group z)
    /// on numeric columns; appends score and reason columns
    /// (see `stages::anomaly_score`).
    AnomalyScore {
        #[serde(flatten)]
        config: Box<crate::engine::stages::anomaly_score::AnomalyScoreConfig>,
    },

    /// Track behaviour — rules over moving entities (dark periods, loitering,
    /// encounters, zones, lane departures, position jumps, identity changes);
    /// emits alert rows (see `stages::track_behaviour`).
    TrackBehaviour {
        #[serde(flatten)]
        config: Box<crate::engine::stages::track_behaviour::TrackBehaviourConfig>,
    },

    /// Custom stage supplied by an overlay/plugin binary.
    ///
    /// This variant is never produced by the derived `Deserialize` (it is
    /// `#[serde(skip)]`). Instead, `config::pipeline::deserialize_stages`
    /// constructs it when a `type:` value in the pipeline YAML matches a
    /// factory registered via [`register_stage_factory`]. `type_name` is that
    /// `type:` string; `config` is the raw stage YAML mapping, handed verbatim
    /// to the registered factory in `stage_factory::build_executor`.
    #[serde(skip)]
    Custom {
        type_name: String,
        config: serde_yaml::Value,
    },
}

fn default_pivot_state_ttl() -> i64 { 60 }
fn default_collect_state_ttl() -> i64 { 600 }
fn default_join_state_ttl() -> i64 { 600 }
fn default_true() -> bool { true }
fn default_emit_mode() -> String { "window".to_string() }
// #[allow(dead_code)]
// fn default_similarity_threshold() -> f32 { 0.80 }
// fn default_ongoing_threshold() -> f32 { 0.80 }
// fn default_min_zones() -> usize { 2 }
// fn default_gemini_model() -> String { "gemini-2.5-flash".to_string() }
// fn default_cooldown_window_secs() -> i64 { 300 }
// #[allow(dead_code)]
// fn default_llm_model() -> String { "gemini-2.5-flash".to_string() }
// fn default_llm_temperature() -> f32 { 0.1 }
// fn default_llm_max_output_tokens() -> i32 { 65536 }
fn default_min_hosts_for_pagerduty() -> i64 { 5 }
fn default_webhook_cooldown_seconds() -> u64 { 1800 }
fn default_name_key() -> String { "field_name".to_string() }
fn default_value_key() -> String { "field_value".to_string() }
fn default_message_column() -> String { "message".to_string() }
fn default_fp_rate() -> f64 { 0.01 }
fn default_embed_model() -> String { "text-embedding-004".to_string() }
fn default_severity_filter() -> String { "<= 3".to_string() }
fn default_embed_batch_size() -> usize { 32 }
fn default_baseline_window() -> String { "1h".to_string() }
fn default_z_score() -> f64 { 3.0 }
// fn default_topology_uri() -> String { "gs://my-bucket/topology.yaml".to_string() }

// ─── Bayesian YAML Config ───

/*
/// Bayesian spatio-temporal correlation parameters.
/// Deserialized from the `bayesian:` block inside `ai_causal_clustering` stage config.
/// All fields have serde defaults matching the current hardcoded values.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct BayesianYamlConfig {
    /// Temporal decay constant per topology hop (seconds).
    /// Regional (host-to-host): ~1.0s. Global (zone-to-zone): ~120.0s.
    #[serde(default = "default_bayes_tau_hop_secs")]
    pub tau_hop_secs: f32,
    /// LLR penalty when no topology path exists between hosts.
    #[serde(default = "default_bayes_no_path_penalty")]
    pub no_path_penalty: f32,
    /// Cosine similarity below this is negative semantic evidence.
    #[serde(default = "default_bayes_semantic_null_baseline")]
    pub semantic_null_baseline: f32,
    /// LLR multiplier for the semantic channel.
    #[serde(default = "default_bayes_semantic_sharpness")]
    pub semantic_sharpness: f32,
    /// Spatial decay rate per BFS hop.
    #[serde(default = "default_bayes_hop_decay_rate")]
    pub hop_decay_rate: f32,
    /// Maximum BFS depth in topology graph.
    #[serde(default = "default_bayes_max_hops")]
    pub max_hops: usize,
    /// Prior log-odds (negative = skeptical).
    #[serde(default = "default_bayes_log_prior")]
    pub log_prior: f32,
    /// Base LLR bonus for same-host (hop=0) incidents.
    #[serde(default = "default_bayes_same_host_temporal_boost")]
    pub same_host_temporal_boost: f32,
    /// Temporal multiplier scaling for same-host decay.
    #[serde(default = "default_bayes_same_host_temporal_scale")]
    pub same_host_temporal_scale: f32,
}

impl Default for BayesianYamlConfig {
    fn default() -> Self {
        Self {
            tau_hop_secs: default_bayes_tau_hop_secs(),
            no_path_penalty: default_bayes_no_path_penalty(),
            semantic_null_baseline: default_bayes_semantic_null_baseline(),
            semantic_sharpness: default_bayes_semantic_sharpness(),
            hop_decay_rate: default_bayes_hop_decay_rate(),
            max_hops: default_bayes_max_hops(),
            log_prior: default_bayes_log_prior(),
            same_host_temporal_boost: default_bayes_same_host_temporal_boost(),
            same_host_temporal_scale: default_bayes_same_host_temporal_scale(),
        }
    }
}

fn default_bayes_tau_hop_secs() -> f32 { 1.0 }
fn default_bayes_no_path_penalty() -> f32 { -2.0 }
fn default_bayes_semantic_null_baseline() -> f32 { 0.60 }
fn default_bayes_semantic_sharpness() -> f32 { 10.0 }
fn default_bayes_hop_decay_rate() -> f32 { 0.4 }
fn default_bayes_max_hops() -> usize { 6 }
fn default_bayes_log_prior() -> f32 { -2.0 }
fn default_bayes_same_host_temporal_boost() -> f32 { 2.0 }
fn default_bayes_same_host_temporal_scale() -> f32 { 2.0 }
*/

/// Default error policy for stages.
#[allow(dead_code)]
fn default_error_policy() -> ErrorPolicy {
    ErrorPolicy::Skip
}

impl StageConfig {
    /// Get the stage type name for logging.
    pub fn type_name(&self) -> &str {
        match self {
            Self::AvroDecode { .. } => "avro_decode",
            Self::MapExtract { .. } => "map_extract",
            Self::JsonUnnest { .. } => "json_unnest",
            Self::JsonToStruct { .. } => "json_to_struct",
            Self::RouteByField { .. } => "route_by_field",
            Self::FanOut { .. } => "fan_out",
            Self::Lag { .. } => "lag",
            Self::ColumnTransform { .. } => "column_transform",
            Self::Expression { .. } => "expression",
            Self::Enrich { .. } => "enrich",
            Self::WindowAssign { .. } => "window_assign",
            Self::WindowFlush => "window_flush",
            Self::Join { .. } => "join",
            Self::Derive { .. } => "derive",
            Self::Melt { .. } => "melt",
            Self::AvroTranslate { .. } => "avro_translate",
            Self::H3Enrich { .. } => "h3_enrich",
            Self::LogBloom { .. } => "log_bloom",
            Self::LogEmbed { .. } => "log_embed",
            Self::LogAnomaly { .. } => "log_anomaly",
            Self::LogAlert { .. } => "log_alert",
            // Self::AiCausalClustering { .. } => "ai_causal_clustering",
            Self::WebhookDispatch { .. } => "webhook_dispatch",
            Self::RowFilter { .. } => "row_filter",
            Self::ConditionalColumn { .. } => "conditional_column",
            Self::ArrayProject { .. } => "array_project",
            Self::ArrayEnrich { .. } => "array_enrich",
            Self::StatefulPivot { .. } => "stateful_pivot",
            Self::ArrayCollect { .. } => "array_collect",
            Self::RegionalIncidentFlatten => "regional_incident_flatten",
            Self::KvArrayExtract { .. } => "kv_array_extract",
            Self::ColumnSelect { .. } => "column_select",
            Self::VstatUnnest { .. } => "vstat_unnest",
            Self::ArrayPad { .. } => "array_pad",
            Self::ArrayEnrichLookup { .. } => "array_enrich_lookup",
            Self::ArrayAggregate { .. } => "array_aggregate",
            Self::ArrayExtractField { .. } => "array_extract_field",
            Self::ArrayFilter { .. } => "array_filter",
            Self::ArrayTransform { .. } => "array_transform",
            Self::MapToArray { .. } => "map_to_array",
            Self::TableMerge { .. } => "table_merge",
            Self::TableJoin { .. } => "table_join",
            Self::TemporalJoin { .. } => "temporal_join",
            Self::LinearInterpolate { .. } => "linear_interpolate",
            Self::SlotWindowStateUpdate { .. } => "slot_window_state_update",
            Self::DirectStateUpdate { .. } => "direct_state_update",
            Self::StateEnrich { .. } => "state_enrich",
            Self::ValueMap { .. } => "value_map",
            Self::TypeCast { .. } => "type_cast",
            Self::ThermalTriangulate { .. } => "thermal_triangulate",
            Self::AcousticLocate { .. } => "acoustic_locate",
            Self::AnomalyScore { .. } => "anomaly_score",
            Self::TrackBehaviour { .. } => "track_behaviour",
            Self::Custom { type_name, .. } => type_name.as_str(),
        }
    }
}

// ─── Legacy Config Desugaring ───

/// Convert legacy `transform:` config to a `stages:` array.
///
/// Legacy L1 config:
/// ```yaml
/// transform:
///   avro_fields: [...]
///   map_extract: { ... }
///   json_unnest: [...]
///   lag: [...]
///   derive: [...]
/// ```
///
/// Desugars to: `[avro_decode, map_extract, json_unnest, lag..., derive]`
pub fn desugar_transform(
    transform: &crate::config::pipeline::TransformConfig,
) -> Vec<StageConfig> {
    let mut stages = Vec::new();

    // avro_decode is always implicit first (with avro_fields from transform config)
    stages.push(StageConfig::AvroDecode {
        avro_fields: transform.avro_fields.clone(),
    });

    // map_extract
    if let Some(ref map) = transform.map_extract {
        stages.push(StageConfig::MapExtract {
            source: map.source.clone(),
            null_sentinel: map.null_sentinel.clone(),
            columns: map.columns.clone(),
            table: None, // legacy configs have no table filter
        });
    }

    // json_unnest
    if !transform.json_unnest.is_empty() {
        stages.push(StageConfig::JsonUnnest {
            unnests: transform.json_unnest.clone(),
        });
    }

    // lag (one stage per lag config)
    for lag in &transform.lag {
        stages.push(StageConfig::Lag {
            config: lag.clone(),
        });
    }

    // derive
    if !transform.derive.is_empty() {
        stages.push(StageConfig::Derive {
            target_table: None,
            columns: transform.derive.clone(),
        });
    }

    stages
}

/// Convert legacy `processing:` config to a `stages:` array.
///
/// Legacy L2 config:
/// ```yaml
/// processing:
///   column_transforms: [...]
///   pre_enrichment: [...]
///   pre_aggregation: [...]
///   window: { ... }
///   post_aggregation: [...]
/// ```
///
/// Desugars to: `[avro_decode, column_transform, enrich..., expression(pre),
///               window_assign, window_flush, expression(post), join..., derive]`
pub fn desugar_processing(
    processing: &crate::config::pipeline::ProcessingConfig,
    output_derives: &[DeriveConfig],
    joins: &[JoinConfig],
) -> Vec<StageConfig> {
    let mut stages = Vec::new();

    // avro_decode (L2 doesn't use avro_fields — fields come from column_transforms)
    stages.push(StageConfig::AvroDecode { avro_fields: vec![] });

    // column_transforms
    if !processing.column_transforms.is_empty() {
        stages.push(StageConfig::ColumnTransform {
            transforms: processing.column_transforms.clone(),
        });
    }

    // pre_enrichment
    for enrich in &processing.pre_enrichment {
        stages.push(StageConfig::Enrich {
            state_table: None,
            config: enrich.clone(),
        });
    }

    // pre_aggregation expressions
    if !processing.pre_aggregation.is_empty() {
        stages.push(StageConfig::Expression {
            target_table: None,
            columns: processing.pre_aggregation.clone(),
        });
    }

    // window_assign (accumulate)
    stages.push(StageConfig::WindowAssign {
        window: processing.window.clone(),
        aggregations: processing.window.aggregations.clone(),
        target_table: None,
    });

    // window_flush (timer-driven)
    stages.push(StageConfig::WindowFlush);

    // post_column_transforms — AFTER window_flush, on the aggregated output.
    // FF3 encrypt belongs here: ~10K grouped rows vs ~1M raw rows.
    if !processing.post_column_transforms.is_empty() {
        stages.push(StageConfig::ColumnTransform {
            transforms: processing.post_column_transforms.clone(),
        });
    }

    // post_aggregation expressions
    if !processing.post_aggregation.is_empty() {
        stages.push(StageConfig::Expression {
            target_table: None,
            columns: processing.post_aggregation.clone(),
        });
    }

    // joins
    if !joins.is_empty() {
        stages.push(StageConfig::Join {
            joins: joins.to_vec(),
        });
    }

    // output derives
    if !output_derives.is_empty() {
        stages.push(StageConfig::Derive {
            target_table: None,
            columns: output_derives.to_vec(),
        });
    }

    stages
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field};
    use std::sync::Arc;

    /// A pass-through test stage that returns the input unchanged.
    struct PassthroughStage;

    #[async_trait]
    impl Stage for PassthroughStage {
        async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
            Ok(vec![input])
        }
        fn name(&self) -> &str { "passthrough" }
    }

    /// A fan-out test stage that duplicates the input into two named batches.
    struct FanOutStage;

    #[async_trait]
    impl Stage for FanOutStage {
        async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
            Ok(vec![
                StageBatch::named("a", input.batch.clone(), input.epoch),
                StageBatch::named("b", input.batch, input.epoch),
            ])
        }
        fn name(&self) -> &str { "fan_out" }
    }

    /// A drop stage that returns empty (simulates window accumulation).
    struct DropStage;

    #[async_trait]
    impl Stage for DropStage {
        async fn process(&self, _input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
            Ok(vec![])
        }
        fn name(&self) -> &str { "drop" }
    }

    /// A stage that always fails (for testing error policies).
    struct FailStage;

    #[async_trait]
    impl Stage for FailStage {
        async fn process(&self, _input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
            Err(anyhow::anyhow!("intentional failure"))
        }
        fn name(&self) -> &str { "fail" }
    }

    fn test_batch(rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Int64, false),
        ]));
        let arr = Int64Array::from((0..rows as i64).collect::<Vec<_>>());
        RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap()
    }

    fn test_ctx() -> StageContext {
        StageContext {
            metrics: Arc::new(FlexStreamMetrics::new("test")),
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

    /// Helper: wrap a stage with default Skip policy.
    fn skip(stage: impl Stage + 'static) -> (Box<dyn Stage>, ErrorPolicy) {
        (Box::new(stage), ErrorPolicy::Skip)
    }

    #[tokio::test]
    async fn test_passthrough_chain() {
        let executor = StageChainExecutor::new(vec![
            skip(PassthroughStage),
            skip(PassthroughStage),
        ]);
        let input = StageBatch::new(test_batch(10), 1000);
        let ctx = test_ctx();
        let outputs = executor.execute(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].num_rows(), 10);
    }

    #[tokio::test]
    async fn test_fan_out_chain() {
        let executor = StageChainExecutor::new(vec![
            skip(FanOutStage),
            skip(PassthroughStage),
        ]);
        let input = StageBatch::new(test_batch(5), 1000);
        let ctx = test_ctx();
        let outputs = executor.execute(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 2);
        assert_eq!(outputs[0].table_name, Some("a".to_string()));
        assert_eq!(outputs[1].table_name, Some("b".to_string()));
    }

    #[tokio::test]
    async fn test_drop_stage_stops_chain() {
        let executor = StageChainExecutor::new(vec![
            skip(DropStage),
            skip(PassthroughStage), // Should never run
        ]);
        let input = StageBatch::new(test_batch(5), 1000);
        let ctx = test_ctx();
        let outputs = executor.execute(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 0);
    }

    #[tokio::test]
    async fn test_executor_stage_names() {
        let executor = StageChainExecutor::new(vec![
            skip(PassthroughStage),
            skip(FanOutStage),
            skip(DropStage),
        ]);
        assert_eq!(executor.stage_names(), vec!["passthrough", "fan_out", "drop"]);
        assert_eq!(executor.len(), 3);
    }

    #[tokio::test]
    async fn test_error_policy_skip_continues() {
        // fail_stage drops batch, passthrough still runs on remaining
        let executor = StageChainExecutor::new(vec![
            skip(FanOutStage),        // produces 2 batches
            skip(FailStage),          // fails on both → skip, both dropped
            skip(PassthroughStage),   // nothing left to process
        ]);
        let input = StageBatch::new(test_batch(5), 1000);
        let ctx = test_ctx();
        let outputs = executor.execute(input, &ctx).await.unwrap();
        assert_eq!(outputs.len(), 0); // all dropped by fail stage
    }

    #[tokio::test]
    async fn test_error_policy_halt_returns_error() {
        let executor = StageChainExecutor::new(vec![
            (Box::new(FailStage), ErrorPolicy::Halt),
        ]);
        let input = StageBatch::new(test_batch(5), 1000);
        let ctx = test_ctx();
        let result = executor.execute(input, &ctx).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("halt policy"));
    }

    /// FF3 post_column_transforms must emit a ColumnTransform stage AFTER WindowFlush,
    /// matching Flink where tokenize() runs on the GROUP BY output projection.
    #[test]
    fn test_desugar_post_column_transforms_after_window_flush() {
        use crate::config::pipeline::ProcessingConfig;

        let yaml = r#"
window:
  type: tumbling
  size: 60s
  group_by: [mt_mac]
  aggregations: []
post_column_transforms:
  - source: sub_id
    output: sub_id_ff3
    ops: [ff3_encrypt]
"#;
        let proc: ProcessingConfig = serde_yaml::from_str(yaml).expect("yaml parse failed");
        assert_eq!(proc.post_column_transforms.len(), 1);

        let stages = desugar_processing(&proc, &[], &[]);

        let flush_pos = stages.iter().position(|s| matches!(s, StageConfig::WindowFlush { .. }))
            .expect("WindowFlush must be in chain");
        let post_ct = stages[flush_pos + 1..].iter()
            .any(|s| matches!(s, StageConfig::ColumnTransform { .. }));
        assert!(post_ct, "ColumnTransform must appear after WindowFlush for post_column_transforms");

        let assign_pos = stages.iter().position(|s| matches!(s, StageConfig::WindowAssign { .. }))
            .expect("WindowAssign must be in chain");
        let pre_ct = stages[..assign_pos].iter()
            .filter(|s| matches!(s, StageConfig::ColumnTransform { .. }))
            .count();
        assert_eq!(pre_ct, 0, "post_column_transforms must not produce a pre-agg ColumnTransform");
    }
}
