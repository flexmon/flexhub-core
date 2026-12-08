//! Pipeline YAML configuration — the declarative definition of a FlexStream job.
//!
//! Each pipeline config specifies: source Kafka topic(s), auth credentials,
//! transform stages (flatten, LAG, window, derive), output format, and
//! optional Kafka loopback for downstream consumers.

use serde::{Deserialize, Serialize};

use tracing::info;

use crate::engine::stage::StageConfig;

// ─── Top-Level Pipeline Config ───

/// Root pipeline configuration parsed from YAML.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PipelineConfig {
    pub name: String,
    pub version: u32,
    pub source: SourceConfig,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    /// Explicitly enable UNION mode. Defaults to false.
    /// Must be set to `true` in the pipeline YAML for union_sources to be used.
    /// When false, union_sources is ignored and all UNION code paths are skipped.
    #[serde(default)]
    pub union_enabled: bool,
    /// Additional sources to UNION with the primary source.
    /// Only active when `union_enabled: true`. All union sources are consumed as
    /// primary data and their records are merged into the same processing pipeline.
    /// Schemas are unified (superset of all sources, with nulls for source-specific columns).
    #[serde(default)]
    pub union_sources: Vec<SourceConfig>,
    pub auth: AuthConfig,
    #[serde(default)]
    pub transform: Option<TransformConfig>,
    #[serde(default)]
    pub processing: Option<ProcessingConfig>,
    pub output: OutputConfig,
    #[serde(default)]
    pub loopback: Vec<LoopbackConfig>,
    #[serde(default)]
    pub checkpoint: Option<CheckpointConfig>,
    #[serde(default)]
    pub monitoring: Option<MonitoringConfig>,
    /// GCS bucket for persisted auto-tuning profiles.
    /// If omitted, defaults to "gs://flexstream-tuning".
    #[serde(default = "default_tuning_bucket")]
    pub tuning_bucket: String,
    /// Composable pipeline stages. If specified, this takes precedence over
    /// `transform:` and `processing:` keys. If empty, the engine auto-generates
    /// stages from the legacy keys for backward compatibility.
    ///
    /// Deserialized via [`deserialize_stages`], which routes any `type:` value
    /// registered as a custom stage (see [`crate::engine::stage::register_stage_factory`])
    /// into `StageConfig::Custom`, and everything else through the builtin
    /// tagged-enum path.
    #[serde(default, deserialize_with = "deserialize_stages")]
    pub stages: Vec<StageConfig>,
    /// Optional raw payload interceptor configuration.
    #[serde(default)]
    pub interceptor: Option<InterceptorConfig>,
    /// FF3-1 format-preserving encryption config.
    ///
    /// Required when any `column_transform` stage in `stages:` uses `ff3_encrypt`.
    /// For `processing:` pipelines, this can also be set under `processing.ff3`.
    /// Top-level takes precedence over `processing.ff3` when both are present.
    #[serde(default)]
    pub ff3: Option<Ff3Config>,
    /// TTL (seconds) for entries in `shared_slot_state` and `shared_direct_state`
    /// (the maps backing `slot_window_state_update`, `direct_state_update`, and
    /// `state_enrich`). When > 0, entries whose `last_seen_secs` is older than
    /// `event-time watermark - shared_state_ttl_secs` are evicted every 60 s, and
    /// entries already that old are skipped when the maps are restored from a
    /// checkpoint. Default 0 = disabled = the maps only grow.
    #[serde(default)]
    pub shared_state_ttl_secs: u64,
    /// Snapshot tables loaded into stage state at startup, before the first
    /// record is consumed. See [`crate::state::bootstrap`].
    #[serde(default)]
    pub state_bootstrap: Option<crate::state::bootstrap::StateBootstrapConfig>,
    /// Named in-memory tables stages can write to and read from.
    /// See [`crate::state::table`].
    #[serde(default)]
    pub state_tables: Vec<crate::state::table::StateTableConfig>,
}

impl PipelineConfig {
    /// Load a pipeline config from a YAML file.
    pub fn from_file(path: &str) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let config: PipelineConfig = serde_yaml::from_str(&content)?;
        config.validate()?;
        Ok(config)
    }

    /// Check settings that parse but cannot run (see `OutputConfig::validate`).
    pub fn validate(&self) -> anyhow::Result<()> {
        use crate::config::kafka::KafkaRole;
        for src in std::iter::once(&self.source).chain(&self.sources).chain(&self.union_sources) {
            src.kafka.validate(&format!("source `{}`", src.topic_name), KafkaRole::Consumer)?;
        }
        for lb in &self.loopback {
            lb.kafka.validate(&format!("loopback `{}`", lb.topic_name), KafkaRole::Producer)?;
        }
        self.output.validate()
    }

    /// Resolve the effective stages for this pipeline.
    ///
    /// If `stages:` is explicitly provided in the YAML, use that directly.
    /// Otherwise, desugar from legacy `transform:` or `processing:` blocks.
    /// This provides full backward compatibility — existing YAML configs
    /// continue to work without changes.
    pub fn resolve_stages(&self) -> Vec<StageConfig> {
        // Explicit stages take precedence
        if !self.stages.is_empty() {
            return self.stages.clone();
        }

        // Legacy L2: processing block → stages chain
        if let Some(ref proc) = self.processing {
            let mut joins = proc.window.joins.clone();
            // Include singular window.join (legacy NDR enrichment) as a JoinConfig
            if let Some(ref wj) = proc.window.join {
                joins.push(JoinConfig {
                    alias: Some(wj.source.clone()),
                    source_type: "stream".to_string(),
                    join_type: wj.join_type.clone(),
                    on: wj.on.clone(),
                    select: wj.select.clone(),
                    dedup: wj.dedup.clone(),
                    source: Some(wj.source.clone()),
                    project: None,
                    dataset: None,
                    table: None,
                    query: None,
                    key: None,
                    refresh_interval: None,
                    startup_timeout: None,
                    location: None,
                    column_types: Default::default(),
                });
            }
            return crate::engine::stage::desugar_processing(
                proc,
                &self.output.derived_columns,
                &joins,
            );
        }

        // Legacy L1: transform block → stages chain
        if let Some(ref transform) = self.transform {
            return crate::engine::stage::desugar_transform(transform);
        }

        // No stages, no transform, no processing — bare passthrough
        vec![StageConfig::AvroDecode { avro_fields: vec![] }]
    }
}

/// Deserialize the `stages:` array, routing custom stage types to
/// `StageConfig::Custom`.
///
/// Each element is first parsed as a raw YAML value. If its `type:` field
/// matches a factory registered via
/// [`crate::engine::stage::register_stage_factory`], it becomes a
/// `StageConfig::Custom` holding the raw config; otherwise it is parsed through
/// the builtin `StageConfig` tagged-enum path (which yields precise errors for
/// unknown-but-unregistered types and malformed builtin fields).
///
/// Overlay binaries must register their custom stage factories before loading
/// the pipeline config, or the custom `type:` will fall through to the builtin
/// path and fail with "unknown variant".
fn deserialize_stages<'de, D>(de: D) -> Result<Vec<StageConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    let raw: Vec<serde_yaml::Value> = Vec::deserialize(de)?;
    let mut out = Vec::with_capacity(raw.len());
    for val in raw {
        let type_name = val.get("type").and_then(|v| v.as_str());
        match type_name {
            Some(name) if crate::engine::stage::is_custom_stage(name) => {
                out.push(StageConfig::Custom {
                    type_name: name.to_string(),
                    config: val,
                });
            }
            _ => {
                let sc: StageConfig =
                    serde_yaml::from_value(val).map_err(serde::de::Error::custom)?;
                out.push(sc);
            }
        }
    }
    Ok(out)
}

// ─── Source Config ───

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum StartupMode {
    LatestOffset,
    EarliestOffset,
}

impl StartupMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            StartupMode::LatestOffset => "latest-offset",
            StartupMode::EarliestOffset => "earliest-offset",
        }
    }

    /// rdkafka `auto.offset.reset` value corresponding to this startup mode.
    pub fn auto_offset_reset(&self) -> &'static str {
        match self {
            StartupMode::LatestOffset => "latest",
            StartupMode::EarliestOffset => "earliest",
        }
    }
}

/// Kafka source definition.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SourceConfig {
    #[serde(rename = "type")]
    pub source_type: String,
    /// Opaque environment string passed through to the registered
    /// [`flexstream_kafka_client::KafkaAuthProvider`], which interprets it
    /// (e.g. selecting an endpoint set). The generic provider ignores it.
    pub env: String,
    pub topic_id: String,
    pub topic_name: String,
    #[serde(default = "default_format")]
    pub format: String,
    pub consumer_group: String,
    #[serde(default = "default_startup")]
    pub startup_mode: StartupMode,
    /// Optional: alias for this source when used in multi-topic JOINs
    #[serde(default)]
    pub alias: Option<String>,
    /// Avro field name to use as the event-time watermark for shard rotation.
    #[serde(default)]
    pub event_watermark: Option<String>,
    /// Consumer batch size — number of messages per batch before emitting.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    // ─── Fetch tuning (rdkafka) ───
    /// Minimum bytes per broker fetch request (default 64KB).
    #[serde(default = "default_fetch_min_bytes")]
    pub fetch_min_bytes: u64,
    /// Maximum bytes per broker fetch request (default 50MB).
    #[serde(default = "default_fetch_max_bytes")]
    pub fetch_max_bytes: u64,
    /// Maximum bytes per partition per fetch (default 10MB).
    #[serde(default = "default_max_partition_fetch_bytes")]
    pub max_partition_fetch_bytes: u64,
    /// Max wait time (ms) for broker to accumulate fetch_min_bytes (default 100ms).
    #[serde(default = "default_fetch_wait_max_ms")]
    pub fetch_wait_max_ms: u64,
    /// Pre-fetch queue depth in messages (default 10000).
    #[serde(default = "default_queued_min_messages")]
    pub queued_min_messages: u64,
    /// Pre-fetch queue max size in KB (default 65536 = 64MB).
    #[serde(default = "default_queued_max_messages_kbytes")]
    pub queued_max_messages_kbytes: u64,
    /// Max time (ms) to wait before flushing a partial batch (default 1000ms).
    #[serde(default = "default_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
    /// Maximum seconds of Kafka lag to replay on restart before skipping to latest.
    /// If checkpoint offsets are further behind than this, skip to latest and discard
    /// LAG state (deltas would be incorrect with a gap). Default: 300 (5 minutes).
    #[serde(default = "default_max_replay_seconds")]
    pub max_replay_seconds: u64,
    /// Start this many seconds back instead of at the tail, via `offsets_for_times`.
    /// Overrides `startup_mode`; a checkpoint offset (primary source) still wins.
    /// Use it on an event source that keeps a state table current, so the events
    /// between a `state_bootstrap` snapshot and consumer start are replayed.
    #[serde(default)]
    pub startup_replay_seconds: Option<u64>,
    /// Native Kafka property passthrough and TLS override. See [`crate::config::kafka`].
    #[serde(default, deserialize_with = "crate::config::kafka::optional_block")]
    pub kafka: crate::config::kafka::KafkaOverrides,
}

impl SourceConfig {
    /// Consumer settings for this source: group, offset reset, fetch tuning and
    /// the `kafka.consumer` passthrough.
    pub fn consumer_config(&self) -> flexstream_kafka_client::KafkaConsumerConfig {
        flexstream_kafka_client::KafkaConsumerConfig {
            group_id: self.consumer_group.clone(),
            auto_offset_reset: self.startup_mode.auto_offset_reset().to_string(),
            tuning: self.tuning_config(),
            extra: self.kafka.consumer.clone(),
        }
    }

    /// The rdkafka consumer config for this source: the auth provider's
    /// connection with the `kafka:` block applied, then the consumer settings.
    /// Every consumer FlexStream builds for a pipeline source goes through here.
    pub fn client_config(
        &self,
        conn: &flexstream_kafka_client::KafkaConnectionConfig,
    ) -> rdkafka::config::ClientConfig {
        flexstream_kafka_client::build_consumer_config(&self.kafka.apply(conn), &self.consumer_config())
    }

    /// Convert internal tuning parameters to the generic `KafkaTuningConfig`
    /// used by the shared Kafka client.
    pub fn tuning_config(&self) -> flexstream_kafka_client::KafkaTuningConfig {
        flexstream_kafka_client::KafkaTuningConfig {
            fetch_min_bytes: self.fetch_min_bytes,
            fetch_max_bytes: self.fetch_max_bytes,
            max_partition_fetch_bytes: self.max_partition_fetch_bytes,
            fetch_wait_max_ms: self.fetch_wait_max_ms,
            queued_min_messages: self.queued_min_messages,
            queued_max_messages_kbytes: self.queued_max_messages_kbytes,
        }
    }
}

fn default_format() -> String { "avro".into() }
fn default_batch_size() -> usize { 2000 }
fn default_startup() -> StartupMode { StartupMode::LatestOffset }
fn default_fetch_min_bytes() -> u64 { 65536 }
fn default_fetch_max_bytes() -> u64 { 52428800 }
fn default_max_partition_fetch_bytes() -> u64 { 10485760 }
fn default_fetch_wait_max_ms() -> u64 { 100 }
fn default_queued_min_messages() -> u64 { 10000 }
fn default_queued_max_messages_kbytes() -> u64 { 65536 }
fn default_batch_timeout_ms() -> u64 { 1000 }
fn default_max_replay_seconds() -> u64 { 300 }
fn default_tuning_bucket() -> String { "gs://flexstream-tuning".into() }

// ─── Auth Config ───

/// Authentication configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AuthConfig {
    /// Environment variable name for the service username.
    pub username_env: String,
    /// Secret name for the password, resolved via the registered
    /// [`flexstream_kafka_client::SecretResolver`] (the default resolver treats
    /// it as an env-var name; a managed store treats it as a resource path).
    pub password_secret: String,
    /// Environment variable name for the password (fallback when the secret
    /// resolver cannot provide it).
    #[serde(default = "default_password_env")]
    pub password_env: String,
}

fn default_password_env() -> String { "KAFKA_SVC_PASSWORD".into() }

/// Resolved authentication credentials ready for Kafka connection.
#[derive(Debug, Clone)]
pub struct ResolvedAuth {
    pub username: String,
    pub password: String,
}

impl AuthConfig {
    /// Resolve credentials from the auth config.
    pub async fn resolve_credentials(&self) -> anyhow::Result<ResolvedAuth> {
        let username = std::env::var(&self.username_env)
            .map_err(|_| anyhow::anyhow!("Required env var '{}' not set", self.username_env))?;

        let password = match flexstream_kafka_client::secret_resolver()
            .get_secret(&self.password_secret)
            .await
        {
            Ok(secret) => secret,
            Err(e) => {
                tracing::info!("Secret resolver unavailable ({}). Falling back to env var {}", e, self.password_env);
                std::env::var(&self.password_env)
                    .map_err(|_| anyhow::anyhow!("Neither secret resolver nor env var '{}' available", self.password_env))?
            }
        };

        Ok(ResolvedAuth { username, password })
    }
}

// ─── Transform Config (Level 1 — flatten, extract, LAG) ───

/// Transform pipeline for Level 1 processing.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct TransformConfig {
    #[serde(default)]
    pub avro_fields: Vec<FieldMapping>,
    #[serde(default)]
    pub map_extract: Option<MapExtractConfig>,
    #[serde(default)]
    pub json_unnest: Vec<JsonUnnestConfig>,
    #[serde(default)]
    pub lag: Vec<LagConfig>,
    #[serde(default)]
    pub derive: Vec<DeriveConfig>,
}

/// Direct Avro field to output column mapping.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FieldMapping {
    pub source: String,
    pub output: String,
    #[serde(rename = "type")]
    pub field_type: String,
    /// Explicitly opt-in to precision loss (e.g. Float64 to Float32 for WebGPU)
    #[serde(default)]
    pub allow_downcast: bool,
    /// Divide ALL timestamp values by this before conversion (e.g. 1000000 for µs→s).
    #[serde(default)]
    pub divisor: Option<i64>,
    /// For UNION sources: divide the raw i64 value by this before timestamp conversion.
    /// Used when union sources have different timestamp units (e.g. v1=microseconds, v2=seconds).
    /// Only applied to rows where __source_index__ > 0.
    #[serde(default)]
    pub union_divisor: Option<i64>,
    /// Post-decode string transform applied to the decoded value before storing (e.g. "strip_colons").
    #[serde(default)]
    pub transform: Option<String>,
    /// Timestamp unit hint for i64 passthrough fields ("nanoseconds", "seconds", "milliseconds").
    #[serde(default)]
    pub unit: Option<String>,
}

/// MAP<STRING,STRING> extraction to typed columns.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MapExtractConfig {
    pub source: String,
    #[serde(default)]
    pub null_sentinel: Option<String>,
    pub columns: Vec<MapColumnSpec>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MapColumnSpec {
    pub key: String,
    pub output: String,
    #[serde(rename = "type")]
    pub field_type: String,
    /// Optional formatting operations applied in order (e.g. ["lowercase", "strip_colons"]).
    #[serde(default)]
    pub format: Vec<String>,
}

/// KV array column spec — maps field_name aliases to a typed output column.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct KvArrayColumnSpec {
    /// Possible field_name values that map to this column (first match wins).
    pub aliases: Vec<String>,
    /// Output column name.
    pub output: String,
    /// Target type: "i32", "i64", "f64", "bool", "string", "timestamp_s".
    #[serde(rename = "type")]
    pub field_type: String,
}

/// JSON blob array unnest configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JsonUnnestConfig {
    pub name: String,
    pub source_field: String,
    pub array_path: String,
    pub columns: Vec<JsonColumnSpec>,
    /// Optional post-unnest row filter. Only rows matching this predicate are kept.
    /// Format: "column op value" (e.g., "cid_type <= 3").
    #[serde(default)]
    pub row_filter: Option<String>,
    /// Optional literal columns — constant string values injected into every row.
    /// Useful for per-table identifiers like direction ("rl"/"fl").
    #[serde(default)]
    pub literal_columns: Vec<LiteralColumnSpec>,
}

/// A constant-value column injected into every row of a json_unnest table.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LiteralColumnSpec {
    pub output: String,
    pub value: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JsonColumnSpec {
    pub path: String,
    pub output: String,
    #[serde(rename = "type")]
    pub field_type: String,
}

/// Computed column spec for vstat_unnest — simple col-op-col arithmetic applied after unnesting.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct VstatComputeSpec {
    pub output: String,
    pub lhs: String,
    pub op: String,
    pub rhs: String,
}

/// LAG delta computation config (per-key stateful).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LagConfig {
    #[serde(default)]
    pub table: Option<String>,
    pub key: Vec<String>,
    pub columns: Vec<LagColumnSpec>,
    /// Optional filter predicate. When set, LAG is only applied to rows matching
    /// this condition. Format: "column op value" (e.g., "cid_type < 3").
    /// Rows not matching the filter are passed through without LAG deltas (null).
    #[serde(default)]
    pub filter: Option<String>,
    /// When true AND a filter is set, NULL values in the filter column are treated
    /// as matching the predicate. Use this when NULL semantically means "absent" and
    /// should be routed to the same LAG partition as the matching rows.
    /// Example: `filter: "sdfid <= 0"` with `null_matches: true` routes both
    /// sdfid=0 AND sdfid=NULL rows through this LAG stage.
    /// Default: false (standard SQL three-valued logic — NULL never matches).
    #[serde(default)]
    pub null_matches: bool,
    /// If true, negative deltas (e.g., from counter resets) are floored to 0.
    /// If false, negative deltas are emitted as-is (e.g., for gauges).
    /// Default: true (preserves existing behavior).
    #[serde(default = "default_floor_at_zero")]
    pub floor_at_zero: bool,
    /// How long (in seconds) to retain LAG state after the last observation.
    /// For bursty sources (e.g., data arriving every 5 minutes), set this to
    /// at least 2× the data interval so state survives between bursts.
    /// Default: 0 (evict on next shard flush — suitable for continuous streams).
    #[serde(default)]
    pub state_ttl: i64,
    /// Source column (must appear in `columns[*].source`) used as the time
    /// basis for `recovery_max_rate`. Required when any column sets
    /// `recovery_max_rate`.
    ///
    /// Arrow `Timestamp(Second|Millisecond)` types are automatically
    /// normalized to seconds by the LAG source resolver; for those, leave
    /// `time_column_unit` at its default (`seconds`).
    ///
    /// If `time_column` is a plain `Int64` (e.g. produced by an
    /// `expression` stage such as `event_ts * 1000`), set
    /// `time_column_unit` to the underlying unit so the rate math
    /// is correct.
    #[serde(default)]
    pub time_column: Option<String>,
    /// Unit of the raw value carried by `time_column`. Used to convert
    /// `time_delta` into seconds before computing rate. Default: seconds.
    #[serde(default)]
    pub time_column_unit: TimeColumnUnit,
    /// Enable reset-recovery: when a raw negative delta is observed on
    /// an EXISTING LAG key, use `new_counter` as the delta if a per-column
    /// `recovery_max_rate` is set AND the implied rate is at or below that
    /// ceiling. Default: true.
    #[serde(default = "default_reset_recovery")]
    pub reset_recovery: bool,
    /// Enable attach-time recovery: on FIRST observation of a LAG key,
    /// use `new_counter` as the delta when the attach is fresh and rate
    /// is within the per-column ceiling. Requires `attach_time_column` and
    /// `attach_recovery_max_age_secs` when true.
    #[serde(default)]
    pub attach_time_recovery: bool,
    /// Batch column carrying per-row attach time (e.g. `online_ts`).
    /// Required when `attach_time_recovery: true`.
    #[serde(default)]
    pub attach_time_column: Option<String>,
    /// Unit of the raw value in `attach_time_column`. Default: seconds.
    #[serde(default)]
    pub attach_time_column_unit: TimeColumnUnit,
    /// Maximum age (seconds) of an attach for recover to fire. Required
    /// when `attach_time_recovery: true`.
    #[serde(default)]
    pub attach_recovery_max_age_secs: Option<u64>,
    /// Batch column identifying the terminal (e.g. `macaddr`). Used for
    /// Mode 2 bsid tracking and/or skip-list lookup.
    #[serde(default)]
    pub attach_recovery_track_column: Option<String>,
    /// Mode 2 companion: names the carrier column. When set, activates
    /// full Mode 2 tracking. Must be accompanied by `attach_recovery_track_column`.
    #[serde(default)]
    pub attach_recovery_carrier_column: Option<String>,
    /// Terminals to exclude from Mode 2 tracking (e.g. multicast MAC).
    #[serde(default)]
    pub attach_recovery_skip_terminals: Vec<String>,
}

// Dummy comment to trigger a git commit and test the release build pipeline.
fn default_floor_at_zero() -> bool { true }
fn default_reset_recovery() -> bool { true }

/// Unit of a LAG time-basis column, used to normalize `time_delta`
/// to seconds when checking `recovery_max_rate`.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TimeColumnUnit {
    #[default]
    Seconds,
    Milliseconds,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct LagColumnSpec {
    pub source: String,
    pub output: String,
    /// Combined rate ceiling for both reset_recovery and attach_time_recovery.
    /// Mutually exclusive with `reset_recovery_max_rate` / `attach_recovery_max_rate`.
    #[serde(default)]
    pub recovery_max_rate: Option<f64>,
    /// Rate ceiling applied only to reset_recovery. Must be paired with
    /// `attach_recovery_max_rate`; `recovery_max_rate` must be unset.
    #[serde(default)]
    pub reset_recovery_max_rate: Option<f64>,
    /// Rate ceiling applied only to attach_time_recovery. Must be paired with
    /// `reset_recovery_max_rate`; `recovery_max_rate` must be unset.
    #[serde(default)]
    pub attach_recovery_max_rate: Option<f64>,
}

impl LagColumnSpec {
    pub fn validate_recovery_rates(&self) -> Result<(), String> {
        let has_combined = self.recovery_max_rate.is_some();
        let has_reset   = self.reset_recovery_max_rate.is_some();
        let has_attach  = self.attach_recovery_max_rate.is_some();
        if has_combined && (has_reset || has_attach) {
            return Err(format!(
                "LAG column '{}': `recovery_max_rate` is mutually exclusive with \
                 `reset_recovery_max_rate` / `attach_recovery_max_rate`. Either use \
                 `recovery_max_rate` alone (same cap for both modes) OR specify both \
                 `reset_recovery_max_rate` and `attach_recovery_max_rate`.",
                self.source
            ));
        }
        if has_reset ^ has_attach {
            return Err(format!(
                "LAG column '{}': `reset_recovery_max_rate` and `attach_recovery_max_rate` \
                 must be specified together. Set both to give each recovery mode its own \
                 ceiling, or use `recovery_max_rate` alone to share one cap.",
                self.source
            ));
        }
        Ok(())
    }

    pub fn effective_reset_rate(&self) -> Option<f64> {
        self.reset_recovery_max_rate.or(self.recovery_max_rate)
    }

    pub fn effective_attach_rate(&self) -> Option<f64> {
        self.attach_recovery_max_rate.or(self.recovery_max_rate)
    }
}

/// Derived column expression.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DeriveConfig {
    pub output: String,
    pub expr: String,
}

/// A single value column to melt into a metric row.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MeltValueColumn {
    /// Source Arrow column name (e.g., "fl_byte_count_delta").
    pub source: String,
    /// Metric name string emitted in the output row (e.g., "smts.stats.ut.fl_byte_count_delta").
    pub metric: String,
}

// ─── Processing Config (Level 2 — windowed aggregation) ───

/// FF3-1 format-preserving encryption config.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Ff3Config {
    /// GCP Secret Manager resource name → JSON `{"key":"<hex>","tweak":"<hex>"}`.
    pub key_secret: String,
    /// Character alphabet for encryption (e.g. "ABCDEF0123456789:-_.").
    pub alphabet: String,
    /// Strings shorter than this pass through unencrypted. Default 5 (Flink: `len > 4`).
    #[serde(default = "default_ff3_min_length")]
    pub min_length: usize,
}

fn default_ff3_min_length() -> usize { 5 }

/// Processing pipeline for Level 2 windowed aggregation.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ProcessingConfig {
    pub window: WindowConfig,
    /// FF3-1 encryption config. Required when `post_column_transforms` uses `ff3_encrypt`.
    #[serde(default)]
    pub ff3: Option<Ff3Config>,
    /// Pre-aggregation column transforms (e.g., lowercase, strip_colons, upper, split_index).
    #[serde(default)]
    pub column_transforms: Vec<ColumnTransform>,
    /// Key-by strategy: "group_by" for Flink-style global aggregation (shared window store),
    /// "partition" or absent for per-partition windowing.
    #[serde(default)]
    pub key_by: Option<String>,
    /// Pre-enrichment dimension JOINs: per-row dimension lookups applied BEFORE aggregation.
    /// Evaluated after column_transforms but before the windowed GROUP BY.
    /// Uses the same JoinConfig format as post-aggregation joins.
    #[serde(default)]
    pub pre_enrichment: Vec<JoinConfig>,
    /// Pre-aggregation derived columns: IF/ELSE expressions evaluated per-row BEFORE aggregation.
    /// Evaluated after pre_enrichment. Creates new columns that can be referenced by aggregations.
    /// Uses the same expression syntax as post_aggregation.
    #[serde(default)]
    pub pre_aggregation: Vec<PostAggExpression>,
    /// Post-aggregation column transforms: run AFTER window_flush on grouped output.
    /// Use `ff3_encrypt` here — encrypting ~10K grouped rows vs ~1M raw rows.
    #[serde(default)]
    pub post_column_transforms: Vec<ColumnTransform>,
    /// Post-aggregation derived columns: arithmetic expressions evaluated on flushed RecordBatch
    /// columns after window aggregation and JOIN enrichment. Supports column references,
    /// arithmetic (+, -, *, /), numeric literals, and IF(cond, then, else).
    #[serde(default)]
    pub post_aggregation: Vec<PostAggExpression>,
}

/// Post-aggregation derived column expression.
/// Evaluated on the flushed RecordBatch after aggregation and JOINs.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostAggExpression {
    /// Output column name.
    pub column: String,
    /// Expression string. Can reference other aggregated/joined column names.
    /// Examples: "fl_total_bytes - fl_total_opportunistic_bytes"
    ///           "fl_total_bytes * 8.0 / fl_bits_per_sym"
    ///           "IF(fl_bits_per_sym > 0, fl_total_bytes * 8.0 / fl_bits_per_sym, 0)"
    pub expr: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WindowConfig {
    #[serde(rename = "type")]
    pub window_type: String,
    pub size: String,
    /// Slide duration for hop windows (e.g., "30s"). Ignored for tumbling.
    #[serde(default)]
    pub slide: Option<String>,
    #[serde(default)]
    pub watermark_tolerance: Option<String>,
    #[serde(default)]
    pub timestamp_field: Option<String>,
    #[serde(default)]
    pub timestamp_expr: Option<String>,
    /// Idle partition timeout in seconds. A partition receiving no records for this duration
    /// is excluded from the global watermark calculation, allowing windows to close.
    /// Default: "30s"
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout: String,
    #[serde(default)]
    pub group_by: Vec<String>,
    #[serde(default)]
    pub aggregations: Vec<AggregationSpec>,
    /// Optional: JOIN with another source within the window (legacy — use `joins` instead)
    #[serde(default)]
    pub join: Option<WindowJoinConfig>,
    /// Unified JOIN config — supports 1..N stream and dimension JOINs
    #[serde(default)]
    pub joins: Vec<JoinConfig>,
    /// Maximum number of open (unflushed) windows per partition before force-flush.
    /// Default: 5. Higher values tolerate more out-of-order data but use more memory.
    #[serde(default = "default_max_open_windows")]
    pub max_open_windows: usize,
    /// Eager evaluation: emit a snapshot of ALL accumulated data every slide interval,
    /// even when windows haven't closed by watermark yet. This enables immediate
    /// correlation during warmup instead of waiting for the full window to fill.
    /// Default: auto (true for sliding windows, false for tumbling).
    #[serde(default)]
    pub eager_eval: Option<bool>,
    /// Optional per-key closing. When set, a group is emitted as soon as its
    /// key's watermark passes the window end, instead of waiting for the
    /// global watermark. The global rule still closes whatever is left.
    #[serde(default)]
    pub key_watermark: Option<KeyWatermarkConfig>,
}

/// Per-key watermark for early, per-group window emission.
///
/// Each row carries `field`: a timestamp before which every row for that key
/// has already arrived. Once a key's watermark reaches a window's end, that
/// key's groups in the window are final and are emitted on the next
/// `emit_interval`, all ready groups together.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct KeyWatermarkConfig {
    /// Columns identifying the key. Must be a subset of `group_by`.
    pub columns: Vec<String>,
    /// Per-row "this key is complete before here" timestamp (epoch s or ms).
    pub field: String,
    /// How often ready groups are emitted, all together (e.g. "60s").
    #[serde(default = "default_key_emit_interval")]
    pub emit_interval: String,
    /// How long a key's watermark must hold before it counts. Covers rows of
    /// one report that arrive in different batches or partitions.
    #[serde(default = "default_key_ready_delay")]
    pub ready_delay: String,
    /// Forget keys with no update for this long (memory bound).
    #[serde(default = "default_key_idle_evict")]
    pub idle_evict: String,
    /// Optional column splitting a key into lanes (e.g. separate input streams
    /// that each stamp their own timestamp). Each lane keeps its own
    /// watermark and the key is ready only when its slowest lane is. Rows
    /// with a null lane share one default lane.
    #[serde(default)]
    pub lane_field: Option<String>,
    /// A lane with no update for this long stops holding its key back.
    #[serde(default = "default_key_lane_idle")]
    pub lane_idle: String,
}

impl KeyWatermarkConfig {
    pub fn emit_interval_secs(&self) -> u64 { parse_duration_secs(&self.emit_interval) }
    pub fn ready_delay_secs(&self) -> u64 { parse_duration_secs(&self.ready_delay) }
    pub fn idle_evict_secs(&self) -> u64 { parse_duration_secs(&self.idle_evict) }
    pub fn lane_idle_secs(&self) -> u64 { parse_duration_secs(&self.lane_idle) }
}

fn default_key_emit_interval() -> String { "60s".into() }
fn default_key_ready_delay() -> String { "10s".into() }
fn default_key_idle_evict() -> String { "1h".into() }
fn default_key_lane_idle() -> String { "5m".into() }

impl WindowConfig {
    /// Parse window size as seconds.
    pub fn size_secs(&self) -> u64 {
        parse_duration_secs(&self.size)
    }

    /// Parse slide duration as seconds (falls back to size for tumbling).
    pub fn slide_secs(&self) -> u64 {
        self.slide.as_deref().map(parse_duration_secs).unwrap_or_else(|| self.size_secs())
    }

    /// Parse watermark tolerance as seconds (default 0).
    pub fn watermark_tolerance_secs(&self) -> i64 {
        self.watermark_tolerance.as_deref()
            .map(|s| parse_duration_secs(s) as i64)
            .unwrap_or(0)
    }

    /// Parse idle timeout as seconds.
    pub fn idle_timeout_secs(&self) -> u64 {
        parse_duration_secs(&self.idle_timeout)
    }

    /// Is this a tumbling window? (size == slide)
    pub fn is_tumbling(&self) -> bool {
        self.window_type.eq_ignore_ascii_case("tumbling")
    }

    /// Whether eager evaluation is enabled.
    /// Defaults to true for sliding windows, false for tumbling.
    pub fn eager_eval(&self) -> bool {
        self.eager_eval.unwrap_or_else(|| !self.is_tumbling())
    }

    /// Resolve all JOINs — merges legacy `join:` into `joins:` for backward compat.
    /// Returns the unified list of JoinConfig entries.
    pub fn resolved_joins(&self) -> Vec<JoinConfig> {
        let mut all = self.joins.clone();
        // Auto-wrap legacy `join:` into the unified list
        if let Some(ref legacy) = self.join {
            all.insert(0, JoinConfig {
                alias: Some(legacy.source.clone()),
                source_type: "stream".into(),
                join_type: legacy.join_type.clone(),
                on: legacy.on.clone(),
                select: legacy.select.clone(),
                dedup: legacy.dedup.clone(),
                source: Some(legacy.source.clone()),
                project: None, dataset: None, table: None,
                query: None, key: None, refresh_interval: None,
                startup_timeout: None,
                location: None,
                column_types: Default::default(),
            });
        }
        all
    }
}

fn default_max_open_windows() -> usize { 5 }
fn default_idle_timeout() -> String { "30s".into() }

/// Pre-aggregation column transform (applied before GROUP BY).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ColumnTransform {
    /// Source column name from the input record.
    pub source: String,
    /// Output column name (defaults to source if omitted).
    #[serde(default)]
    pub output: Option<String>,
    /// Transform operations applied in order.
    /// Supported: "lowercase", "uppercase", "strip_colons", "split_index(delim, idx)"
    pub ops: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AggregationSpec {
    pub column: String,
    pub function: String,
    #[serde(default)]
    pub expr: Option<String>,
    #[serde(default)]
    pub output: Option<String>,
    /// Weight column for `weighted_avg` function.
    /// Result = SUM(column * weight_column) / SUM(column).
    #[serde(default)]
    pub weight_column: Option<String>,
}

/// Multi-topic stream JOIN within a window (legacy single-join config).
/// Kept for backward compatibility — auto-wrapped into `joins: [...]`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WindowJoinConfig {
    /// Source alias to JOIN with
    pub source: String,
    /// JOIN type (inner, left, right)
    #[serde(default = "default_join_type")]
    pub join_type: String,
    /// JOIN condition — key pairs
    pub on: Vec<JoinKeyPair>,
    /// Columns to bring from the joined source
    #[serde(default)]
    pub select: Vec<String>,
    /// Dedup strategy for the joined source: "latest" picks the last record per key per window
    #[serde(default)]
    pub dedup: Option<String>,
}

/// Unified JOIN config — supports both stream JOINs and BQ dimension JOINs.
///
/// - `type: stream` — secondary Kafka consumer populates lookup table continuously
/// - `type: dimension` — periodic BQ query populates lookup table at refresh intervals
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JoinConfig {
    /// Human-readable alias (e.g., "ndr", "terminal_meta")
    #[serde(default)]
    pub alias: Option<String>,
    /// Join source type: "stream" (Kafka) or "dimension" (BigQuery)
    #[serde(rename = "type", default = "default_join_source_type")]
    pub source_type: String,
    /// JOIN type: "left" (default) or "inner" (TBD)
    #[serde(default = "default_join_type")]
    pub join_type: String,
    /// JOIN condition — key pairs (for stream joins and simple dimension joins)
    #[serde(default)]
    pub on: Vec<JoinKeyPair>,
    /// Columns to bring from the joined source
    #[serde(default)]
    pub select: Vec<String>,
    /// Dedup strategy: "latest" (stream only)
    #[serde(default)]
    pub dedup: Option<String>,

    // ─── Stream-specific ───
    /// Kafka source alias/topic_id (matches a `sources:` entry)
    #[serde(default)]
    pub source: Option<String>,

    // ─── Dimension-specific (BigQuery) ───
    /// GCP project for BQ queries
    #[serde(default)]
    pub project: Option<String>,
    /// BQ dataset name
    #[serde(default)]
    pub dataset: Option<String>,
    /// BQ table name
    #[serde(default)]
    pub table: Option<String>,
    /// Custom SQL query (if omitted, SELECT {select} FROM `{project}.{dataset}.{table}`)
    #[serde(default)]
    pub query: Option<String>,
    /// Composite key config for dimension joins
    #[serde(default)]
    pub key: Option<DimensionKeyConfig>,
    /// How often to re-query BQ (e.g., "5m", "1h", "1d")
    #[serde(default)]
    pub refresh_interval: Option<String>,
    /// Timeout for initial BQ load at startup (default: 60s)
    #[serde(default)]
    pub startup_timeout: Option<String>,
    /// BQ dataset location (e.g., "us-east4", "US"). Required for pagination
    /// of large dimension tables in regional datasets.
    #[serde(default)]
    pub location: Option<String>,
    /// Explicit Arrow type overrides for `select:` columns whose BQ dimension schema
    /// stores values with the wrong type (e.g., integer IDs stored as STRING).
    /// Keys: column name (matches `select:` entry). Values: Arrow type string:
    /// "int64", "int32", "float64", "utf8".
    ///
    /// When set, `load_dimension` uses this type instead of the BQ-inferred type
    /// when calling `set_column_types`. The `enrich()` function already has parse
    /// arms for (Int64, Utf8) and (Float64, Utf8), so string-valued BQ cells are
    /// converted to the declared numeric type at enrich time — no SQL CAST needed.
    #[serde(default)]
    pub column_types: std::collections::HashMap<String, String>,
}

impl JoinConfig {
    /// Is this a stream (Kafka) join?
    pub fn is_stream(&self) -> bool {
        self.source_type.eq_ignore_ascii_case("stream")
    }

    /// Is this a dimension (BigQuery) join?
    pub fn is_dimension(&self) -> bool {
        self.source_type.eq_ignore_ascii_case("dimension")
    }

    /// Refresh interval in seconds (dimension joins only).
    pub fn refresh_interval_secs(&self) -> u64 {
        self.refresh_interval.as_deref().map(parse_duration_secs).unwrap_or(300)
    }

    /// Startup timeout in seconds.
    pub fn startup_timeout_secs(&self) -> u64 {
        self.startup_timeout.as_deref().map(parse_duration_secs).unwrap_or(60)
    }

    /// Build the BQ SQL query string.
    pub fn bq_query_sql(&self) -> String {
        if let Some(ref q) = self.query {
            // Expand {project}, {dataset}, {table} placeholders
            let mut sql = q.clone();
            if let Some(ref p) = self.project { sql = sql.replace("{project}", p); }
            if let Some(ref d) = self.dataset { sql = sql.replace("{dataset}", d); }
            if let Some(ref t) = self.table { sql = sql.replace("{table}", t); }
            sql
        } else {
            // Auto-generate: SELECT select_cols FROM `project.dataset.table`
            let cols = if self.select.is_empty() { "*".to_string() } else {
                // Include key fields + select fields
                let mut all_cols: Vec<String> = Vec::new();
                let ek = self.effective_key();
                all_cols.extend(ek.dimension_fields.clone());
                for s in &self.select {
                    if !all_cols.contains(s) { all_cols.push(s.clone()); }
                }
                all_cols.join(", ")
            };
            format!("SELECT {} FROM `{}.{}.{}`",
                cols,
                self.project.as_deref().unwrap_or(""),
                self.dataset.as_deref().unwrap_or(""),
                self.table.as_deref().unwrap_or(""),
            )
        }
    }

    /// Effective alias for logging.
    pub fn effective_alias(&self) -> String {
        self.alias.clone().unwrap_or_else(|| {
            if self.is_stream() {
                self.source.clone().unwrap_or_else(|| "stream".into())
            } else {
                self.table.clone().unwrap_or_else(|| "dimension".into())
            }
        })
    }

    /// Get effective DimensionKeyConfig, auto-deriving from `on` pairs if not explicitly set.
    /// `on.right` = BQ dimension field, `on.left` = stream field.
    pub fn effective_key(&self) -> DimensionKeyConfig {
        if let Some(ref key) = self.key {
            key.clone()
        } else {
            // Auto-derive from `on` pairs
            DimensionKeyConfig {
                dimension_fields: self.on.iter().map(|p| p.right.clone()).collect(),
                stream_fields: self.on.iter().map(|p| p.left.clone()).collect(),
                separator: ":".to_string(),
            }
        }
    }
}

/// Composite key config for dimension JOINs.
///
/// The join key is built by concatenating 1..N fields with a separator.
/// Example: `dimension_fields: [terminal_id, mac_address]` with separator ":"
/// produces key "T1001:aabbccdd".
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DimensionKeyConfig {
    /// Fields from the BQ result to concatenate into the join key
    pub dimension_fields: Vec<String>,
    /// Corresponding fields from the stream record to concatenate
    pub stream_fields: Vec<String>,
    /// Separator between fields (default: ":")
    #[serde(default = "default_key_separator")]
    pub separator: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JoinKeyPair {
    pub left: String,
    pub right: String,
}

fn default_join_type() -> String { "left".into() }
fn default_join_source_type() -> String { "stream".into() }
fn default_key_separator() -> String { ":".into() }

// ─── Output Config ───

/// Output sink configuration.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OutputConfig {
    #[serde(default = "default_output_format")]
    pub format: String,
    /// GCS bucket for *Flex output. Optional — omit to skip GCS writes.
    #[serde(default)]
    pub gcs_bucket: Option<String>,
    #[serde(default = "default_compress")]
    pub compress: String,
    /// Shard file format written: `shd4` (the default). `shd3` keeps writing the
    /// older format for internal datasets that still use it; readers accept both.
    #[serde(default)]
    pub shard_format: Option<String>,
    #[serde(default)]
    pub base_name: Option<String>,
    #[serde(default)]
    pub static_columns: Vec<ColumnTypeSpec>,
    #[serde(default)]
    pub temporal_columns: Vec<ColumnTypeSpec>,

    // ─── Shard timing ───
    /// Wall-clock duration covered by one *Flex shard file (e.g., "60s", "300s", "3600s").
    /// Shorter = lower latency, more files. Longer = fewer files, higher latency.
    /// Default: "60s" (1 minute)
    #[serde(default = "default_shard_period")]
    pub shard_period: String,
    /// Data frequency from the source (e.g., "10s" for statpush).
    /// Used to compute epochs_per_shard = shard_period / epoch_interval.
    /// Default: "10s"
    #[serde(default = "default_epoch_interval")]
    pub epoch_interval: String,
    /// When to write the shard: "on_close" (when period ends) or "rolling" (append each epoch).
    /// Default: "on_close"
    #[serde(default = "default_flush_mode")]
    pub flush_mode: String,
    /// Grace period after the shard boundary before flushing.
    /// Late-arriving records within this window are still included in the shard.
    /// Default: "10s"
    #[serde(default = "default_allowed_lateness")]
    pub allowed_lateness: String,

    // ─── Manifest ───
    /// Streaming manifest configuration. If present, a per-table manifest is written.
    #[serde(default)]
    pub manifest: Option<ManifestConfig>,

    // ─── Partition merge ───
    /// Merge all partition outputs into a single file per window.
    /// When true, partition files are combined in-process before writing to GCS.
    /// A `_partition` metadata column is added for traceability.
    /// Default: false (one file per partition per window)
    #[serde(default)]
    pub merge_partitions: bool,

    /// Derived columns computed from existing columns in the output batch.
    /// Applied as post-processing before *Flex encoding.
    /// E.g., `{ output: ts_year, expr: "YEAR(win_end)" }`
    #[serde(default)]
    pub derived_columns: Vec<DeriveConfig>,

    // ─── GFB Geometry (spatial output) ───
    /// Geometry configuration for GFB output. Required when format = "gfb".
    #[serde(default)]
    pub geometry: Option<GeometryConfig>,

    /// Entity identity column name (e.g., "macaddress").
    /// Used for GFB entity tracking across streaming shards. H3F defaults to
    /// `h3_cell_id`; DGF always keys on `_dg_cell_id` (see `dgf`).
    #[serde(default)]
    pub entity_key: Option<String>,

    // ─── Cell formats (H3F, DGF) ───
    /// DGF output (`format: dgf`): the input column holding the DGGRID cell id,
    /// and the cells' geometry dataset named in the manifest.
    #[serde(default)]
    pub dgf: Option<DgfOutputConfig>,
    /// H3F output (`format: h3f`): the cells' geometry named in the manifest.
    #[serde(default)]
    pub h3f: Option<H3fOutputConfig>,

    /// BigQuery Storage Write API sink configuration. Optional — omit to skip BQ writes.
    #[serde(default)]
    pub bq_sink: Option<crate::sink::bq_writer::BqSinkConfig>,

    /// Late record handling. Default: false (off).
    /// When false: records with event_ts < current shard start are gracefully dropped.
    /// When true: late records are accumulated for a full epoch and written as a single
    /// `-late/` shard file per epoch, without overwriting previously flushed shards.
    #[serde(default)]
    pub late_records: Option<bool>,
}

// GeometryConfig is now defined in flex-format (single source of truth)
pub use flex_format::encode::GeometryConfig;

// PositionColumns is now defined in flex-format (single source of truth)
pub use flex_format::encode::PositionColumns;

/// The entity key of DGF output: every DGF reader (flex-format, FlexDB,
/// flexdb-wasm, Globe Trotter) looks up the cell by this column, UInt64.
pub const DGF_CELL_ID: &str = "_dg_cell_id";

/// `output.dgf` — DGF (DGGRID polygon cell) output.
///
/// FlexStream does not compute DGGRID cells: each row must carry its cell id,
/// read from `cell_id_column` and written as `_dg_cell_id` (UInt64).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct DgfOutputConfig {
    /// Input column holding the DGGRID cell id (integer). Default `_dg_cell_id`.
    /// Renamed to `_dg_cell_id` and coerced to uint64 before encoding.
    #[serde(default)]
    pub cell_id_column: Option<String>,
    /// DGF dataset manifest with the cells' base and mesh (e.g.
    /// `/data/grid/pressure_grid.manifest.json`). Written as the streaming
    /// manifest's top-level `grid`; viewers use it as the default cell geometry.
    #[serde(default)]
    pub grid: Option<String>,
}

/// `output.h3f` — H3F output: where a viewer finds the cells' geometry. Both
/// are passed through to the streaming manifest (FlexDB ignores them).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct H3fOutputConfig {
    /// H3F dataset manifest with the cells' base and mesh (manifest `grid`).
    #[serde(default)]
    pub grid: Option<String>,
    /// Tiled H3 mesh directory (manifest `mesh`), as virtual H3 layers use.
    #[serde(default)]
    pub mesh: Option<String>,
}

/// Streaming manifest configuration — time grains, TTL, and optional base file.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ManifestConfig {
    /// TTL for live (streaming) epoch files (e.g. "1h", "30m").
    pub live_ttl: String,
    /// Time grain for merged (compacted) files (e.g. "1h" → 3600s).
    pub merged_interval: String,
    /// TTL for merged files (e.g. "24h", "7d").
    pub merged_ttl: String,
    /// Base file path for spatial formats (H3F, GFB). null for MFB.
    #[serde(default)]
    pub base: Option<String>,
}

impl OutputConfig {
    /// Parse shard_period as seconds.
    pub fn shard_period_secs(&self) -> u64 {
        parse_duration_secs(&self.shard_period)
    }

    /// Parse epoch_interval as seconds.
    pub fn epoch_interval_secs(&self) -> u64 {
        parse_duration_secs(&self.epoch_interval)
    }

    /// Number of epochs per shard file.
    pub fn epochs_per_shard(&self) -> u64 {
        let shard = self.shard_period_secs();
        let epoch = self.epoch_interval_secs();
        if epoch == 0 { return 1; }
        shard / epoch
    }

    /// Parse allowed_lateness as seconds.
    pub fn allowed_lateness_secs(&self) -> i64 {
        parse_duration_secs(&self.allowed_lateness) as i64
    }

    pub fn late_records_enabled(&self) -> bool {
        self.late_records.unwrap_or(false)
    }

    /// The shard file format to write (`shard_format`; SHD4 when unset).
    pub fn shard_version(&self) -> anyhow::Result<flex_format::encode::ShardVersion> {
        self.shard_format.as_deref().map_or(Ok(Default::default()), flex_format::encode::ShardVersion::parse)
    }

    /// Formats FlexStream writes as *Flex shards (with a streaming manifest).
    pub const FLEX_FORMATS: &'static [&'static str] = &["mfb", "gfb", "h3f", "dgf"];

    /// Formats the multi-epoch shard assembler can write.
    pub const MULTI_EPOCH_FORMATS: &'static [&'static str] = &["gfb", "mfb", "h3f", "dgf"];

    /// The *Flex format written (`format`), or an error for any other value.
    pub fn flex_format(&self) -> anyhow::Result<flex_format::encode::FlexFormat> {
        use flex_format::encode::FlexFormat;
        Ok(match self.format.as_str() {
            "mfb" => FlexFormat::Mfb,
            "gfb" => FlexFormat::Gfb,
            "h3f" => FlexFormat::H3f,
            "dgf" => FlexFormat::Dgf,
            other => anyhow::bail!("Unsupported output format: {other} (expected one of {:?})", Self::FLEX_FORMATS),
        })
    }

    /// DGF: the input column the cell id is read from (`dgf.cell_id_column`,
    /// default `_dg_cell_id`).
    pub fn dgf_cell_id_column(&self) -> &str {
        self.dgf.as_ref().and_then(|d| d.cell_id_column.as_deref()).unwrap_or(DGF_CELL_ID)
    }

    /// The static columns written: `static_columns`, plus for DGF the
    /// `_dg_cell_id` key (uint64, renamed from `dgf.cell_id_column`) when the
    /// config does not declare it — so every write path renames, coerces and
    /// stores it, and the manifest lists it.
    pub fn output_static_columns(&self) -> Vec<ColumnTypeSpec> {
        let mut cols = self.static_columns.clone();
        if self.format == "dgf" {
            let input = self.dgf_cell_id_column();
            let source = (input != DGF_CELL_ID).then(|| input.to_string());
            match cols.iter_mut().find(|c| c.name == DGF_CELL_ID) {
                Some(spec) => {
                    if spec.source.is_none() {
                        spec.source = source;
                    }
                }
                None => cols.insert(0, ColumnTypeSpec { name: DGF_CELL_ID.into(), col_type: "uint64".into(), source }),
            }
        }
        cols
    }

    /// Every declared column, static then temporal (`output_static_columns`):
    /// the renames and types applied before encoding.
    pub fn declared_columns(&self) -> Vec<ColumnTypeSpec> {
        let mut cols = self.output_static_columns();
        cols.extend(self.temporal_columns.iter().cloned());
        cols
    }

    /// Whether files hold several epochs: a supported format, more than one
    /// epoch per shard, and `merge_partitions` (the assembler runs in the merge
    /// writer; without it every partition writes one file per epoch window).
    /// The assembler gate and the manifest's `shardEpochs`/`shardInterval`
    /// both use this, so the manifest describes the files actually written.
    pub fn multi_epoch_shards(&self) -> bool {
        self.merge_partitions
            && Self::MULTI_EPOCH_FORMATS.contains(&self.format.as_str())
            && self.epochs_per_shard() > 1
    }

    /// Reject output settings that would fail or write unreadable files.
    pub fn validate(&self) -> anyhow::Result<()> {
        self.shard_version()?;
        self.validate_cell_formats()?;
        if self.multi_epoch_shards() {
            let epochs = format!(
                "{} epochs per shard (shard_period {} / epoch_interval {})",
                self.epochs_per_shard(), self.shard_period, self.epoch_interval,
            );
            // Readers join adjacent files by the entity key; MFB has no default.
            if self.format == "mfb" {
                let Some(key) = self.entity_key.as_deref() else {
                    anyhow::bail!(
                        "output: mfb with {epochs} requires entity_key — rows are stored per entity per epoch. \
                         Set entity_key, or set shard_period equal to epoch_interval for one epoch per file"
                    );
                };
                if !self.static_columns.iter().chain(&self.temporal_columns).any(|c| c.name == key) {
                    anyhow::bail!("output: mfb entity_key '{key}' must be declared in static_columns");
                }
            }
            // Multi-epoch MFB/H3F/DGF files hold only the declared columns (plus the entity key).
            if self.format != "gfb" && self.static_columns.is_empty() && self.temporal_columns.is_empty() {
                anyhow::bail!(
                    "output: {} with {epochs} writes only declared columns — declare static_columns/temporal_columns",
                    self.format,
                );
            }
        }
        Ok(())
    }

    /// `dgf:` / `h3f:` sections, and DGF's cell id: it must come from the data.
    fn validate_cell_formats(&self) -> anyhow::Result<()> {
        if self.dgf.is_some() && self.format != "dgf" {
            anyhow::bail!("output.dgf applies to format: dgf only (format is {})", self.format);
        }
        if self.h3f.is_some() && self.format != "h3f" {
            anyhow::bail!("output.h3f applies to format: h3f only (format is {})", self.format);
        }
        if self.format != "dgf" {
            return Ok(());
        }
        let input = self.dgf_cell_id_column();
        if input.trim().is_empty() {
            anyhow::bail!("output: dgf.cell_id_column is empty — name the input column holding the DGGRID cell id");
        }
        if let Some(key) = self.entity_key.as_deref().filter(|k| *k != DGF_CELL_ID) {
            anyhow::bail!(
                "output: dgf keys cells on '{DGF_CELL_ID}' (the column every DGF reader looks up), not entity_key '{key}'. \
                 Remove entity_key and name the input column with dgf.cell_id_column: {key}"
            );
        }
        if self.geometry.is_some() {
            anyhow::bail!(
                "output: dgf does not compute DGGRID cells from positions — remove geometry; each row must carry its \
                 cell id (dgf.cell_id_column, default '{DGF_CELL_ID}')"
            );
        }
        if self.temporal_columns.iter().any(|c| c.name == DGF_CELL_ID || c.source.as_deref() == Some(input)) {
            anyhow::bail!("output: dgf cell id '{DGF_CELL_ID}' identifies the cell in every epoch — declare it in static_columns, not temporal_columns");
        }
        if let Some(spec) = self.static_columns.iter().find(|c| c.name == DGF_CELL_ID) {
            if !matches!(spec.col_type.as_str(), "uint64" | "u64") {
                anyhow::bail!("output: dgf cell id '{DGF_CELL_ID}' must be type uint64 (declared {})", spec.col_type);
            }
            let explicit = self.dgf.as_ref().and_then(|d| d.cell_id_column.as_deref());
            if let (Some(src), Some(col)) = (spec.source.as_deref(), explicit) {
                if src != col {
                    anyhow::bail!(
                        "output: dgf cell id source is ambiguous — static column '{DGF_CELL_ID}' has source '{src}' \
                         but dgf.cell_id_column is '{col}'"
                    );
                }
            }
        } else if self.static_columns.iter().any(|c| c.name == input) {
            anyhow::bail!(
                "output: dgf.cell_id_column '{input}' is also declared as a static column — the cell id is written as \
                 '{DGF_CELL_ID}'; declare it as {{ name: {DGF_CELL_ID}, source: {input}, type: uint64 }} or remove the declaration"
            );
        }
        Ok(())
    }
}

// ColumnTypeSpec is now defined in flex-format (single source of truth)
pub use flex_format::encode::ColumnTypeSpec;

fn default_output_format() -> String { "mfb".into() }
fn default_compress() -> String { "gzip".into() }
fn default_shard_period() -> String { "60s".into() }
fn default_epoch_interval() -> String { "10s".into() }
fn default_flush_mode() -> String { "on_close".into() }
fn default_allowed_lateness() -> String { "10s".into() }

/// Parse a duration string like "60s", "5m", "1h" into seconds.
pub fn parse_duration_secs(s: &str) -> u64 {
    let s = s.trim();
    if s.ends_with('s') {
        s.trim_end_matches('s').parse().unwrap_or(60)
    } else if s.ends_with('m') {
        s.trim_end_matches('m').parse::<u64>().unwrap_or(1) * 60
    } else if s.ends_with('h') {
        s.trim_end_matches('h').parse::<u64>().unwrap_or(1) * 3600
    } else {
        s.parse().unwrap_or(60)
    }
}

// ─── Loopback Config (Kafka re-publish) ───

/// Kafka loopback — re-publish flattened data for downstream consumers.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LoopbackConfig {
    #[serde(default)]
    pub table: Option<String>,
    /// Opaque environment string passed through to the registered
    /// [`flexstream_kafka_client::KafkaAuthProvider`] (see [`SourceConfig::env`]).
    pub env: String,
    pub topic_id: String,
    pub topic_name: String,
    #[serde(default = "default_format")]
    pub format: String,
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub batch_size: Option<u64>,
    #[serde(default)]
    pub linger_ms: Option<u64>,
    #[serde(default)]
    pub acks: Option<String>,
    #[serde(default)]
    pub max_in_flight: Option<u64>,
    #[serde(default)]
    pub buffer_memory_bytes: Option<u64>,
    /// Producer queue depth in messages. Default: the kafka-client's 5M.
    #[serde(default)]
    pub queue_max_messages: Option<u64>,
    /// Path to the exact Avro schema JSON file for this topic.
    /// When set, records are serialized against this schema (not auto-generated).
    #[serde(default)]
    pub avro_schema_path: Option<String>,
    /// Optional row filter predicate applied before publishing.
    /// Only rows matching this condition are sent to the topic.
    /// Format: "column op value" (e.g., "is_rl_burst_err_count = 0", "bsid IS NOT NULL").
    #[serde(default)]
    pub filter: Option<String>,
    /// Int64 columns to convert to Avro timestamp-millis at publish time.
    /// Mirrors the BQ sink's timestamp_columns — conversion is sink-only, batch is never modified.
    #[serde(default)]
    pub timestamp_columns: Vec<crate::sink::bq_writer::TimestampColumnConfig>,
    /// Column whose value is used as the Kafka message key (UTF-8 bytes).
    /// When absent, messages are produced with a null key.
    #[serde(default)]
    pub key_column: Option<String>,
    /// Native Kafka property passthrough and TLS override. See [`crate::config::kafka`].
    #[serde(default, deserialize_with = "crate::config::kafka::optional_block")]
    pub kafka: crate::config::kafka::KafkaOverrides,
}

impl LoopbackConfig {
    /// The rdkafka producer config for this loopback: the auth provider's
    /// connection with the `kafka:` block applied, then the producer settings.
    /// Every loopback producer goes through here.
    pub fn client_config(
        &self,
        conn: &flexstream_kafka_client::KafkaConnectionConfig,
    ) -> rdkafka::config::ClientConfig {
        flexstream_kafka_client::build_producer_config(&self.kafka.apply(conn), &self.producer_config())
    }

    /// Build a [`KafkaTarget`] for this loopback, carrying resolved credentials
    /// so a token-minting provider can authenticate.
    pub fn target(&self, auth: &ResolvedAuth) -> flexstream_kafka_client::KafkaTarget {
        flexstream_kafka_client::KafkaTarget {
            role: Some(flexstream_kafka_client::KafkaRole::Loopback),
            env: self.env.clone(),
            stream_id: Some(self.topic_id.clone()),
            topic: Some(self.topic_name.clone()),
            username: Some(auth.username.clone()),
            password: Some(auth.password.clone()),
        }
    }

    /// Producer tuning config for this loopback, applying per-loopback overrides
    /// on top of the shared client defaults.
    pub fn producer_config(&self) -> flexstream_kafka_client::KafkaProducerConfig {
        let d = flexstream_kafka_client::KafkaProducerConfig::default();
        flexstream_kafka_client::KafkaProducerConfig {
            compression: self.compression.clone().unwrap_or(d.compression),
            batch_size_bytes: self.batch_size.unwrap_or(d.batch_size_bytes),
            linger_ms: self.linger_ms.unwrap_or(d.linger_ms),
            acks: self.acks.clone().unwrap_or(d.acks),
            max_in_flight: self.max_in_flight.unwrap_or(d.max_in_flight),
            buffer_memory_bytes: self.buffer_memory_bytes.unwrap_or(d.buffer_memory_bytes),
            queue_max_messages: self.queue_max_messages.unwrap_or(d.queue_max_messages),
            extra: self.kafka.producer.clone(),
        }
    }
}

    /// Provide a unified configuration interface for the raw byte interceptor logic.
    /// This bypasses standard translation to dump the binary Kafka trace before decoding over Avro.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InterceptorConfig {
    #[serde(default)]
    pub enabled: bool,
    pub bucket_path: String,
    /// Total duration to dump data (e.g. "5m")
    pub duration: String,
    /// Duration per file (e.g. "1m")
    pub file_period: String,
}

/// Checkpoint configuration for two-tier state recovery.
///
/// - **Tier 1 (boundary_snapshots):** After every window flush, snapshot LAG state +
///   GFB position cache to GCS. Cost: < 500ms. Covers unexpected crashes.
/// - **Tier 2 (window_state):** On SIGTERM, encode window accumulators as MFB for
///   full recovery. Covers planned restarts and GKE maintenance.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CheckpointConfig {
    /// Enable checkpointing (default: true when config present).
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// GCS path for checkpoint files. Configurable per pipeline for cross-bucket sharding.
    /// Supports `{pipeline}` placeholder. Example: "gs://my-checkpoints/{pipeline}"
    pub gcs_path: String,
    /// Ignore checkpoints older than this (hours). Default: 1.
    #[serde(default = "default_max_age_hours")]
    pub max_age_hours: u64,
    /// Tier 1: snapshot LAG + GFB cache at every window flush boundary. Default: true.
    #[serde(default = "default_enabled")]
    pub boundary_snapshots: bool,
    /// Tier 2: include window accumulator state (as MFB) in SIGTERM snapshots. Default: true.
    #[serde(default = "default_enabled")]
    pub window_state: bool,
}

impl CheckpointConfig {
    /// Resolve the GCS path, expanding `{pipeline}` placeholder.
    pub fn resolved_gcs_path(&self, pipeline_name: &str) -> String {
        self.gcs_path.replace("{pipeline}", pipeline_name)
    }
}

fn default_max_age_hours() -> u64 { 1 }

// ─── Monitoring Config ───

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MonitoringConfig {
    #[serde(default)]
    pub prometheus: Option<PrometheusConfig>,
}

/// Prometheus scrape endpoint configuration.
///
/// When running on GKE with Google Managed Prometheus (GMP),
/// deploy a PodMonitoring CRD pointing to this port/path.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PrometheusConfig {
    /// HTTP port for the /metrics endpoint (default: 9090).
    #[serde(default = "default_metrics_port")]
    pub port: u16,
    /// Enable/disable the metrics endpoint (default: true).
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Scrape path (default: /metrics). Rarely changed.
    #[serde(default = "default_metrics_path")]
    pub path: String,
}

fn default_metrics_port() -> u16 { 9090 }
fn default_enabled() -> bool { true }
fn default_metrics_path() -> String { "/metrics".to_string() }

// ─── Debug Printing ───

/// Print a human-readable summary of the compiled transform plan.
pub fn print_transform_plan(config: &PipelineConfig) {
    info!("Pipeline: {} v{}", config.name, config.version);
    info!("  Source: {} ({})", config.source.topic_name, config.source.source_type);

    if !config.sources.is_empty() {
        for s in &config.sources {
            info!("  Additional Source: {} (alias: {:?})", s.topic_name, s.alias);
        }
    }

    if !config.union_sources.is_empty() {
        info!("  UNION enabled: {}", config.union_enabled);
        for (i, s) in config.union_sources.iter().enumerate() {
            info!("  UNION Source [{}]: {} ({})", i + 1, s.topic_name, s.source_type);
        }
        if !config.union_enabled {
            info!("  ⚠ union_sources configured but union_enabled is false — UNION will be skipped");
        }
    }

    if let Some(ref t) = config.transform {
        info!("  Transform (Level 1):");
        info!("    Avro fields: {}", t.avro_fields.len());
        if let Some(ref m) = t.map_extract {
            info!("    MAP extract from '{}': {} columns", m.source, m.columns.len());
        }
        for u in &t.json_unnest {
            info!("    JSON unnest '{}': {} → {} columns", u.name, u.array_path, u.columns.len());
        }
        for l in &t.lag {
            info!("    LAG on {:?}: {} delta columns", l.key, l.columns.len());
        }
        info!("    Derived columns: {}", t.derive.len());
    }

    if let Some(ref p) = config.processing {
        info!("  Processing (Level 2):");
        info!("    Window: {} {} (tolerance: {:?})", p.window.window_type, p.window.size, p.window.watermark_tolerance);
        if !p.window.is_tumbling() {
            info!("    Slide: {:?}", p.window.slide);
        }
        info!("    Group by: {:?} ({} keys)", p.window.group_by, p.window.group_by.len());
        info!("    Aggregations: {}", p.window.aggregations.len());
        if !p.column_transforms.is_empty() {
            info!("    Column transforms: {}", p.column_transforms.len());
        }
        if let Some(ref j) = p.window.join {
            info!("    JOIN: {} {} on {:?}", j.join_type, j.source, j.on);
        }
    }

    info!("  Output: {} → {}", config.output.format, config.output.gcs_bucket.as_deref().unwrap_or("(none)"));

    if !config.loopback.is_empty() {
        for l in &config.loopback {
            info!("  Loopback: {:?} → {}", l.table, l.topic_name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_custom_factory(
        _config: &serde_yaml::Value,
        _deps: &crate::engine::stage_factory::ExecutorDependencies,
    ) -> anyhow::Result<Box<dyn crate::engine::stage::Stage>> {
        anyhow::bail!("dummy factory — construction not exercised in this test")
    }

    #[test]
    fn loopback_queue_max_messages_overrides_the_client_default() {
        let base = "env: TEST\ntopic_id: t1\ntopic_name: out.topic\n";
        let default: LoopbackConfig = serde_yaml::from_str(base).unwrap();
        assert_eq!(
            default.producer_config().queue_max_messages,
            flexstream_kafka_client::KafkaProducerConfig::default().queue_max_messages
        );

        let tuned: LoopbackConfig =
            serde_yaml::from_str(&format!("{base}queue_max_messages: 250000\n")).unwrap();
        assert_eq!(tuned.producer_config().queue_max_messages, 250_000);
    }

    #[test]
    fn custom_stage_type_routes_to_custom_variant() {
        // A `type:` registered as a custom stage becomes StageConfig::Custom,
        // carrying the raw config; a builtin type still parses normally.
        crate::engine::stage::register_stage_factory(
            "test_custom_stage_routing",
            dummy_custom_factory,
        );

        let yaml = r#"
            stages:
              - type: avro_decode
              - type: test_custom_stage_routing
                some_field: hello
                count: 7
        "#;

        #[derive(serde::Deserialize)]
        struct StagesOnly {
            #[serde(default, deserialize_with = "deserialize_stages")]
            stages: Vec<StageConfig>,
        }

        let parsed: StagesOnly = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(parsed.stages.len(), 2);
        assert!(matches!(parsed.stages[0], StageConfig::AvroDecode { .. }));
        match &parsed.stages[1] {
            StageConfig::Custom { type_name, config } => {
                assert_eq!(type_name, "test_custom_stage_routing");
                assert_eq!(config.get("some_field").and_then(|v| v.as_str()), Some("hello"));
                assert_eq!(config.get("count").and_then(|v| v.as_i64()), Some(7));
            }
            other => panic!("expected StageConfig::Custom, got {:?}", other),
        }
    }

    #[test]
    fn unregistered_unknown_stage_type_errors() {
        // An unknown, unregistered `type:` falls through to the builtin path and
        // fails with a serde "unknown variant" error rather than silently
        // becoming a Custom stage.
        let yaml = r#"
            stages:
              - type: definitely_not_a_real_stage
        "#;

        #[derive(serde::Deserialize, Debug)]
        struct StagesOnly {
            #[serde(default, deserialize_with = "deserialize_stages")]
            stages: Vec<StageConfig>,
        }

        let err = serde_yaml::from_str::<StagesOnly>(yaml).unwrap_err();
        assert!(
            err.to_string().contains("unknown variant"),
            "expected unknown-variant error, got: {err}"
        );
    }

    #[test]
    fn test_loopback_config_timestamp_columns_deserialization() {
        let yaml = r#"
            env: GCPPROD
            topic_id: "abc123"
            topic_name: "test.topic"
            format: avro
            timestamp_columns:
              - name: win_start
                unit: seconds
              - name: win_end
                unit: milliseconds
        "#;
        let config: LoopbackConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(config.timestamp_columns.len(), 2);
        assert_eq!(config.timestamp_columns[0].name, "win_start");
        assert_eq!(config.timestamp_columns[0].unit, crate::sink::bq_writer::TimestampUnit::Seconds);
        assert_eq!(config.timestamp_columns[1].name, "win_end");
        assert_eq!(config.timestamp_columns[1].unit, crate::sink::bq_writer::TimestampUnit::Milliseconds);
    }

    #[test]
    fn test_loopback_config_timestamp_columns_default_empty() {
        let yaml = r#"
            env: GCPPROD
            topic_id: "abc123"
            topic_name: "test.topic"
            format: avro
        "#;
        let config: LoopbackConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(config.timestamp_columns.is_empty());
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_ff3_config_parsed_from_bq_pipeline_yaml() {
        let yaml = std::fs::read_to_string("pipelines/level2-ipfix-usage-metrics-us-bq.yaml.template").unwrap();
        let parsed_yaml = yaml.replace("${SOURCE_PRIMARY_ENV}", "PROD")
                              .replace("${SOURCE_NDR_ENV}", "PROD")
                              .replace("${LOOPBACK_ENV}", "PROD");
        let config: PipelineConfig = serde_yaml::from_str(&parsed_yaml).expect("failed to parse pipeline YAML");

        let ff3 = config.ff3.as_ref().expect(
            "config.ff3 is None — top-level ff3: block not deserialised into PipelineConfig. \
             Check that pub ff3: Option<Ff3Config> is in PipelineConfig (not just ProcessingConfig)."
        );

        assert!(ff3.key_secret.contains("level1_metric_ff3_key_2"),
            "key_secret should reference level1_metric_ff3_key_2, got: {}", ff3.key_secret);
        assert_eq!(ff3.alphabet, "ABCDEF0123456789:-_.");
        assert_eq!(ff3.min_length, 5);
    }

    /// An output with 10 s epochs plus `yaml`.
    fn output(yaml: &str) -> OutputConfig {
        serde_yaml::from_str(&format!("gcs_bucket: /x\nepoch_interval: 10s\n{yaml}")).unwrap()
    }

    #[test]
    fn multi_epoch_mfb_requires_a_declared_entity_key() {
        let cols = "shard_period: 60s\nstatic_columns: [{ name: dev, type: string }]\ntemporal_columns: [{ name: n, type: int64 }]\n";
        let err = output(&format!("format: mfb\nmerge_partitions: true\n{cols}")).validate().unwrap_err().to_string();
        assert!(err.contains("requires entity_key") && err.contains("6 epochs per shard"), "{err}");
        let err = output(&format!("format: mfb\nmerge_partitions: true\nentity_key: other\n{cols}")).validate().unwrap_err().to_string();
        assert!(err.contains("'other' must be declared"), "{err}");
        output(&format!("format: mfb\nmerge_partitions: true\nentity_key: dev\n{cols}")).validate().unwrap();
        // The assembler is off without merge_partitions or with one epoch per file.
        output(&format!("format: mfb\n{cols}")).validate().unwrap();
        output("format: mfb\nmerge_partitions: true\nshard_period: 10s\n").validate().unwrap();
    }

    #[test]
    fn multi_epoch_mfb_and_h3f_need_declared_columns() {
        let err = output("format: h3f\nmerge_partitions: true\nshard_period: 60s\n").validate().unwrap_err().to_string();
        assert!(err.contains("declare static_columns/temporal_columns"), "{err}");
        output("format: h3f\nmerge_partitions: true\nshard_period: 60s\ntemporal_columns: [{ name: n, type: int64 }]\n").validate().unwrap();
        // GFB's positions are structural: no data columns is valid.
        output("format: gfb\nmerge_partitions: true\nshard_period: 60s\nentity_key: id\n").validate().unwrap();
    }

    #[test]
    fn dgf_cell_id_comes_from_the_data() {
        let cols = "temporal_columns: [{ name: pressure, type: float32 }]\n";
        // Default: the input already has `_dg_cell_id`; it is added as a uint64 static column.
        let out = output(&format!("format: dgf\n{cols}"));
        out.validate().unwrap();
        assert_eq!(out.flex_format().unwrap(), flex_format::encode::FlexFormat::Dgf);
        let key = &out.output_static_columns()[0];
        assert_eq!((key.name.as_str(), key.col_type.as_str(), key.source.as_deref()), (DGF_CELL_ID, "uint64", None));
        assert_eq!(out.declared_columns().len(), 2);

        // `dgf.cell_id_column` names the input column; it is renamed to `_dg_cell_id`.
        let out = output(&format!("format: dgf\ndgf: {{ cell_id_column: dg_cell_id }}\n{cols}"));
        out.validate().unwrap();
        assert_eq!(out.output_static_columns()[0].source.as_deref(), Some("dg_cell_id"));
        // A declared `_dg_cell_id` takes the configured source and keeps its place.
        let out = output(&format!(
            "format: dgf\ndgf: {{ cell_id_column: cell }}\nstatic_columns: [{{ name: region, type: string }}, {{ name: _dg_cell_id, type: uint64 }}]\n{cols}"
        ));
        out.validate().unwrap();
        let statics = out.output_static_columns();
        assert_eq!((statics.len(), statics[1].source.as_deref()), (2, Some("cell")));
        // So does `source:` on the declaration.
        output(&format!("format: dgf\nstatic_columns: [{{ name: _dg_cell_id, source: cell, type: uint64 }}]\n{cols}")).validate().unwrap();
    }

    #[test]
    fn dgf_config_errors_are_explicit() {
        let err = |yaml: &str| output(&format!("format: dgf\n{yaml}")).validate().unwrap_err().to_string();
        assert!(err("entity_key: cell\n").contains("dgf.cell_id_column: cell"));
        assert!(err("dgf: { cell_id_column: \"\" }\n").contains("cell_id_column is empty"));
        assert!(err("geometry: { type: point, has_altitude: false, geom_is_temporal: true, position_columns: { lon: lon, lat: lat } }\n")
            .contains("does not compute DGGRID cells"));
        assert!(err("temporal_columns: [{ name: _dg_cell_id, type: uint64 }]\n").contains("declare it in static_columns"));
        assert!(err("static_columns: [{ name: _dg_cell_id, type: string }]\n").contains("must be type uint64"));
        assert!(err("dgf: { cell_id_column: a }\nstatic_columns: [{ name: _dg_cell_id, source: b, type: uint64 }]\n")
            .contains("ambiguous"));
        assert!(err("dgf: { cell_id_column: cell }\nstatic_columns: [{ name: cell, type: uint64 }]\n")
            .contains("also declared as a static column"));
        // Multi-epoch DGF, like H3F, writes only declared columns.
        assert!(err("merge_partitions: true\nshard_period: 60s\n").contains("declare static_columns/temporal_columns"));
        output("format: dgf\nmerge_partitions: true\nshard_period: 60s\ntemporal_columns: [{ name: p, type: float32 }]\n")
            .validate().unwrap();
        // `dgf:` / `h3f:` belong to their format.
        assert!(output("format: h3f\ndgf: { grid: g.json }\n").validate().unwrap_err().to_string().contains("format: dgf only"));
        assert!(err("h3f: { mesh: tiles/ }\n").contains("format: h3f only"));
        output("format: h3f\nh3f: { grid: g.json, mesh: tiles/ }\n").validate().unwrap();
        assert!(output("format: csv\n").flex_format().is_err());
    }

    fn pipeline(source_extra: &str, loopback_extra: &str) -> PipelineConfig {
        serde_yaml::from_str(&format!(
            "name: p\nversion: 1\n\
             source: {{ type: kafka, env: E, topic_id: t1, topic_name: in.topic, consumer_group: g{source_extra} }}\n\
             loopback: [{{ env: E, topic_id: t2, topic_name: out.topic{loopback_extra} }}]\n\
             auth: {{ username_env: U, password_secret: P }}\n\
             output: {{ gcs_bucket: /x, epoch_interval: 10s }}\n"
        ))
        .unwrap()
    }

    fn client_props(cfg: &rdkafka::config::ClientConfig) -> std::collections::BTreeMap<String, String> {
        cfg.config_map().iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    #[test]
    fn pipelines_without_a_kafka_block_build_the_same_client_config() {
        let base = flexstream_kafka_client::KafkaConnectionConfig { tls_verify: false, ..Default::default() };
        // An absent block, `kafka:` with nothing under it, and empty maps all
        // build exactly what the builders produce with no passthrough at all.
        for (src, lb) in [("", ""), (", kafka: ", ", kafka: "), (", kafka: { connection: , consumer: }", ", kafka: { producer: }")] {
            let p = pipeline(src, lb);
            p.validate().unwrap();
            assert_eq!(
                client_props(&p.source.client_config(&base)),
                client_props(&flexstream_kafka_client::build_consumer_config(&base, &p.source.consumer_config())),
                "source, block {src:?}",
            );
            assert!(p.source.consumer_config().extra.is_empty());
            assert_eq!(
                client_props(&p.loopback[0].client_config(&base)),
                client_props(&flexstream_kafka_client::build_producer_config(&base, &p.loopback[0].producer_config())),
                "loopback, block {lb:?}",
            );
            assert_eq!(p.source.client_config(&base).get("enable.ssl.certificate.verification"), Some("false"));
        }
    }

    #[test]
    fn kafka_block_reaches_the_consumer_and_producer_configs() {
        let p = pipeline(
            ", kafka: { tls_verify: true, connection: { socket.keepalive.enable: true }, consumer: { session.timeout.ms: 45000 } }",
            ", kafka: { producer: { message.timeout.ms: 5000 } }",
        );
        p.validate().unwrap();
        let base = flexstream_kafka_client::KafkaConnectionConfig { tls_verify: false, ..Default::default() };
        let consumer = p.source.client_config(&base);
        assert_eq!(consumer.get("enable.ssl.certificate.verification"), Some("true"));
        assert_eq!(consumer.get("socket.keepalive.enable"), Some("true"));
        assert_eq!(consumer.get("session.timeout.ms"), Some("45000"));
        assert_eq!(consumer.get("group.id"), Some("g"));
        let producer = p.loopback[0].client_config(&base);
        assert_eq!(producer.get("message.timeout.ms"), Some("5000"));
        assert_eq!(producer.get("enable.ssl.certificate.verification"), Some("false"));
    }

    #[test]
    fn reserved_kafka_keys_fail_pipeline_validation() {
        let err = |src: &str, lb: &str| pipeline(src, lb).validate().unwrap_err().to_string();
        let e = err(", kafka: { connection: { metadata.broker.list: evil:9092 } }", "");
        assert!(e.contains("source `in.topic`") && e.contains("broker address"), "{e}");
        let e = err(", kafka: { consumer: { auto.offset.reset: earliest } }", "");
        assert!(e.contains("`startup_mode`"), "{e}");
        let e = err("", ", kafka: { producer: { acks: 1 } }");
        assert!(e.contains("loopback `out.topic`") && e.contains("loopback field `acks`"), "{e}");
        let e = err("", ", kafka: { consumer: { session.timeout.ms: 1 } }");
        assert!(e.contains("does not apply"), "{e}");
    }

    #[test]
    fn invalid_shard_format_fails_validation() {
        assert!(output("format: mfb\nshard_format: parquet\n").validate().is_err());
    }
}

// ─── Array stage supporting types (ported from develop_rshaw) ───

/// Target length specification for array_pad stage.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ArrayPadTarget {
    /// Fixed literal length.
    Literal(usize),
    /// Read from another column (must be Int32 or Int64).
    Column { column: String },
}

/// Filter condition for array_filter stage.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FilterConditionConfig {
    /// Field name within array element record
    pub field: String,
    /// Filter operation: in, not_in, gte, lte, gt, lt, eq, ne
    pub op: String,
    /// Single value for comparison ops (gte, lte, gt, lt, eq, ne)
    #[serde(default)]
    pub value: Option<serde_json::Value>,
    /// Multiple values for in/not_in ops
    #[serde(default)]
    pub values: Option<Vec<serde_json::Value>>,
    /// Column name to match against (for dynamic filtering: element.field == row.column)
    #[serde(default)]
    pub column: Option<String>,
}

/// Array filter specification for one source field.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArrayFilterSpec {
    /// Source column name (JSON array string)
    pub source_field: String,
    /// Output column name for filtered array
    pub output_field: String,
    /// Filter conditions (all must match — AND semantics)
    pub conditions: Vec<FilterConditionConfig>,
}

/// Slot aggregation specification for mini-window state updates.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SlotAggregationSpec {
    pub field: String,
    pub operation: String,
    pub output: String,
    #[serde(default)]
    pub filter: Option<String>,
}

/// Direct state update specification.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DirectStateUpdateSpec {
    /// Label for this mapping. It is also the `state_bootstrap` role. For stream
    /// batches it is matched against the legacy tag of `__source_index__`
    /// (2 = `rldec_ut`, 3 = `mcast`) unless `source_index` is set.
    pub source_tag: String,
    /// Match batches whose `__source_index__` equals this (0 = primary source,
    /// N = `union_sources[N-1]`) instead of going through the legacy tag.
    #[serde(default)]
    pub source_index: Option<i64>,
    pub state_fields: Vec<StateFieldMapping>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StateFieldMapping {
    pub field: String,
    pub output: String,
}

/// State field specification for state enrichment.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StateFieldSpec {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
    #[serde(default = "default_true")]
    pub nullable: bool,
}

fn default_true() -> bool { true }

/// Value mapping specification for inline key-value lookups.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ValueMappingSpec {
    pub source: String,
    pub output: String,
    pub output_type: String,
    #[serde(default)]
    pub default: Option<serde_json::Value>,
    pub map: std::collections::HashMap<String, serde_json::Value>,
}

/// Column distribution specification for linear interpolation.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DistributeColumnSpec {
    pub source: String,
    pub output: String,
}

/// Temporal JOIN config — aligns each main-batch row to a reference record near its
/// timestamp, chosen by `match_mode`, within `max_lag_secs`.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TemporalJoinConfig {
    #[serde(default)]
    pub alias: Option<String>,
    pub source: String,
    pub on: Vec<JoinKeyPair>,
    pub select: Vec<String>,
    pub left_ts_field: String,
    /// Int64 timestamp column on the secondary (reference) source that each history
    /// entry is stored under. Seconds or milliseconds; values above 10B are read as
    /// milliseconds, the same rule as `left_ts_field`.
    #[serde(default = "default_temporal_right_ts_field")]
    pub right_ts_field: String,
    /// Which history entry a row matches. See [`TemporalMatchMode`].
    #[serde(default)]
    pub match_mode: TemporalMatchMode,
    #[serde(default = "default_temporal_max_lag_secs")]
    pub max_lag_secs: i64,
    #[serde(default = "default_temporal_max_history_secs")]
    pub max_history_secs: i64,
    #[serde(default = "default_temporal_ttl_secs")]
    pub ttl_secs: u64,
    /// Optional tie-break on a value both sides carry (e.g. `{ left: bsid, right:
    /// carrier_id }`). Off when absent: the nearest entry wins, as before. When set,
    /// and the entries just before and just after target_ts are both in range, the
    /// one whose `right` value equals the row's `left` value wins even if it is
    /// farther away. If both or neither match, the nearest wins. `right` must be
    /// one of the `select` columns. Only valid with `match_mode: nearest`.
    #[serde(default)]
    pub prefer_match: Option<JoinKeyPair>,
}

/// How a temporal join picks the history entry for a row's target timestamp.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TemporalMatchMode {
    /// The entry with the smallest absolute gap to target_ts, on either side of it.
    /// Ties go to the earlier entry.
    #[default]
    Nearest,
    /// The latest entry with record_ts <= target_ts. An entry after target_ts is
    /// never used, however close.
    AtOrBefore,
}

fn default_temporal_right_ts_field() -> String { "record_ts".to_string() }
fn default_temporal_max_lag_secs() -> i64 { 300 }
fn default_temporal_max_history_secs() -> i64 { 900 }
fn default_temporal_ttl_secs() -> u64 { 3600 }

/// Type cast specification — converts a column from one Arrow type to another.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TypeCastSpec {
    pub column: String,
    /// Target type: "i32", "i64", "f64", "bool"
    #[serde(rename = "type")]
    pub target_type: String,
}
