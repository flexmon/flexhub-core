//! FlexLog Agent configuration types.
//!
//! Manifest-driven configuration for log source parsing, structured
//! extraction, recomposition, and sink targets.

use serde::{Deserialize, Serialize};

/// Top-level FlexLog Agent configuration loaded from a manifest JSON file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlexLogConfig {
    /// Pipeline name (used in shard filenames and manifest).
    pub pipeline: String,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
    /// Source definition (parser, extractors, recompose template).
    pub source: SourceConfig,
    /// Column schema.
    pub columns: Vec<ColumnDef>,
    /// Sink configuration.
    pub sink: SinkConfig,
    /// WAL configuration.
    #[serde(default)]
    pub wal: WalConfig,
    /// Window interval in seconds (default: 60).
    #[serde(default = "default_window_interval")]
    pub window_interval_secs: u64,
    /// Maximum rows buffered before a force flush (default: 250,000).
    #[serde(default = "default_max_batch_rows")]
    pub max_batch_rows: usize,
    /// Capacity of the background tokio channel queue for embedding (default: 4).
    #[serde(default = "default_embed_queue_capacity")]
    pub embed_queue_capacity: usize,
    /// Optional RCA agent configuration.
    #[serde(default)]
    pub rca: Option<RcaConfig>,
}

fn default_window_interval() -> u64 { 60 }
fn default_max_batch_rows() -> usize { 250_000 }
fn default_embed_queue_capacity() -> usize { 4 }

/// Source definition — how to parse and recompose raw log lines.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Source type: "syslog", "json", "container_logs", "custom".
    #[serde(rename = "type")]
    pub source_type: String,
    /// Source name (human-readable identifier).
    pub name: String,
    /// Protocol: "syslog-udp", "syslog-tcp", "file", "container".
    #[serde(default)]
    pub protocol: String,
    /// Whether to store the original raw line as an additional column.
    #[serde(default)]
    pub store_raw: bool,
    /// Parser configuration.
    #[serde(default)]
    pub parser: Option<ParserConfig>,
    /// Recomposition template string.
    #[serde(default)]
    pub recompose_template: Option<String>,
    /// Core and custom masking rules applied prior to SHD3 dictionary encoding.
    #[serde(default)]
    pub masking: MaskingConfig,
}

/// A regex substitution rule to structurally mask log messages.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaskingRule {
    /// Description of the masking target.
    pub description: String,
    /// Regex pattern to capture (e.g. `\b\d+\b`)
    pub pattern: String,
    /// Replacement string (e.g. `<NUM>`)
    pub replace_with: String,
}

/// Core Masking Configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MaskingConfig {
    /// Mask numbers (e.g., `<NUM>`)
    #[serde(default = "default_true")]
    pub enable_core_numbers: bool,
    /// Mask MAC addresses — both colon-separated and flat hex (e.g., `<MAC>`)
    #[serde(default = "default_true")]
    pub enable_core_mac: bool,
    /// Mask IPv4 addresses (e.g., `<IP>`)
    #[serde(default = "default_true")]
    pub enable_core_ip: bool,
    /// Mask timestamps/dates (e.g., `<DATE>`)
    #[serde(default = "default_true")]
    pub enable_core_dates: bool,
    /// Mask hostnames ending in example.com (e.g., `<HOST>`)
    #[serde(default = "default_true")]
    pub enable_core_hosts: bool,
    /// Mask UUIDs (e.g., `<UUID>`)
    #[serde(default = "default_true")]
    pub enable_core_uuid: bool,
    /// Mask K8s pod hash suffixes like `abc12345-xz9q5` (e.g., `<POD_ID>`)
    #[serde(default = "default_true")]
    pub enable_core_pod_id: bool,
    /// Mask network interface names like `GigabitEthernet0/0/1` (e.g., `<INTERFACE>`)
    #[serde(default = "default_true")]
    pub enable_core_interface: bool,
    /// Mask alphanumeric identifiers like `node-42`, `beam-7` (e.g., `<ID>`)
    #[serde(default = "default_true")]
    pub enable_core_id: bool,
    /// User-defined custom masking rules.
    #[serde(default)]
    pub custom_rules: Vec<MaskingRule>,
}

impl Default for MaskingConfig {
    fn default() -> Self {
        Self {
            enable_core_numbers: true,
            enable_core_mac: true,
            enable_core_ip: true,
            enable_core_dates: true,
            enable_core_hosts: true,
            enable_core_uuid: true,
            enable_core_pod_id: true,
            enable_core_interface: true,
            enable_core_id: true,
            custom_rules: Vec::new(),
        }
    }
}

/// Parser configuration — regex pattern + context extractors.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParserConfig {
    /// Named-capture regex pattern for structured extraction.
    pub pattern: String,
    /// Timestamp format (e.g., "ISO8601", "RFC3339", "epoch_s").
    #[serde(default = "default_timestamp_format")]
    pub timestamp_format: String,
    /// Severity string → uint8 mapping.
    #[serde(default)]
    pub severity_map: std::collections::HashMap<String, u8>,
    /// Additional context extractors applied to the message body.
    #[serde(default)]
    pub context_extractors: Vec<ContextExtractor>,
}

fn default_timestamp_format() -> String {
    "ISO8601".to_string()
}

/// A context extractor — extracts a typed field from the message body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextExtractor {
    /// Output column name.
    pub field: String,
    /// Regex pattern with one capture group.
    pub pattern: String,
    /// Column type: "string", "uint32", "float32", etc.
    #[serde(rename = "type", default = "default_string_type")]
    pub field_type: String,
}

fn default_string_type() -> String {
    "string".to_string()
}

/// Column definition in the manifest.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDef {
    /// Column name.
    pub name: String,
    /// Column type: "int64", "uint8", "string", "float32", etc.
    #[serde(rename = "type")]
    pub col_type: String,
    /// Column category: "temporal", "identity", "classification", "content", "context", "derived".
    #[serde(default)]
    pub category: String,
    /// Human-readable description.
    #[serde(default)]
    pub description: String,
}

/// Sink configuration — where to write output.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SinkConfig {
    /// Write SHD3 shards directly to GCS or local filesystem.
    Gcs {
        bucket: String,
        path: String,
    },
    /// Ship Arrow batches to a remote FlexStream instance via gRPC.
    Flexstream {
        endpoint: String,
        #[serde(default)]
        tls: bool,
        #[serde(default = "default_compression")]
        compression: String,
        #[serde(default = "default_batch_size")]
        batch_size: usize,
        #[serde(default = "default_flush_interval")]
        flush_interval_secs: u64,
    },
}

fn default_compression() -> String { "zstd".to_string() }
fn default_batch_size() -> usize { 1000 }
fn default_flush_interval() -> u64 { 5 }

/// WAL (Write-Ahead Log) configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalConfig {
    /// Enable WAL.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Local directory for WAL segment files.
    #[serde(default = "default_wal_path")]
    pub path: String,
    /// Maximum WAL disk usage in bytes.
    #[serde(default = "default_max_disk_bytes")]
    pub max_disk_bytes: u64,
    /// Maximum segment age before eviction.
    #[serde(default = "default_max_age")]
    pub max_age_secs: u64,
    /// Target segment size in bytes.
    #[serde(default = "default_segment_size")]
    pub segment_size: u64,
    /// Overflow policy: "drop_oldest" or "block".
    #[serde(default = "default_overflow_policy")]
    pub overflow_policy: String,
}

fn default_true() -> bool { true }
fn default_wal_path() -> String { "/var/flexlog/wal".to_string() }
fn default_max_disk_bytes() -> u64 { 10 * 1024 * 1024 * 1024 } // 10 GB
fn default_max_age() -> u64 { 72 * 3600 } // 72 hours
fn default_segment_size() -> u64 { 8 * 1024 * 1024 } // 8 MB
fn default_overflow_policy() -> String { "drop_oldest".to_string() }

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            path: default_wal_path(),
            max_disk_bytes: default_max_disk_bytes(),
            max_age_secs: default_max_age(),
            segment_size: default_segment_size(),
            overflow_policy: default_overflow_policy(),
        }
    }
}

impl FlexLogConfig {
    /// Load configuration from a JSON file.
    pub fn from_file(path: &str) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let config: Self = serde_json::from_str(&content)?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deserialize_gcs_sink() {
        let json = r#"{
            "pipeline": "test-logs",
            "source": {
                "type": "container_logs",
                "name": "gke-test"
            },
            "columns": [],
            "sink": {
                "type": "gcs",
                "bucket": "flex-logflex-data",
                "path": "test/"
            }
        }"#;
        let config: FlexLogConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.pipeline, "test-logs");
        assert!(matches!(config.sink, SinkConfig::Gcs { .. }));
        assert_eq!(config.window_interval_secs, 60);
    }

    #[test]
    fn test_deserialize_flexstream_sink() {
        let json = r#"{
            "pipeline": "test-logs",
            "source": {
                "type": "syslog",
                "name": "network-syslog",
                "parser": {
                    "pattern": "^<(?P<priority>\\d+)>",
                    "severity_map": { "INFO": 6, "ERROR": 3 },
                    "context_extractors": [
                        { "field": "beam_id", "pattern": "beam=(\\d+)", "type": "uint32" }
                    ]
                },
                "recompose_template": "<{priority}> {message}"
            },
            "columns": [],
            "sink": {
                "type": "flexstream",
                "endpoint": "grpc://localhost:9443",
                "tls": false
            }
        }"#;
        let config: FlexLogConfig = serde_json::from_str(json).unwrap();
        assert!(matches!(config.sink, SinkConfig::Flexstream { .. }));
        let parser = config.source.parser.unwrap();
        assert_eq!(parser.context_extractors.len(), 1);
        assert_eq!(parser.severity_map["ERROR"], 3);
    }
}

/// RCA Agent Configuration block.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RcaConfig {
    #[serde(default = "default_gcs_bucket", skip_serializing)]
    pub gcs_bucket: String,
    #[serde(default = "default_gcs_prefix", skip_serializing)]
    pub gcs_prefix: String,
    #[serde(default, skip_serializing)]
    pub gcs_output_prefix: Option<String>,
    #[serde(default = "default_pipeline", skip_serializing)]
    pub pipeline: String,
    #[serde(default, skip_serializing)]
    pub zone_id: Option<String>,
    #[serde(default = "default_epoch_interval", skip_serializing)]
    pub epoch_interval: i64,
    #[serde(default = "default_topology_uri", skip_serializing)]
    pub topology_uri: String,
    #[serde(default = "default_correlation_window")]
    pub correlation_window: usize,
    #[serde(default = "default_cooldown_cache_minutes")]
    pub cooldown_cache_minutes: usize,
    #[serde(default = "default_incident_lifetime_minutes")]
    pub incident_lifetime_minutes: usize,
    #[serde(default = "default_spark_lookback_epochs")]
    pub spark_lookback_epochs: usize,
    #[serde(default = "default_similarity_threshold")]
    pub similarity_threshold: f32,
    #[serde(default = "default_max_correlated")]
    pub max_correlated: usize,
    /// Enable cross-encoder re-ranking for high-precision correlation.
    #[serde(default = "default_true")]
    pub rerank_enabled: bool,
    /// Minimum cross-encoder re-rank score to retain a correlated event.
    /// Events passing cosine similarity but failing this threshold are pruned.
    #[serde(default = "default_rerank_threshold")]
    pub rerank_threshold: f32,
    #[serde(default = "default_poll_interval", skip_serializing)]
    pub poll_interval_secs: u64,

    // ── Embedding Method ──
    /// Embedding method: "jaccard" (bag-of-words, default) or "bge" (BGE-small-en ONNX)
    #[serde(default = "default_embedding_method")]
    pub embedding_method: String,

    // ── Graph Clustering Parameters ──
    /// Clustering mode: "graph" (deterministic) or "gemini" (LLM fallback)
    #[serde(default = "default_clustering_mode")]
    pub clustering_mode: String,
    /// Semantic similarity weight (α)
    #[serde(default = "default_graph_alpha")]
    pub graph_alpha: f32,
    /// Topological adjacency weight (β)
    #[serde(default = "default_graph_beta")]
    pub graph_beta: f32,
    /// Temporal proximity weight (γ)
    #[serde(default = "default_graph_gamma")]
    pub graph_gamma: f32,
    /// Topological edge weights based on BFS shortest path hop count (index 0 = 1 hop, index 1 = 2 hops...)
    #[serde(default = "default_graph_topo_hop_weights")]
    pub graph_topo_hop_weights: Vec<f32>,
    /// Base clustering threshold (auto-tunes upward in storms)
    #[serde(default = "default_graph_cluster_threshold")]
    pub graph_cluster_threshold: f32,
    /// Cooldown bypass: cosine below this = emergent signature
    #[serde(default = "default_graph_emergent_threshold")]
    pub graph_emergent_threshold: f32,
    /// Minimum raw cosine similarity before topology/temporal can boost edge weight
    #[serde(default = "default_graph_min_semantic_cosine")]
    pub graph_min_semantic_cosine: f32,

    // Bayesian model (Phase 1)
    #[serde(default = "default_bayes_semantic_null_baseline")]
    pub bayes_semantic_null_baseline: f32,
    #[serde(default = "default_bayes_semantic_sharpness")]
    pub bayes_semantic_sharpness: f32,
    #[serde(default = "default_bayes_hop_decay_rate")]
    pub bayes_hop_decay_rate: f32,
    #[serde(default = "default_bayes_tau_hop_secs")]
    pub bayes_tau_hop_secs: f32,
    #[serde(default = "default_bayes_no_path_penalty")]
    pub bayes_no_path_penalty: f32,
    #[serde(default = "default_bayes_max_hops")]
    pub bayes_max_hops: usize,
    #[serde(default = "default_bayes_log_prior")]
    pub bayes_log_prior: f32,
    #[serde(default = "default_bayes_same_host_temporal_boost")]
    pub bayes_same_host_temporal_boost: f32,
    #[serde(default = "default_bayes_same_host_temporal_scale")]
    pub bayes_same_host_temporal_scale: f32,
    #[serde(default = "default_bayes_prop_score_threshold")]
    pub bayes_prop_score_threshold: f32,
    #[serde(default = "default_bayes_prop_score_multiplier")]
    pub bayes_prop_score_multiplier: f32,
    #[serde(default = "default_bayes_prop_score_log_scale")]
    pub bayes_prop_score_log_scale: f32,
    #[serde(default = "default_bayes_prop_score_clamp_min")]
    pub bayes_prop_score_clamp_min: f32,
    #[serde(default = "default_bayes_prop_score_clamp_max")]
    pub bayes_prop_score_clamp_max: f32,
    #[serde(default = "default_bayes_prop_score_penalty")]
    pub bayes_prop_score_penalty: f32,
    #[serde(default = "default_bayes_cluster_threshold")]
    pub bayes_cluster_threshold: f32,

    #[serde(default = "default_gemini_timeout_secs", skip_serializing)]
    pub gemini_timeout_secs: u64,

    #[serde(default = "default_mock_webhook", skip_serializing)]
    pub slack_webhook: String,
    /// Env var whose value is a GCP Secret Manager resource name
    /// (e.g. "projects/123/secrets/my-secret/versions/latest").
    /// When set, the daemon resolves the secret at startup and overrides `slack_webhook`.
    #[serde(default, skip_serializing)]
    pub slack_webhook_secret_env: Option<String>,
    #[serde(default = "default_mock_webhook", skip_serializing)]
    pub pagerduty_webhook: String,
    /// Env var pointing to a GCP Secret Manager resource containing a JSON object with
    /// keys "url", "api_key", and "secret" for xMatters HTTP trigger Basic Auth.
    #[serde(default, skip_serializing)]
    pub xmatters_secret_env: Option<String>,
    #[serde(default, skip_serializing)]
    pub incident_bus: Option<IncidentBusConfig>,

    // ── Live Topology Hydration ──────────────────────────────────────
    /// Opaque config blob for a pluggable topology hydrator (see the
    /// `TopologyHydrator` trait). When set — and a hydrator factory has been
    /// registered at startup via `register_topology_hydrator_factory` — the
    /// hydrator is the primary topology source. Falls back to `topology_uri`
    /// (YAML) when absent, when no factory is registered, or on failure. Open
    /// core does not interpret its shape; the registered hydrator deserializes it.
    #[serde(default, skip_serializing, alias = "bq_topology")]
    pub topology_hydrator: Option<serde_yaml::Value>,

    /// GCS URI to a file containing weekly-trained Node2Vec GNN embeddings.
    /// When absent, the daemon uses K-Landmark BFS embeddings only.
    #[serde(default, skip_serializing)]
    pub gnn_embeddings_uri: Option<String>,

    #[serde(default, skip_serializing)]
    pub data_quality: Option<DataQualityConfig>,

    /// Base URL for the internal forensics/reporting tool.
    /// Used as `client_url` in PagerDuty payloads and as the SRE button in Slack.
    /// Example: "https://your-internal-tool"
    #[serde(default, skip_serializing)]
    pub forensics_base_url: Option<String>,
}


impl Default for RcaConfig {
    fn default() -> Self {
        Self {
            gcs_bucket: default_gcs_bucket(),
            gcs_prefix: default_gcs_prefix(),
            gcs_output_prefix: None,
            pipeline: default_pipeline(),
            zone_id: None,
            epoch_interval: default_epoch_interval(),
            topology_uri: default_topology_uri(),
            correlation_window: default_correlation_window(),
            cooldown_cache_minutes: default_cooldown_cache_minutes(),
            incident_lifetime_minutes: default_incident_lifetime_minutes(),
            spark_lookback_epochs: default_spark_lookback_epochs(),
            similarity_threshold: default_similarity_threshold(),
            max_correlated: default_max_correlated(),
            rerank_enabled: default_true(),
            rerank_threshold: default_rerank_threshold(),
            poll_interval_secs: default_poll_interval(),

            embedding_method: default_embedding_method(),

            clustering_mode: default_clustering_mode(),
            graph_alpha: default_graph_alpha(),
            graph_beta: default_graph_beta(),
            graph_gamma: default_graph_gamma(),
            graph_topo_hop_weights: default_graph_topo_hop_weights(),
            graph_cluster_threshold: default_graph_cluster_threshold(),
            graph_emergent_threshold: default_graph_emergent_threshold(),
            graph_min_semantic_cosine: default_graph_min_semantic_cosine(),

            bayes_semantic_null_baseline: default_bayes_semantic_null_baseline(),
            bayes_semantic_sharpness: default_bayes_semantic_sharpness(),
            bayes_hop_decay_rate: default_bayes_hop_decay_rate(),
            bayes_tau_hop_secs: default_bayes_tau_hop_secs(),
            bayes_no_path_penalty: default_bayes_no_path_penalty(),
            bayes_max_hops: default_bayes_max_hops(),
            bayes_log_prior: default_bayes_log_prior(),
            bayes_same_host_temporal_boost: default_bayes_same_host_temporal_boost(),
            bayes_same_host_temporal_scale: default_bayes_same_host_temporal_scale(),
            bayes_prop_score_threshold: default_bayes_prop_score_threshold(),
            bayes_prop_score_multiplier: default_bayes_prop_score_multiplier(),
            bayes_prop_score_log_scale: default_bayes_prop_score_log_scale(),
            bayes_prop_score_clamp_min: default_bayes_prop_score_clamp_min(),
            bayes_prop_score_clamp_max: default_bayes_prop_score_clamp_max(),
            bayes_prop_score_penalty: default_bayes_prop_score_penalty(),
            bayes_cluster_threshold: default_bayes_cluster_threshold(),

            gemini_timeout_secs: default_gemini_timeout_secs(),

            slack_webhook: default_mock_webhook(),
            slack_webhook_secret_env: None,
            pagerduty_webhook: default_mock_webhook(),
            xmatters_secret_env: None,
            incident_bus: None,
            topology_hydrator: None,
            gnn_embeddings_uri: None,
            data_quality: None,
            forensics_base_url: None,
        }
    }
}

fn default_gcs_bucket() -> String { String::new() }
fn default_gcs_prefix() -> String { "data/cluster_logs".into() }
fn default_pipeline() -> String { "cluster_logs".into() }
fn default_epoch_interval() -> i64 { 60 }
fn default_topology_uri() -> String { String::new() }
fn default_correlation_window() -> usize { 5 }
fn default_cooldown_cache_minutes() -> usize { 5 }
fn default_incident_lifetime_minutes() -> usize { 60 }
fn default_spark_lookback_epochs() -> usize { 1 }
fn default_similarity_threshold() -> f32 { 0.75 }
fn default_max_correlated() -> usize { 50 }
fn default_rerank_threshold() -> f32 { 0.5 }
fn default_poll_interval() -> u64 { 10 }

fn default_embedding_method() -> String { "bge".into() }
fn default_clustering_mode() -> String { "graph".into() }
fn default_graph_alpha() -> f32 { 0.60 }
fn default_graph_beta() -> f32 { 0.25 }
fn default_graph_gamma() -> f32 { 0.15 }
fn default_graph_topo_hop_weights() -> Vec<f32> { vec![0.3, 0.2, 0.1] }
fn default_graph_cluster_threshold() -> f32 { 0.45 }
fn default_graph_emergent_threshold() -> f32 { 0.80 }
fn default_graph_min_semantic_cosine() -> f32 { 0.40 }

fn default_bayes_semantic_null_baseline() -> f32 { 0.815 }
fn default_bayes_semantic_sharpness() -> f32 { 120.0 }
fn default_bayes_hop_decay_rate() -> f32 { 0.5 }
fn default_bayes_tau_hop_secs() -> f32 { 5.0 }
fn default_bayes_no_path_penalty() -> f32 { -3.0 }
fn default_bayes_max_hops() -> usize { 6 }
fn default_bayes_log_prior() -> f32 { -1.5 }
fn default_bayes_same_host_temporal_boost() -> f32 { 2.0 }
fn default_bayes_same_host_temporal_scale() -> f32 { 2.0 }
fn default_bayes_prop_score_threshold() -> f32 { 0.1 }
fn default_bayes_prop_score_multiplier() -> f32 { 10.0 }
fn default_bayes_prop_score_log_scale() -> f32 { 2.0 }
fn default_bayes_prop_score_clamp_min() -> f32 { -4.0 }
fn default_bayes_prop_score_clamp_max() -> f32 { 4.0 }
fn default_bayes_prop_score_penalty() -> f32 { -2.0 }
fn default_bayes_cluster_threshold() -> f32 { 0.50 }

fn default_gemini_timeout_secs() -> u64 { 60 }

fn default_mock_webhook() -> String { "mock".into() }

impl RcaConfig {
    /// Construct deterministic shard GCS path for a given epoch timestamp.
    pub fn shard_path(&self, epoch_ts: i64) -> String {
        format!("{}/{}-w{}.{}", self.gcs_prefix, self.pipeline, epoch_ts, crate::shard::shard_extension())
    }

    /// Construct full gs:// URI for a shard.
    pub fn shard_uri(&self, epoch_ts: i64) -> String {
        format!("gs://{}/{}", self.gcs_bucket, self.shard_path(epoch_ts))
    }
}

/// Per-pipeline data quality check configuration.
/// Built at runtime from PodMonitoring annotations — not deserialized from static config.
/// All check fields are Option: a check is enabled only when the field is Some.
#[derive(Debug, Clone)]
pub struct DataQualityPipeline {
    pub name: String,
    /// Kafka sources for no_consumption checks, in FlexStream source_index order
    /// (0 = primary, 1+ = union_sources). Parsed from dq-source-topics /
    /// dq-source-topic-ids (comma-separated, positional) or the singular
    /// dq-source-topic / dq-source-topic-id annotations (backward-compat).
    /// With 0 or 1 entries a single pipeline-wide no_consumption check runs;
    /// with 2+ entries one check runs per source, filtered by source_index.
    pub sources: Vec<DqSource>,
    /// BQ table names for no_bq_production checks (one alert fired per table).
    /// Parsed from dq-output-tables annotation (comma-separated, new) or
    /// dq-output-table annotation (single value, backward-compat).
    pub output_tables: Vec<String>,
    /// BQ dataset for no_bq_production display (combined with project_id + table name).
    pub output_dataset: Option<String>,
    /// Enables no_consumption alert (gap window in minutes).
    pub consumed_gap_minutes: Option<u64>,
    /// Enables no_bq_production alert (gap window in minutes). Requires output_table.
    pub produced_gap_minutes: Option<u64>,
    /// Enables no_gcs_production alert (gap window in minutes).
    /// Uses flexstream_shards_written_total. Optionally filtered by gcs_output_table.
    pub gcs_produced_gap_minutes: Option<u64>,
    /// Optional GCS table label for no_gcs_production PromQL filter.
    /// When absent, the check fires if no shards are written for any table.
    pub gcs_output_table: Option<String>,
    /// GCS output path shown in no_gcs_production Slack alert (e.g. "gs://bucket/data/pipeline/").
    pub gcs_output_path: Option<String>,
    /// Enables no_loopback_production alert (gap window in minutes).
    /// Uses flexstream_loopback_published_total. One condition fires per loopback_output_tables entry;
    /// when empty, a single unfiltered condition fires.
    pub loopback_produced_gap_minutes: Option<u64>,
    /// Table labels for no_loopback_production PromQL filter. Comma-parsed from dq-loopback-output-tables;
    /// falls back to dq-loopback-output-table (singular) for backward compat.
    pub loopback_output_tables: Vec<String>,
    /// Kafka topic name shown in no_loopback_production Slack alert (replaces opaque table key).
    pub loopback_output_topic: Option<String>,
    /// Optional Kafka topic ID shown alongside loopback_output_topic in no_loopback_production alerts.
    pub loopback_output_topic_id: Option<String>,
    /// Enables skew_high alert (threshold in seconds).
    pub skew_threshold_seconds: Option<f64>,
    /// Override the global cooldown for this pipeline (minutes).
    pub cooldown_minutes: Option<u64>,
    /// Enables lag_state_keys_high alert.
    pub lag_state_keys_max: Option<u64>,
    /// Enables lag_eviction_rate_high alert.
    pub lag_eviction_rate_per_min: Option<f64>,
    /// Enables batch_latency_high alert (milliseconds).
    pub batch_latency_p99_ms: Option<f64>,
    /// GCP Cloud Monitoring dashboard ID for this pipeline (links alert directly to dashboard).
    pub dashboard_id: Option<String>,
    /// Named Slack channel for this pipeline's DQ alerts. Resolved against the
    /// `slack_channels` map in DataQualityConfig; falls back to the global webhook if absent.
    pub slack_channel: Option<String>,
    /// Which DQ checks of this pipeline also page xMatters (Slack always fires).
    /// Parsed from `flexstream.io/dq-xmatters`. Only takes effect when
    /// DataQualityConfig.xmatters_secret_env resolves.
    pub xmatters: DqXMattersOptIn,
}

/// Per-check xMatters opt-in, parsed from the `flexstream.io/dq-xmatters` annotation:
/// - absent / "" / "false" / "none" → `None`: every check is Slack-only.
/// - "all" → every enabled check pages.
/// - "critical" → only CRITICAL-severity checks page.
/// - "no_consumption,no_bq_production" → only the listed checks page (any severity).
#[derive(Debug, Clone, Default, PartialEq)]
pub enum DqXMattersOptIn {
    #[default]
    None,
    All,
    Critical,
    Checks(Vec<String>),
}

impl DqXMattersOptIn {
    /// All DQ check keys, used to validate the annotation.
    pub const KNOWN_CHECKS: &'static [&'static str] = &[
        "no_consumption",
        "no_bq_production",
        "no_gcs_production",
        "no_loopback_production",
        "skew_high",
        "lag_state_keys_high",
        "lag_eviction_rate_high",
        "batch_latency_high",
    ];

    /// Parses the annotation value. Returns the opt-in plus any unrecognised check
    /// names (dropped from the list) so the caller can warn.
    pub fn parse(value: Option<&str>) -> (Self, Vec<String>) {
        let Some(v) = value.map(str::trim) else { return (Self::None, vec![]) };
        match v.to_ascii_lowercase().as_str() {
            "" | "false" | "none" => return (Self::None, vec![]),
            "all" => return (Self::All, vec![]),
            "critical" => return (Self::Critical, vec![]),
            _ => {}
        }
        let (known, unknown): (Vec<String>, Vec<String>) = v
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .partition(|s| Self::KNOWN_CHECKS.contains(&s.as_str()));
        let opt_in = if known.is_empty() { Self::None } else { Self::Checks(known) };
        (opt_in, unknown)
    }

    /// Whether a firing check with this key/severity should page xMatters.
    pub fn pages(&self, check: &str, severity: &str) -> bool {
        match self {
            Self::None => false,
            Self::All => true,
            Self::Critical => severity == "CRITICAL",
            Self::Checks(list) => list.iter().any(|c| c == check),
        }
    }
}

/// One Kafka source of a pipeline, as seen by DQ checks.
#[derive(Debug, Clone, PartialEq)]
pub struct DqSource {
    /// FlexStream source_index (matches the `source_index` label on
    /// flexstream_records_consumed_total): 0 = primary, 1+ = union sources.
    pub index: usize,
    /// Human-readable topic name shown in no_consumption alerts.
    pub name: String,
    /// Optional Kafka topic ID shown alongside the name.
    pub id: Option<String>,
}

/// Data quality check configuration block inside RcaConfig.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataQualityConfig {
    pub slack_webhook: String,
    /// Env var whose value is a GCP Secret Manager resource name. The secret must contain a
    /// JSON object mapping channel names to webhook URLs, e.g.:
    ///   `{"dq-alerts-prod": "https://hooks.slack.com/...", "dq-alerts-gke2": "..."}`
    /// Pipelines select a channel via the `flexstream.io/dq-slack-channel` annotation.
    #[serde(default, skip_serializing)]
    pub slack_channels_secret_env: Option<String>,
    /// Default channel name for pipelines that have no `dq-slack-channel` annotation.
    /// Resolved from the `slack_channels` map loaded via `slack_channels_secret_env`.
    /// Falls back to `slack_webhook` if unset or not found in the map.
    #[serde(default, skip_serializing)]
    pub slack_default_channel: Option<String>,
    /// Env var whose value is a GCP Secret Manager resource name for the DQ-specific
    /// xMatters HTTP trigger. Secret JSON keys: "url", "api_key", "secret" (same shape as
    /// RcaConfig.xmatters_secret_env, but a separate trigger). Pipelines opt in per check
    /// via the `flexstream.io/dq-xmatters` annotation (see DqXMattersOptIn).
    #[serde(default, skip_serializing)]
    pub xmatters_secret_env: Option<String>,
    #[serde(default = "default_dq_check_interval")]
    pub check_interval_secs: u64,
    #[serde(default = "default_dq_cooldown")]
    pub cooldown_minutes: u64,
    /// Kubernetes namespace to watch for PodMonitoring resources.
    #[serde(default = "default_dq_namespace")]
    pub namespace: String,
}

fn default_dq_check_interval() -> u64 { 300 }
fn default_dq_cooldown() -> u64 { 30 }
fn default_dq_namespace() -> String { "flexstream".into() }

/// Optional remote incident-bus configuration for RCA incident publishing.
///
/// `brokers` and the credential env vars are opaque to the core: they are passed
/// through to the registered `KafkaAuthProvider`, which interprets them (the
/// generic provider reads the `KAFKA_*` environment variables instead).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncidentBusConfig {
    pub enabled: bool,
    pub brokers: String,
    pub topic_id: String,
    pub auth_secret_env: String,
    #[serde(default = "default_auth_user_env")]
    pub auth_user_env: String,
}

fn default_auth_user_env() -> String { "INCIDENT_BUS_USER".into() }

// ── Bayesian Tuning Scenario Configuration ──

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioLog {
    pub label: String,
    pub signature: String,
    pub host: String,
    #[serde(default)]
    pub timestamp_offset_secs: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioTopologyNode {
    pub node: String,
    pub neighbors: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioConfig {
    #[serde(default)]
    pub tuning: Option<RcaConfig>,
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub logs: Vec<ScenarioLog>,
    pub topology: Vec<ScenarioTopologyNode>,
    #[serde(default)]
    pub expected_clusters: Option<Vec<Vec<String>>>,
    #[serde(default)]
    pub unexpected_merges: Option<Vec<Vec<String>>>,
}
