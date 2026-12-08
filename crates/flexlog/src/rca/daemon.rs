//! RCA Daemon Loop
//!
//! Rust port of `autonomous_rca.py` main loop.
//! Coordinates polling GCS, evaluating anomalies, generating statistical profiles,
//! and routing them through Vertex AI to PagerDuty/Slack.
//!
//! ## Concurrency Architecture
//!
//! The daemon processes epochs sequentially to guarantee chronological deductive chaining.
//! Within an epoch, correlation window shards are fetched and scored in parallel, and
//! multiple anomalies are processed concurrently with post-hoc cosine deduplication.

use anyhow::Result;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::ObjectStore;
use ahash::AHashMap;
use std::sync::Arc;
use tokio::sync::{watch::Receiver, RwLock};
use tokio::time::{sleep, Duration};
use tracing::{error, info, warn};
use crate::rca::topology::TopologyGraph;

use super::{anomaly, correlation, dispatch, epoch, gemini, profiler, suppression};


/// Shared context cloned into concurrent epoch tasks.
/// All fields are Arc-wrapped for cheap cloning across spawn boundaries.
#[derive(Clone)]
#[allow(dead_code)]
struct EpochContext {
    config: Arc<crate::config::RcaConfig>,
    store: Arc<dyn ObjectStore>,
    embedder: Arc<dyn crate::embed::SignatureEmbedder>,
    reranker: Option<Arc<crate::embed::LogReranker>>,
    dispatch_config: Arc<dispatch::DispatchConfig>,
    producer: Option<Arc<super::incident_publish::IncidentProducer>>,
    narrative_engine: Arc<dyn gemini::NarrativeEngine + Send + Sync>,
    incident_cache: Arc<RwLock<IncidentCache>>,
    suppression_manager: Arc<suppression::SuppressionManager>,
    zone_id: Arc<String>,
    /// Live CSR graph hydrated from the BQ topology lookup tables (primary source, 15-min refresh).
    topology_graph: Arc<arc_swap::ArcSwap<TopologyGraph>>,
    /// Legacy flat map derived from topology_graph (for backward-compat callers).
    topology_map: Arc<arc_swap::ArcSwap<AHashMap<String, crate::rca::topology::TopologyNode>>>,
    structural_embeddings: Arc<arc_swap::ArcSwap<AHashMap<String, Vec<f32>>>>,
    masker: Arc<crate::parser::masking::MaskingEngine>,
    causal_evaluator: Option<Arc<crate::rca::gemini_evaluator::GeminiCausalEvaluator>>,
}


/// Hydrate a `TopologyGraph` from a pluggable hydrator (primary) or YAML (fallback).
///
/// Priority order:
/// 1. A `TopologyHydrator` from the process-wide factory, if one was registered
///    at startup and the `topology_hydrator` config block is present. Open core
///    registers no factory; a deployment overlay plugs one in via
///    [`crate::rca::topology::register_topology_hydrator_factory`].
/// 2. YAML from `topology_uri` (GCS or file://)
async fn load_topology_graph(config: &crate::config::RcaConfig) -> TopologyGraph {
    // Priority 1: pluggable hydrator (runtime-registered extension point)
    if let (Some(hydrator_cfg), Some(factory)) =
        (&config.topology_hydrator, crate::rca::topology::topology_hydrator_factory())
    {
        match factory(hydrator_cfg.clone()) {
            Ok(hydrator) => {
                match tokio::time::timeout(
                    Duration::from_secs(90),
                    hydrator.hydrate(),
                ).await {
                    Ok(Ok(graph)) if graph.node_count() > 0 => {
                        info!("Topology hydrated from registered hydrator: {} nodes, {} edges", graph.node_count(), graph.edge_count());
                        return graph;
                    }
                    Ok(Ok(_)) => warn!("Registered topology hydrator returned empty graph — falling back to YAML"),
                    Ok(Err(e)) => warn!("Registered topology hydrator failed: {} — falling back to YAML", e),
                    Err(_) => warn!("Registered topology hydrator timed out after 90s — falling back to YAML"),
                }
            }
            Err(e) => warn!("Failed to build topology hydrator from config: {} — falling back to YAML", e),
        }
    }

    // Priority 2: YAML (GCS or file://)
    let uri = &config.topology_uri;
    if uri.starts_with("gs://") {
        let parts: Vec<&str> = uri.trim_start_matches("gs://").splitn(2, '/').collect();
        if parts.len() == 2 {
            match crate::rca::topology::fetch_topology_graph_from_gcs_yaml(parts[0], parts[1]).await {
                Ok(g) if g.node_count() > 0 => return g,
                Ok(_) => warn!("YAML topology GCS file empty: {}", uri),
                Err(e) => warn!("Failed to fetch YAML topology from GCS {}: {}", uri, e),
            }
        }
    } else if uri.starts_with("file://") {
        let path = uri.trim_start_matches("file://");
        if let Ok(content) = std::fs::read_to_string(path) {
            if let Ok(parsed) = serde_yaml::from_str::<crate::rca::topology::TopologyDocument>(&content) {
                let mut amap = AHashMap::new();
                for (k, v) in parsed.nodes { amap.insert(k, v); }
                if !amap.is_empty() {
                    let g = TopologyGraph::from_legacy_map(&amap);
                    info!("Topology loaded from YAML file {}: {} nodes", path, g.node_count());
                    return g;
                }
            }
        }
    }

    warn!("No topology loaded — using empty graph (all incidents will use no_path_penalty)");
    TopologyGraph::empty()
}


/// Everything needed to emit an ongoing incident with evolving state.
///
/// The profile fields (`error_distribution`, `temporal_cascade`, `severity_mix`)
/// are live native structs that are re-profiled every epoch from the sliding window.
/// The narrative is conditionally re-generated when the profile materially changes.
#[derive(Clone, Debug)]
pub struct CachedIncident {
    // ─── Identity ───
    pub corr_id: String,
    pub incident_name: String,

    // ─── Signature Embeddings (for SIMD matching) ───
    /// The original Bayesian cluster's signature embeddings (immutable after creation)
    pub signature_embeddings: Vec<Vec<f32>>,
    /// The original signature strings (immutable after creation)
    pub signatures: Vec<String>,

    // ─── Blast Radius (authoritative) ───
    /// Deduplicated host set — THE source of truth for blast_radius
    pub hosts: ahash::AHashSet<String>,

    // ─── Temporal Bookkeeping ───
    pub created_epoch: i64,
    pub last_seen_epoch: i64,
    pub epoch_count: u32,

    // ─── Cached Emission Payload ───
    pub primary_anomaly: anomaly::Anomaly,
    pub rca_narrative: Option<String>,
    pub canonical_fault: Option<String>,
    pub severity: i32,
    pub osi_layer_classification: Option<String>,
    pub correlation_math_json: Option<String>,
    pub max_llr_propagation: f32,
    pub zone_id: String,
    pub domain: String,
    pub layer: String,
    pub spark_host: String,
    pub spark_error: String,
    pub fire_host: String,
    pub fire_error: String,
    pub fire_pct: f32,
    /// Live error distribution — re-profiled every epoch from the sliding window
    pub error_distribution: Vec<profiler::ErrorFrequency>,
    /// Live temporal cascade — re-profiled every epoch from the sliding window
    pub temporal_cascade: Vec<profiler::CascadeEntry>,
    /// Live severity mix — re-profiled every epoch from the sliding window
    pub severity_mix: AHashMap<u8, usize>,
    pub anomaly_embedding: Vec<f32>,
    pub cosine_threshold: f32,
    pub rerank_model: Option<String>,
    pub rerank_threshold: f32,
    pub rerank_confidence: f32,
    pub unique_templates: usize,
    pub last_alerted_epoch: i64,
}

impl CachedIncident {
    /// Check if the new profile represents a material change from the cached state.
    /// Material change = new hosts joined, new signatures appeared, or blast radius grew.
    pub fn has_materially_changed(&self, new_profile: &profiler::StatisticalProfile) -> bool {
        // Blast radius grew
        if new_profile.hosts.len() > self.hosts.len() {
            return true;
        }
        // Number of signatures changed
        if new_profile.error_distribution.len() != self.error_distribution.len() {
            return true;
        }
        // A new host appeared in any existing signature
        for new_ed in &new_profile.error_distribution {
            let cached_ed = self.error_distribution.iter()
                .find(|e| e.signature == new_ed.signature);
            if let Some(cached) = cached_ed {
                if new_ed.hosts_affected > cached.hosts_affected {
                    return true;
                }
            } else {
                return true; // entirely new signature
            }
        }
        false
    }
}

/// Single unified incident cache — replaces CooldownState + CooldownCache + generate_ongoing_batch.
///
/// The cache IS the single source of truth for blast radius and evolving incident state.
/// Per-epoch re-profiling updates the error distribution, temporal cascade, and narrative
/// when the profile materially changes.
pub struct IncidentCache {
    /// Active incidents keyed by correlation_id
    pub incidents: AHashMap<String, CachedIncident>,
    /// Pre-computed signature matrix: [N × 384], row-major for SIMD cosine
    signature_matrix: Vec<f32>,
    /// corr_id for each row in the matrix
    signature_order: Vec<String>,
    /// Dirty flag — rebuild matrix on next classify call
    matrix_dirty: bool,
}

impl IncidentCache {
    pub fn new() -> Self {
        Self {
            incidents: AHashMap::new(),
            signature_matrix: Vec::new(),
            signature_order: Vec::new(),
            matrix_dirty: false,
        }
    }

    /// Register a new incident from a Gemini cluster, snapshotting all emission fields.
    pub fn register_incident(&mut self, incident: CachedIncident) {
        self.incidents.insert(incident.corr_id.clone(), incident);
        self.matrix_dirty = true;
    }

    /// Update an ongoing incident with a fresh re-profiled state.
    ///
    /// Updates hosts, profile fields, and optionally narrative/severity if Gemini
    /// was re-invoked due to a material change.
    pub fn update_profile(
        &mut self,
        corr_id: &str,
        new_profile: &profiler::StatisticalProfile,
        narrative: Option<String>,
        canonical_fault: Option<String>,
        severity: Option<i32>,
        epoch_ts: i64,
        correlation_math_json: Option<String>,
    ) {
        if let Some(incident) = self.incidents.get_mut(corr_id) {
            incident.last_seen_epoch = epoch_ts;
            incident.epoch_count += 1;

            // Update hosts from the re-profiled data
            for h in &new_profile.hosts {
                incident.hosts.insert(h.clone());
            }

            // Update live profile structs
            // Accumulate error_distribution instead of overwriting to preserve full incident history
            for new_ed in &new_profile.error_distribution {
                if let Some(existing) = incident.error_distribution.iter_mut().find(|ed| ed.signature == new_ed.signature) {
                    existing.max_severity = existing.max_severity.min(new_ed.max_severity);
                    existing.count += new_ed.count;
                    for h in &new_ed.hosts {
                        if !existing.hosts.contains(h) {
                            existing.hosts.push(h.clone());
                        }
                    }
                    existing.hosts.sort();
                } else {
                    incident.error_distribution.push(new_ed.clone());
                }
            }

            // Accumulate temporal_cascade and deduplicate by (host, signature)
            for new_tc in &new_profile.temporal_cascade {
                let mut found = false;
                for existing in incident.temporal_cascade.iter_mut() {
                    if existing.host == new_tc.host && existing.masked_signature == new_tc.masked_signature {
                        if new_tc.first_seen_ns < existing.first_seen_ns {
                            existing.first_seen_ns = new_tc.first_seen_ns;
                        }
                        found = true;
                        break;
                    }
                }
                if !found {
                    incident.temporal_cascade.push(new_tc.clone());
                }
            }
            incident.temporal_cascade.sort_by_key(|tc| tc.first_seen_ns);

            incident.severity_mix = new_profile.severity_mix.clone();
            incident.fire_host = new_profile.fire_host.clone();
            incident.fire_error = new_profile.fire_error.clone();
            incident.fire_pct = new_profile.fire_pct;

            // Update narrative if Gemini was re-invoked
            if let Some(narr) = narrative {
                incident.rca_narrative = Some(narr);
            }
            if let Some(fault) = canonical_fault {
                incident.canonical_fault = Some(fault);
            }
            if let Some(sev) = severity {
                incident.severity = sev;
            }

            // Refresh Bayesian math metadata when profile materially changed
            if let Some(math) = correlation_math_json {
                incident.correlation_math_json = Some(math);
            }
        }
    }

    /// Record that a Slack/PD thread update was dispatched for this incident.
    pub fn mark_alerted(&mut self, corr_id: &str, epoch_ts: i64) {
        if let Some(inc) = self.incidents.get_mut(corr_id) {
            inc.last_alerted_epoch = epoch_ts;
        }
    }

    /// Evict incidents that haven't been seen in `ttl_seconds`.
    pub fn evict_stale(&mut self, current_epoch: i64, ttl_seconds: i64) {
        let before = self.incidents.len();
        self.incidents.retain(|_, inc| (current_epoch - inc.last_seen_epoch) < ttl_seconds);
        if self.incidents.len() < before {
            self.matrix_dirty = true;
        }
    }

    /// Rebuild the flattened signature matrix from all active incidents.
    fn rebuild_matrix(&mut self) {
        self.signature_order.clear();
        self.signature_matrix.clear();
        for (corr_id, incident) in &self.incidents {
            for emb in &incident.signature_embeddings {
                self.signature_matrix.extend_from_slice(emb);
                self.signature_order.push(corr_id.clone());
            }
        }
        self.matrix_dirty = false;
    }

    /// Ensure the matrix is up-to-date.
    pub fn ensure_matrix(&mut self) {
        if self.matrix_dirty {
            self.rebuild_matrix();
        }
    }

    /// Check if a signature is already tracked by any active incident (for crash-loop detection).
    /// Returns true if at least one host has no matching cached signature → emergent.
    pub fn is_emergent_signature(
        &self,
        hosts: &[String],
        sig_embedding: &[f32],
        emergent_threshold: f32,
    ) -> bool {
        for host in hosts {
            let is_repeat = self.incidents.values().any(|inc| {
                if !inc.hosts.contains(host) {
                    return false;
                }
                inc.signature_embeddings.iter().any(|emb| {
                    correlation::cosine_similarity(sig_embedding, emb) >= emergent_threshold
                })
            });
            if !is_repeat {
                return true;
            }
        }
        false
    }
}

/// Batch-classify all sparks against active incidents using a single matrix multiply.
///
/// Returns: (ongoing: map of corr_id → matched sparks, new: sparks needing Gemini clustering)
pub fn batch_classify_sparks(
    sparks: &[anomaly::Anomaly],
    cache: &IncidentCache,
    threshold: f32,
    undirected_topo: &AHashMap<&String, Vec<&String>>,
    max_hops: usize,
) -> (AHashMap<String, Vec<anomaly::Anomaly>>, Vec<anomaly::Anomaly>) {
    if cache.incidents.is_empty() || sparks.is_empty() {
        return (AHashMap::new(), sparks.to_vec());
    }

    let n_sparks = sparks.len();
    let n_signatures = cache.signature_order.len();
    let dim = if cache.signature_matrix.is_empty() { 384 } else { cache.signature_matrix.len() / n_signatures };

    // Normalize spark embeddings
    let mut spark_norms: Vec<f32> = Vec::with_capacity(n_sparks);
    for s in sparks {
        let norm: f32 = s.embedding.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-8);
        spark_norms.push(norm);
    }

    // Normalize cached signature embeddings
    let mut sig_norms: Vec<f32> = Vec::with_capacity(n_signatures);
    for j in 0..n_signatures {
        let offset = j * dim;
        let norm: f32 = cache.signature_matrix[offset..offset + dim].iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-8);
        sig_norms.push(norm);
    }

    // Classify each spark: find best matching incident
    let mut ongoing: AHashMap<String, Vec<anomaly::Anomaly>> = AHashMap::new();
    let mut new_sparks: Vec<anomaly::Anomaly> = Vec::new();

    for (i, spark) in sparks.iter().enumerate() {
        let mut best_sim = 0.0f32;
        let mut best_corr_id: Option<&str> = None;

        for j in 0..n_signatures {
            let offset = j * dim;
            let dot: f32 = spark.embedding.iter()
                .zip(cache.signature_matrix[offset..offset + dim].iter())
                .map(|(a, b)| a * b)
                .sum();
            let sim = dot / (spark_norms[i] * sig_norms[j]);

            let corr_id = &cache.signature_order[j];
            if let Some(incident) = cache.incidents.get(corr_id) {
                // Check if there is a topological path between the spark's host and the incident's spark_host
                let has_path = crate::rca::math::min_hop_distance(
                    &[spark.host.clone()],
                    &[incident.spark_host.clone()],
                    undirected_topo,
                    max_hops,
                ).is_some();

                if !has_path {
                    continue; // Skip topologically disconnected (different regions)
                }

                // Exact string match always wins
                if incident.signatures.iter().any(|s| s == &spark.signature) {
                    best_corr_id = Some(corr_id.as_str());
                    break; // Perfect match, no need to check further
                }

                // Full threshold only — no relaxed threshold, no host bypass
                if sim >= threshold && sim > best_sim {
                    best_sim = sim;
                    best_corr_id = Some(corr_id.as_str());
                }
            }
        }

        if let Some(corr_id) = best_corr_id {
            ongoing.entry(corr_id.to_string()).or_default().push(spark.clone());
        } else {
            new_sparks.push(spark.clone());
        }
    }

    (ongoing, new_sparks)
}

/// Result from processing a single spark — used to merge cooldown updates
/// after concurrent epoch processing completes.
#[allow(dead_code)]
struct SparkResult {
    message: String,
    embedding: Vec<f32>,
    epoch_ts: i64,
    /// If Some(idx), this was an ongoing chain update extending cooldown at this index
    chained_idx: Option<usize>,
}

/// Resolve xMatters credentials via the registered secret resolver.
/// Returns (url, api_key, secret) — all empty strings if unconfigured or on error.
async fn resolve_xmatters_secret(config: &crate::config::RcaConfig) -> (String, String, String) {
    resolve_xmatters_secret_env(config.xmatters_secret_env.as_deref()).await
}

/// Same as `resolve_xmatters_secret`, keyed directly by the env var name so the DQ
/// trigger (DataQualityConfig.xmatters_secret_env) can reuse it.
async fn resolve_xmatters_secret_env(env_var: Option<&str>) -> (String, String, String) {
    let empty = || (String::new(), String::new(), String::new());
    let Some(env_var) = env_var else { return empty() };
    let raw = std::env::var(env_var).unwrap_or_default();
    if !raw.starts_with("projects/") { return empty() }
    match flexstream_kafka_client::secret_resolver().get_secret(&raw).await {
        Ok(s) => match serde_json::from_str::<serde_json::Value>(&s) {
            Ok(v) => {
                let url = v["url"].as_str().unwrap_or("").to_string();
                let key = v["api_key"].as_str().unwrap_or("").to_string();
                let secret = v["secret"].as_str().unwrap_or("").to_string();
                info!("xMatters credentials resolved from secret manager");
                (url, key, secret)
            }
            Err(e) => { warn!("Failed to parse xMatters secret JSON: {}", e); empty() }
        },
        Err(e) => { warn!("Failed to resolve xMatters secret: {}", e); empty() }
    }
}

pub async fn run_rca_mode(config: crate::config::RcaConfig, masking_config: crate::config::MaskingConfig, mut shutdown: Receiver<bool>) {
    // Prefer YAML zone_id, fallback to env var, fallback to pipeline
    let zone_id = config.zone_id.clone()
        .or_else(|| std::env::var("ZONE_ID").ok())
        .unwrap_or_else(|| config.pipeline.clone());

    info!("{}", "=".repeat(60));
    info!("Autonomous RCA Agent — Self-Contained Edition (Rust)");
    info!("  Bucket:     gs://{}/{}", config.gcs_bucket, config.gcs_prefix);
    info!("  Pipeline:   {}", config.pipeline);
    info!("  Zone ID:    {}", zone_id);
    info!("  Interval:   {}s", config.epoch_interval);
    info!("  Window:     {} epochs", config.correlation_window);
    info!("  Threshold:  {}", config.similarity_threshold);
    info!("  Re-Rank:    {} (threshold {})", if config.rerank_enabled { "JINA-turbo-en-v1" } else { "disabled" }, config.rerank_threshold);
    info!("  Poll every: {}s", config.poll_interval_secs);
    info!("{}", "=".repeat(60));

    let embedder: Arc<dyn crate::embed::SignatureEmbedder> = if config.embedding_method == "bge" {
        info!("Embedding method: BGE-small-en-v1.5 (neural)");
        Arc::new(crate::embed::LogEmbedder::new().unwrap())
    } else {
        info!("Embedding method: Jaccard bag-of-words (deterministic)");
        Arc::new(crate::embed::JaccardEmbedder::new())
    };

    // Initialize cross-encoder re-ranker (Stage 2 precision model)
    let reranker = if config.rerank_enabled {
        match crate::embed::LogReranker::new() {
            Ok(r) => Some(Arc::new(r)),
            Err(e) => {
                warn!("Cross-encoder re-ranker failed to initialize, falling back to cosine-only: {}", e);
                None
            }
        }
    } else {
        info!("Cross-encoder re-ranking disabled by config.");
        None
    };

    // Initialize dependencies
    let store: Arc<dyn ObjectStore> = match GoogleCloudStorageBuilder::new()
        .with_bucket_name(&config.gcs_bucket)
        .build()
    {
        Ok(s) => Arc::new(s),
        Err(e) => {
            error!("Failed to initialize object_store for GCS: {}", e);
            std::process::exit(1);
        }
    };

    // Hydrate topology: the BQ topology lookup tables → YAML fallback
    let initial_graph = load_topology_graph(&config).await;
    let initial_legacy_map = initial_graph.to_legacy_map();
    let initial_struct_embs = AHashMap::new();

    let topology_graph = Arc::new(arc_swap::ArcSwap::from_pointee(initial_graph));
    let topology_map   = Arc::new(arc_swap::ArcSwap::from_pointee(initial_legacy_map));

    let slack_webhook = if let Some(env_var) = &config.slack_webhook_secret_env {
        let raw = std::env::var(env_var).unwrap_or_default();
        if raw.starts_with("projects/") {
            match flexstream_kafka_client::secret_resolver().get_secret(&raw).await {
                Ok(s) => { info!("Slack webhook resolved from secret manager"); s }
                Err(e) => {
                    warn!("Failed to resolve Slack webhook secret, falling back to config value: {}", e);
                    config.slack_webhook.clone()
                }
            }
        } else {
            raw
        }
    } else {
        config.slack_webhook.clone()
    };

    let (xmatters_url, xmatters_api_key, xmatters_secret) = resolve_xmatters_secret(&config).await;

    let dispatch_config = Arc::new(dispatch::DispatchConfig {
        slack_webhook,
        pd_webhook: config.pagerduty_webhook.clone(),
        zone_id: zone_id.clone(),
        xmatters_url,
        xmatters_api_key,
        xmatters_secret,
        forensics_base_url: config.forensics_base_url.clone(),
    });

    let producer = if let Some(incident_bus) = &config.incident_bus {
        if incident_bus.enabled {
            let raw_secret = std::env::var(&incident_bus.auth_secret_env).unwrap_or_default();
            let secret = if raw_secret.starts_with("projects/") {
                match flexstream_kafka_client::secret_resolver().get_secret(&raw_secret).await {
                    Ok(s) => s,
                    Err(e) => {
                        warn!("Failed to resolve incident-bus secret, falling back to empty string: {}", e);
                        String::new()
                    }
                }
            } else {
                raw_secret
            };
            let user = std::env::var(&incident_bus.auth_user_env).unwrap_or_default();
            match super::incident_publish::IncidentProducer::new(
                &incident_bus.brokers,
                &incident_bus.topic_id,
                &user,
                &secret,
            ).await {
                Ok(p) => Some(Arc::new(p)),
                Err(e) => {
                    warn!("Failed to initialize incident-bus producer, Kafka integration disabled: {:?}", e);
                    None
                }
            }
        } else {
            info!("Incident-bus Kafka integration is disabled via configuration.");
            None
        }
    } else {
        info!("Incident-bus Kafka integration is missing from configuration.");
        None
    };

    let suppression_manager = Arc::new(
        suppression::SuppressionManager::new(&config.gcs_bucket, &format!("{}/suppressions.json", config.gcs_prefix))
    );

    let gemini_config = gemini::GeminiConfig::from_env();
    let narrative_engine: Arc<dyn gemini::NarrativeEngine + Send + Sync> =
        match gemini::VertexGeminiEngine::new(gemini_config.clone()).await {
            Ok(engine) => Arc::new(engine),
            Err(e) => {
                warn!("Vertex AI Gemini failed to initialize, falling back to heuristics: {}", e);
                Arc::new(gemini::HeuristicEngine)
            }
        };

    let flex_rca_gemini_config = crate::rca::gemini_evaluator::GeminiConfig {
        project_id: gemini_config.project_id.clone(),
        location: gemini_config.location.clone(),
        model: gemini_config.model.clone(),
        timeout_secs: config.gemini_timeout_secs,
    };
    let causal_evaluator = match crate::rca::gemini_evaluator::GeminiCausalEvaluator::new(flex_rca_gemini_config).await {
        Ok(eval) => Some(Arc::new(eval)),
        Err(e) => {
            tracing::warn!("Failed to init GeminiCausalEvaluator: {}", e);
            None
        }
    };

    let mut last_epoch = match epoch::poll_max_epoch(store.as_ref(), &config).await {
        Ok(ts) => ts,
        Err(e) => {
            error!("Failed initial GCS poll: {}", e);
            0
        }
    };

    info!("Initial epoch: {}", last_epoch);

    let config = Arc::new(config);
    let incident_cache = Arc::new(RwLock::new(IncidentCache::new()));
    let _cooldown_seconds = (config.cooldown_cache_minutes as i64) * 60;
    let lifetime_seconds = (config.incident_lifetime_minutes as i64) * 60;

    let epoch_ctx = EpochContext {
        masker: Arc::new(crate::parser::masking::MaskingEngine::new(&masking_config)),
        config: config.clone(),
        store: store.clone(),
        embedder,
        reranker,
        dispatch_config,
        producer,
        narrative_engine,
        incident_cache: incident_cache.clone(),
        suppression_manager: suppression_manager.clone(),
        zone_id: Arc::new(zone_id),
        topology_graph: topology_graph.clone(),
        topology_map: topology_map.clone(),
        structural_embeddings: Arc::new(arc_swap::ArcSwap::from_pointee(initial_struct_embs)),
        causal_evaluator,
    };


    // 15-minute topology refresh: BQ hydration → legacy map → structural embeddings
    let graph_refresher = epoch_ctx.topology_graph.clone();
    let map_refresher   = epoch_ctx.topology_map.clone();
    let emb_refresher   = epoch_ctx.structural_embeddings.clone();
    let refresh_config  = config.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(900));
        loop {
            interval.tick().await;
            match tokio::time::timeout(
                Duration::from_secs(120),
                load_topology_graph(&refresh_config),
            ).await {
                Ok(new_graph) => {
                    info!("Topology refreshed: {} nodes, {} edges", new_graph.node_count(), new_graph.edge_count());
                    let new_legacy = new_graph.to_legacy_map();
                    let new_embs = AHashMap::new();
                    emb_refresher.store(Arc::new(new_embs));
                    map_refresher.store(Arc::new(new_legacy));
                    graph_refresher.store(Arc::new(new_graph));
                }
                Err(_) => warn!("Topology refresh timed out after 120s — keeping existing graph"),
            }
        }
    });


    let mut consecutive_failures = 0;
    let poll_interval = Duration::from_secs(config.poll_interval_secs);

    let dq_check_interval = config.data_quality.as_ref()
        .map(|dq| Duration::from_secs(dq.check_interval_secs));
    let mut dq_cooldown: std::collections::HashMap<String, std::time::Instant> = std::collections::HashMap::new();
    let mut dq_firing_since: std::collections::HashMap<String, std::time::Instant> = std::collections::HashMap::new();
    let mut dq_dashboard_cache: std::collections::HashMap<String, (String, std::time::Instant)> = std::collections::HashMap::new();
    let mut last_dq_check = std::time::Instant::now()
        .checked_sub(dq_check_interval.unwrap_or(Duration::from_secs(0)))
        .unwrap_or_else(std::time::Instant::now);
    let kube_client = if config.data_quality.is_some() {
        match kube::Client::try_default().await {
            Ok(c) => { info!("DQ: Kubernetes client initialized"); Some(c) }
            Err(e) => { warn!("DQ: failed to initialize Kubernetes client, data quality checks disabled: {}", e); None }
        }
    } else {
        None
    };
    let dq_slack_channels: std::collections::HashMap<String, String> = if let Some(dq_cfg) = config.data_quality.as_ref() {
        if let Some(env_var) = &dq_cfg.slack_channels_secret_env {
            let raw = std::env::var(env_var).unwrap_or_default();
            if raw.starts_with("projects/") {
                match flexstream_kafka_client::secret_resolver().get_secret(&raw).await {
                    Ok(s) => match serde_json::from_str::<std::collections::HashMap<String, String>>(&s) {
                        Ok(map) => { info!("DQ: resolved {} Slack channel(s) from secret manager", map.len()); map }
                        Err(e) => { warn!("DQ: failed to parse Slack channels secret as JSON: {}", e); std::collections::HashMap::new() }
                    },
                    Err(e) => { warn!("DQ: failed to fetch Slack channels secret: {}", e); std::collections::HashMap::new() }
                }
            } else {
                serde_json::from_str(&raw).unwrap_or_default()
            }
        } else {
            std::collections::HashMap::new()
        }
    } else {
        std::collections::HashMap::new()
    };
    let dq_xmatters: Option<super::data_quality::DqXMatters> = match config.data_quality.as_ref() {
        Some(dq_cfg) if dq_cfg.xmatters_secret_env.is_some() => {
            let (url, api_key, secret) = resolve_xmatters_secret_env(dq_cfg.xmatters_secret_env.as_deref()).await;
            if url.is_empty() {
                warn!("DQ: xmatters_secret_env set but no xMatters URL resolved — DQ xMatters paging disabled");
                None
            } else {
                info!("DQ: xMatters paging enabled for opted-in pipelines (CRITICAL only)");
                Some(super::data_quality::DqXMatters { url, api_key, secret, zone_id: epoch_ctx.zone_id.to_string() })
            }
        }
        _ => None,
    };

    loop {
        // Wait or shut down
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!("RCA Agent received shutdown signal.");
                    break;
                }
            }
            _ = sleep(poll_interval) => {}
        }

        // Sync suppression config (happens before concurrent processing — no lock contention)
        suppression_manager.sync(store.as_ref()).await;

        let curr_epoch = match epoch::poll_max_epoch(store.as_ref(), &config).await {
            Ok(ts) => {
                consecutive_failures = 0;
                ts
            }
            Err(e) => {
                consecutive_failures += 1;
                if consecutive_failures > 3 {
                    error!("Persistent GCS connectivity failure after {} attempts: {}", consecutive_failures, e);
                } else {
                    warn!("Transient GCS poll glitch (attempt {}/3): {}", consecutive_failures, e);
                }
                continue;
            }
        };

        if curr_epoch > last_epoch {
            if last_epoch == 0 {
                // Agent booted against an empty bucket. Prevent 1970 backfill crash.
                last_epoch = curr_epoch - config.epoch_interval;
            }
            // Process aligned epochs since last checked
            let mut ts = last_epoch + config.epoch_interval;
            let mut new_epochs = Vec::new();
            while ts <= curr_epoch {
                new_epochs.push(ts);
                ts += config.epoch_interval;
            }

            info!("New data: {} epochs ({} → {}), processing sequentially", new_epochs.len(), last_epoch, curr_epoch);

            // Sequential epoch processing to guarantee chronological deductive chaining
            for epoch_ts in new_epochs {
                // Evict per-epoch so the reference time matches the epoch being processed,
                // not the batch-latest epoch. Avoids premature eviction of incidents that
                // would have chained through intermediate catch-up epochs.
                {
                    let mut cache = incident_cache.write().await;
                    cache.evict_stale(epoch_ts, lifetime_seconds);
                }
                let ctx = epoch_ctx.clone();
                match process_single_epoch(epoch_ts, ctx).await {
                    Ok(spark_results) => {
                        if !spark_results.is_empty() {
                            info!("Epoch {} produced {} incident(s)", epoch_ts, spark_results.len());
                        }
                    }
                    Err(e) => {
                        warn!("Epoch {} processing failed: {}", epoch_ts, e);
                    }
                }
            }

            last_epoch = curr_epoch;
        }

        // Data quality check (runs on every poll iteration, gated by check_interval)
        if let (Some(dq_cfg), Some(interval), Some(kube)) = (config.data_quality.as_ref(), dq_check_interval, kube_client.as_ref()) {
            if last_dq_check.elapsed() >= interval {
                let _zone = epoch_ctx.zone_id.as_ref().as_str().to_string();
                super::data_quality::check_all(dq_cfg, &dq_slack_channels, dq_xmatters.as_ref(), kube, &mut dq_cooldown, &mut dq_firing_since, &mut dq_dashboard_cache).await;
                last_dq_check = std::time::Instant::now();
            }
        }
    }
}

pub async fn run_rca_backfill(full_config: crate::config::FlexLogConfig, start_epoch: i64, end_epoch: i64) {
    let config = full_config.rca.clone().unwrap();
    let zone_id = config.zone_id.clone()
        .or_else(|| std::env::var("ZONE_ID").ok())
        .unwrap_or_else(|| config.pipeline.clone());

    info!("{}", "=".repeat(60));
    info!("Autonomous RCA Agent — Backfill Mode");
    info!("  Bucket:     gs://{}/{}", config.gcs_bucket, config.gcs_prefix);
    info!("  Pipeline:   {}", config.pipeline);
    info!("  Zone ID:    {}", zone_id);
    info!("  Start:      {}", start_epoch);
    info!("  End:        {}", end_epoch);
    info!("{}", "=".repeat(60));

    let embedder: Arc<dyn crate::embed::SignatureEmbedder> = if config.embedding_method == "bge" {
        info!("Embedding method: BGE-small-en-v1.5 (neural)");
        Arc::new(crate::embed::LogEmbedder::new().unwrap())
    } else {
        info!("Embedding method: Jaccard bag-of-words (deterministic)");
        Arc::new(crate::embed::JaccardEmbedder::new())
    };
    let reranker = if config.rerank_enabled {
        match crate::embed::LogReranker::new() {
            Ok(r) => Some(Arc::new(r)),
            Err(e) => {
                warn!("Cross-encoder re-ranker failed: {}", e);
                None
            }
        }
    } else { None };

    let store: Arc<dyn ObjectStore> = Arc::new(GoogleCloudStorageBuilder::new().with_bucket_name(&config.gcs_bucket).build().unwrap());
    // Hydrate topology: the BQ topology lookup tables → YAML fallback (backfill mode uses same pipeline)
    let initial_graph = load_topology_graph(&config).await;
    let initial_legacy_map = initial_graph.to_legacy_map();

    let topology_graph = Arc::new(arc_swap::ArcSwap::from_pointee(initial_graph));
    let topology_map   = Arc::new(arc_swap::ArcSwap::from_pointee(initial_legacy_map));

    let slack_webhook = if let Some(env_var) = &config.slack_webhook_secret_env {
        let raw = std::env::var(env_var).unwrap_or_default();
        if raw.starts_with("projects/") {
            match flexstream_kafka_client::secret_resolver().get_secret(&raw).await {
                Ok(s) => { info!("Slack webhook resolved from secret manager"); s }
                Err(e) => {
                    warn!("Failed to resolve Slack webhook secret, falling back to config value: {}", e);
                    config.slack_webhook.clone()
                }
            }
        } else {
            raw
        }
    } else {
        config.slack_webhook.clone()
    };

    let (xmatters_url, xmatters_api_key, xmatters_secret) = resolve_xmatters_secret(&config).await;

    let dispatch_config = Arc::new(dispatch::DispatchConfig {
        slack_webhook,
        pd_webhook: config.pagerduty_webhook.clone(),
        zone_id: zone_id.clone(),
        xmatters_url,
        xmatters_api_key,
        xmatters_secret,
        forensics_base_url: config.forensics_base_url.clone(),
    });

    let mock_prefix = config.gcs_output_prefix.clone()
        .unwrap_or_else(|| format!("{}-regional-incidents", config.gcs_prefix));
    let producer = Some(Arc::new(crate::rca::incident_publish::IncidentProducer::new_mock(store.clone(), &mock_prefix).unwrap()));
    let suppression_manager = Arc::new(suppression::SuppressionManager::new(&config.gcs_bucket, &format!("{}/suppressions.json", config.gcs_prefix)));

    let gemini_config = gemini::GeminiConfig::from_env();
    let narrative_engine: Arc<dyn gemini::NarrativeEngine + Send + Sync> = match gemini::VertexGeminiEngine::new(gemini_config.clone()).await {
        Ok(engine) => Arc::new(engine),
        Err(_) => Arc::new(gemini::HeuristicEngine),
    };
    
    let flex_rca_gemini_config = crate::rca::gemini_evaluator::GeminiConfig {
        project_id: gemini_config.project_id.clone(),
        location: gemini_config.location.clone(),
        model: gemini_config.model.clone(),
        timeout_secs: config.gemini_timeout_secs,
    };
    let causal_evaluator = match crate::rca::gemini_evaluator::GeminiCausalEvaluator::new(flex_rca_gemini_config).await {
        Ok(eval) => Some(Arc::new(eval)),
        Err(e) => {
            tracing::warn!("Failed to init GeminiCausalEvaluator: {}", e);
            None
        }
    };

    let incident_cache = Arc::new(RwLock::new(IncidentCache::new()));
    let _cooldown_seconds = (config.cooldown_cache_minutes as i64) * 60;
    let lifetime_seconds = (config.incident_lifetime_minutes as i64) * 60;

    let masker = Arc::new(crate::parser::masking::MaskingEngine::new(&full_config.source.masking));

    let epoch_ctx = EpochContext {
        config: Arc::new(config.clone()),
        store: store.clone(),
        embedder,
        reranker,
        dispatch_config,
        producer,
        narrative_engine,
        incident_cache: incident_cache.clone(),
        suppression_manager: suppression_manager.clone(),
        zone_id: Arc::new(zone_id),
        topology_graph: topology_graph.clone(),
        topology_map: topology_map.clone(),
        structural_embeddings: Arc::new(arc_swap::ArcSwap::from_pointee(AHashMap::new())),
        masker,
        causal_evaluator,
    };


    let mut ts = start_epoch;
    while ts <= end_epoch {
        {
            let mut cache = incident_cache.write().await;
            cache.evict_stale(ts, lifetime_seconds);
        }

        let ctx = epoch_ctx.clone();
        match process_single_epoch(ts, ctx).await {
            Ok(spark_results) => {
                if !spark_results.is_empty() {
                    info!("Epoch {} produced {} incident(s)", ts, spark_results.len());
                }
            }
            Err(e) => {
                warn!("Epoch {} processing failed: {}", ts, e);
            }
        }
        
        if let Some(producer) = &epoch_ctx.producer {
            producer.flush_mock().await;
        }

        ts += config.epoch_interval;
    }
}

/// Process a single epoch — detects anomalies, runs correlation, dispatches webhooks.
///
/// Returns a list of spark results that were committed (used for post-hoc dedup
/// in the parent loop, though cooldown cache is updated inline via RwLock).

/// Process a single epoch — detects anomalies, runs LLM causal clustering, builds profiles, dispatches webhooks.
async fn process_single_epoch(
    epoch_ts: i64,
    ctx: EpochContext,
) -> Result<Vec<SparkResult>> {
    let _epoch_timer = crate::metrics::RCA_EPOCH_DURATION.start_timer();
    use arrow::compute::concat_batches;

    let config = &*ctx.config;

    // 1. Fetch current epoch shard
    let mut current_batch = match epoch::read_shard(ctx.store.as_ref(), config, epoch_ts).await {
        Ok(b) => b,
        Err(e) => {
            warn!("Failed to read shard at epoch {}: {}", epoch_ts, e);
            return Ok(Vec::new());
        }
    };

    // Promote Heartbeat to severity 3 (WARNING) in memory for backfill testing
    current_batch = crate::rca::epoch::promote_heartbeat_severity(&current_batch);

    // 2. Detect sparks in current epoch
    let sparks = anomaly::find_sparks(&current_batch, &*ctx.embedder, &ctx.masker);
    crate::metrics::RCA_ANOMALIES_DETECTED.inc_by(sparks.len() as u64);
    if sparks.is_empty() {
        info!("Verified epoch {} (cluster healthy, 0 anomalies)", epoch_ts);
        return Ok(Vec::new());
    }

    // 3. Cull sparks (Suppression)
    let mut unsuppressed_sparks = Vec::new();
    let mut committed = Vec::new();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64();

    for anomaly in sparks {
        // Suppression check
        if matches!(ctx.suppression_manager.evaluate(&anomaly.embedding, now), suppression::SuppressionResult::Suppressed { .. }) {
            info!("Semantic anomaly suppressed by known noise patterns.");
            continue;
        }
        unsuppressed_sparks.push(anomaly);
    }

    // 4. Batch Cooldown Classification
    let (ongoing_groups, new_sparks) = {
        let mut cache = ctx.incident_cache.write().await;
        cache.ensure_matrix();
        let topo_load = ctx.topology_map.load();
        let undirected = crate::rca::math::build_undirected_topo(&**topo_load);
        batch_classify_sparks(
            &unsuppressed_sparks, &cache, config.similarity_threshold,
            &undirected, config.bayes_max_hops
        )
    };

    // ═══════════════════════════════════════════════════════════════════════
    // CONTEXT ASSEMBLY — Shared by both ongoing and new-incident paths
    // ═══════════════════════════════════════════════════════════════════════
    // Hoisted above Section 5 so ongoing re-profiling shares the window batch
    // and pre-computed embeddings with the new-incident path.

    let has_ongoing = !ongoing_groups.is_empty();
    let has_new = !new_sparks.is_empty();

    if !has_ongoing && !has_new {
        let mut cache = ctx.incident_cache.write().await;
        cache.ensure_matrix();
        return Ok(committed);
    }

    info!("Epoch {} has {} ongoing group(s) and {} new spark(s). Entering Context Assembly.", epoch_ts, ongoing_groups.len(), new_sparks.len());

    // Build the sliding window batch
    let mut batches = vec![current_batch.clone()];
    for w in 1..=config.spark_lookback_epochs {
        let w_ts = epoch_ts - (w as i64 * config.epoch_interval);
        if let Ok(b) = epoch::read_shard(ctx.store.as_ref(), config, w_ts).await {
            batches.push(b);
        }
    }
    let schema = current_batch.schema();
    let window_batch = concat_batches(&schema, &batches).unwrap_or(current_batch.clone());

    // Pre-compute unique embeddings once for the entire window (shared by both paths)
    let (unique_msgs_vec, unique_embs_vec) = correlation::extract_unique_embeddings(&window_batch, &*ctx.embedder);

    // ═══════════════════════════════════════════════════════════════════════
    // 5. Process Ongoing Incidents — Per-Epoch Re-Profiling + Conditional Re-Narration
    let topo_load = ctx.topology_map.load();
    let undirected_topo = crate::rca::math::build_undirected_topo(&**topo_load);

    for (corr_id, matched_sparks) in ongoing_groups {
        // Snapshot the cached incident for re-profiling (read-only access)
        let cached_incident = {
            let cache = ctx.incident_cache.read().await;
            cache.incidents.get(&corr_id).cloned()
        };

        let Some(incident) = cached_incident else { continue };

        // ── Re-correlate using cached signature embeddings against the sliding window ──
        let mut matches = Vec::new();
        for emb in &incident.signature_embeddings {
            let df = correlation::find_correlated_events(
                &window_batch, emb, config.similarity_threshold, 500,
                &unique_msgs_vec, &unique_embs_vec,
                &**ctx.topology_map.load(), None,
                Some(&incident.spark_host), Some(config.bayes_max_hops),
            );
            if df.num_rows() > 0 {
                matches.push(df);
            }
        }

        let cluster_batch = if !matches.is_empty() {
            let match_schema = matches[0].schema();
            concat_batches(&match_schema, &matches).unwrap_or_else(|_| correlation::empty_correlated_batch())
        } else {
            build_spark_seed_batch(&incident.primary_anomaly, epoch_ts)
        };

        // ── Re-profile from the correlated batch ──
        let topo_arc = ctx.topology_map.load();
        let mut new_profile = profiler::build_statistical_profile(&cluster_batch, Some(&ctx.masker), Some(&*topo_arc));

        // Defense-in-depth: ensure spark_host is never empty
        if new_profile.spark_host.is_empty() && !incident.spark_host.is_empty() {
            new_profile.spark_host = incident.spark_host.clone();
            new_profile.spark_error = incident.spark_error.clone();
            if new_profile.hosts.is_empty() {
                new_profile.hosts.push(incident.spark_host.clone());
            }
        }

        // Merge any hosts from matched_sparks that correlation may have missed
        for s in &matched_sparks {
            let has_path = crate::rca::math::min_hop_distance(
                &[s.host.clone()],
                &[incident.spark_host.clone()],
                &undirected_topo,
                config.bayes_max_hops,
            ).is_some();

            if has_path && !new_profile.hosts.contains(&s.host) {
                new_profile.hosts.push(s.host.clone());
            }
        }

        // ── Materiality-gated conditional re-narration ──
        let profile_changed = incident.has_materially_changed(&new_profile);
        let (narrative, canonical_fault, severity) = if profile_changed {
            info!(
                "Ongoing incident {} profile materially changed (hosts: {} → {}). Re-narrating.",
                corr_id, incident.hosts.len(), new_profile.hosts.len()
            );
            let raw_response = match tokio::time::timeout(
                std::time::Duration::from_secs(30),
                ctx.narrative_engine.generate_narrative(&incident.primary_anomaly, &new_profile),
            ).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => {
                    crate::metrics::GEMINI_API_FAILURES.inc();
                    warn!("Gemini re-narration failed for {}: {}", corr_id, e);
                    // Fall back to cached narrative
                    String::new()
                }
                Err(_) => {
                    crate::metrics::GEMINI_API_FAILURES.inc();
                    warn!("Gemini re-narration timed out for {}", corr_id);
                    String::new()
                }
            };

            if raw_response.is_empty() {
                // Gemini failed — keep cached narrative, still update profile
                (None, None, None)
            } else {
                let (fault, narr, sev, _osi) = parse_gemini_narrative(&raw_response, &incident.spark_error);
                (Some(narr), Some(fault), Some(sev))
            }
        } else {
            // Profile unchanged — reuse cached narrative
            (None, None, None)
        };

        // ── Recompute Bayesian math metadata when profile materially changed ──
        let refreshed_math = if profile_changed {
            // Compute mean pairwise cosine from cached signature embeddings
            let n = incident.signature_embeddings.len();
            let (mut sum_cosine, mut pair_count) = (0.0f32, 0u32);
            for i in 0..n {
                for j in (i + 1)..n {
                    sum_cosine += correlation::cosine_similarity(&incident.signature_embeddings[i], &incident.signature_embeddings[j]);
                    pair_count += 1;
                }
            }
            let mean_cosine = if pair_count > 0 { sum_cosine / pair_count as f32 } else { 1.0 };
            let updated_confidence = (new_profile.fire_pct / 100.0).clamp(0.0, 1.0);

            let mut merged_hosts = incident.hosts.clone();
            for h in &new_profile.hosts {
                merged_hosts.insert(h.clone());
            }
            let hosts_impacted_count = merged_hosts.len();

            Some(serde_json::json!({
                "linguistic_cosine": mean_cosine,
                "llr_propagation": incident.max_llr_propagation,
                "bayesian_probability": updated_confidence,
                "osi_layer_classification": incident.osi_layer_classification,
                "edge_count": pair_count,
                "recurring": true,
                "hosts_impacted_count": hosts_impacted_count,
            }).to_string())
        } else { None };

        // ── Update the cache with the fresh profile ──
        {
            let mut cache = ctx.incident_cache.write().await;
            cache.update_profile(
                &corr_id, &new_profile,
                narrative.clone(), canonical_fault.clone(), severity,
                epoch_ts,
                refreshed_math,
            );
        }

        // Read back the updated incident for emission
        let updated_incident = {
            let cache = ctx.incident_cache.read().await;
            cache.incidents.get(&corr_id).cloned()
        };
        let Some(updated) = updated_incident else { continue };

        // ── Emit with live-serialized structs ──
        if let Some(producer) = &ctx.producer {
            let hosts_vec: Vec<&String> = updated.hosts.iter().collect();
            let payload = serde_json::json!({
                "correlation_id": updated.corr_id,
                "rca_narrative": updated.rca_narrative,
                "spark_message": updated.canonical_fault,
                "severity": updated.severity,
                "zone_id": updated.zone_id,
                "domain": updated.domain,
                "layer": updated.layer,
                "epoch": epoch_ts,
                "blast_radius": updated.hosts.len() as i32,
                "confidence": (updated.fire_pct / 100.0_f32).clamp(0.0, 1.0),
                "spark_host": updated.spark_host,
                "spark_error": updated.spark_error,
                "fire_host": updated.fire_host,
                "fire_error": updated.fire_error,
                "fire_pct": updated.fire_pct,
                "hosts_affected_json": serde_json::to_string(&hosts_vec).unwrap_or_else(|_| "[]".to_string()),
                "temporal_cascade_json": serde_json::to_string(&updated.temporal_cascade).unwrap_or_else(|_| "[]".to_string()),
                "error_distribution_json": serde_json::to_string(&updated.error_distribution).unwrap_or_else(|_| "[]".to_string()),
                "severity_mix_json": serde_json::to_string(&updated.severity_mix).unwrap_or_else(|_| "{}".to_string()),
                "anomaly_embedding": serde_json::to_string(&updated.anomaly_embedding).unwrap_or_else(|_| "[]".to_string()),
                "correlation_math_json": updated.correlation_math_json,
                "cosine_threshold": updated.cosine_threshold,
                "rerank_model": updated.rerank_model,
                "rerank_threshold": updated.rerank_threshold,
                "rerank_confidence": updated.rerank_confidence,
            });

            crate::metrics::RCA_INCIDENTS_EMITTED.inc();
            producer.publish_ongoing_from_json(&corr_id, epoch_ts, payload).await;
        }

        // Dispatch thread update for Slack/PD with the live profile
        dispatch::send_thread_update(
            &ctx.dispatch_config, &updated.primary_anomaly, epoch_ts,
            config.similarity_threshold, 0,
            &new_profile,
            corr_id.clone(),
            Some(&cluster_batch),
        ).await;

        for spark in matched_sparks {
            committed.push(SparkResult {
                message: spark.message,
                embedding: spark.embedding,
                epoch_ts,
                chained_idx: None,
            });
        }
    }

    if new_sparks.is_empty() {
        let mut cache = ctx.incident_cache.write().await;
        cache.ensure_matrix();
        return Ok(committed);
    }

    // 5. Enrichment & Deduplication
    let topo_arc = ctx.topology_map.load();
    let window_profile = profiler::build_statistical_profile(&window_batch, Some(&ctx.masker), Some(&*topo_arc));
    
    crate::metrics::RCA_SLIDING_WINDOW_MESSAGES.set(window_profile.total_events as i64);
    let severe_messages: usize = window_profile.severity_mix.iter()
        .filter_map(|(&sev, &count)| if sev <= 3 { Some(count) } else { None })
        .sum();
    crate::metrics::RCA_SLIDING_WINDOW_SEVERE_MESSAGES.set(severe_messages as i64);
    
    // Batch embed all unique signatures for suppression checking (only for severity <= 3)
    let mut signatures_to_embed = Vec::new();
    let mut indices_to_embed = Vec::new();
    for (i, ed) in window_profile.error_distribution.iter().enumerate() {
        if ed.max_severity <= 3 {
            signatures_to_embed.push(ed.masked_signature.as_str());
            indices_to_embed.push(i);
            if signatures_to_embed.len() >= 50 {
                break;
            }
        }
    }
    
    info!("Embedding {} unique signatures for suppression/cooldown check...", signatures_to_embed.len());
    let embeddings = ctx.embedder.embed_batch(&signatures_to_embed).unwrap_or_default();
    
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64();
    
    // ── R-1/R-2 Performance Fix: Build reusable embedding cache ──────────
    // Store embeddings keyed by error distribution index so downstream
    // suppression scrub and cooldown cache population can do pure HashMap
    // lookups instead of individual ONNX calls.
    let mut sig_embedding_cache: AHashMap<usize, Vec<f32>> = AHashMap::new();
    
    let mut suppression_map = std::collections::HashSet::new();
    
    for (idx, emb) in indices_to_embed.into_iter().zip(embeddings.into_iter()) {
        if matches!(ctx.suppression_manager.evaluate(&emb, now), suppression::SuppressionResult::Suppressed { .. }) {
            suppression_map.insert(idx);
            sig_embedding_cache.insert(idx, emb);
            continue;
        }
        
        sig_embedding_cache.insert(idx, emb);
    }
    
    // 6. Incident Clustering
    //
    // Build the candidate set: filter out suppressed, noise, and non-emergent
    // (crash-loop) signatures. Then cluster using either the deterministic
    // Spark Gravity Graph or the Gemini LLM fallback.
    
    let graph_config = super::graph_cluster::GraphClusterConfig::from_rca_config(config);
    let incident_cache_snapshot = ctx.incident_cache.read().await;
    
    let mut candidate_indices: Vec<usize> = Vec::new();
    let mut emergent_count = 0usize;
    let mut suppressed_count = 0usize;
    let mut noise_count = 0usize;
    let mut crashloop_count = 0usize;
    
    for (i, ed) in window_profile.error_distribution.iter().enumerate() {
        if ed.max_severity > 3 { continue; }
        
        // Tier 0: Hard exclusions (unchanged)
        if suppression_map.contains(&i) { suppressed_count += 1; continue; }
        if anomaly::is_noise(&ed.signature) { noise_count += 1; continue; }
        
        // Emergent Signature Test: replaces the binary ongoing_map filter.
        // A signature is "emergent" if at least ONE of its hosts has no
        // cached entry with high cosine similarity (i.e., it's a genuinely
        // new error, not a crash-loop repeat).
        if let Some(emb) = sig_embedding_cache.get(&i) {
            if !incident_cache_snapshot.is_emergent_signature(
                &ed.hosts, emb, graph_config.emergent_threshold,
            ) {
                crashloop_count += 1;
                continue;
            }
            emergent_count += 1;
        } else {
            // No embedding = can't check emergent status, include conservatively
            emergent_count += 1;
        }
        
        candidate_indices.push(i);
    }
    
    drop(incident_cache_snapshot);

    info!(
        "Clustering candidates: {} emergent, {} suppressed, {} noise, {} crash-loop filtered",
        emergent_count, suppressed_count, noise_count, crashloop_count
    );
    
    // Build the candidate error distribution and embedding map for clustering
    let candidate_error_dist: Vec<profiler::ErrorFrequency> = candidate_indices.iter()
        .map(|&i| window_profile.error_distribution[i].clone())
        .collect();
    
    // Remap embeddings: candidate position → original embedding
    let mut candidate_embeddings: AHashMap<usize, Vec<f32>> = AHashMap::new();
    for (new_idx, &orig_idx) in candidate_indices.iter().enumerate() {
        if let Some(emb) = sig_embedding_cache.get(&orig_idx) {
            candidate_embeddings.insert(new_idx, emb.clone());
        }
    }
    
    let clusters = if config.clustering_mode == "bayesian" || config.clustering_mode == "gemini" {
        // ── Bayesian-Grounded Gemini Clustering ──
        let bayes_config = super::bayesian::build_bayesian_config(config);
        tracing::info!("Using BAYESIAN-GROUNDED GEMINI clustering mode");

        let all_candidate_indices: Vec<usize> = (0..candidate_indices.len()).collect();

        let mut all_clusters = Vec::new();
        let partitions = vec![
            (all_candidate_indices, "Unified Regional")
        ];

        for (partition_indices, osi_layer_name) in partitions {
            if partition_indices.is_empty() {
                continue;
            }

            let mut part_embeddings = Vec::new();
            for &cand_idx in &partition_indices {
                let orig_idx = candidate_indices[cand_idx];
                let ed = &window_profile.error_distribution[orig_idx];

                if let Some(emb) = candidate_embeddings.get(&cand_idx) {
                    let ts = window_profile.temporal_cascade.iter()
                        .find(|c| c.signature == ed.signature)
                        .map(|c| c.first_seen_ns).unwrap_or(0);
                    part_embeddings.push((cand_idx, emb.clone(), ed.hosts.clone(), ts));
                }
            }

            let topo_load = ctx.topology_map.load();
            let topo_owned = (**topo_load).clone();
            
            let mut all_hosts = std::collections::HashSet::new();
            for (_, _, hosts, _) in &part_embeddings {
                for h in hosts {
                    all_hosts.insert(h.clone());
                }
            }
            // Note: SMAC topology is now hydrated from the BQ topology lookup tables at startup.
            // The legacy inject_smac_topology() synthetic injection is no longer needed.

            let undirected_topo = crate::rca::math::build_undirected_topo(&topo_owned);

            
            let n = part_embeddings.len();
            let mut bayesian_matrix = vec![vec![0.0f32; n]; n];
            let mut llr_matrix = vec![vec![0.0f32; n]; n];
            let mut cosine_matrix = vec![vec![0.0f32; n]; n];
            let mut time_matrix = vec![vec![0.0f32; n]; n];
            
            for i in 0..n {
                bayesian_matrix[i][i] = 1.0;
                for j in (i + 1)..n {
                    let (_, emb_a, hosts_a, ts_a) = &part_embeddings[i];
                    let (_, emb_b, hosts_b, ts_b) = &part_embeddings[j];
                    let (prob, _llr_semantic, llr_prop) = crate::rca::math::bayesian_edge_weight(
                        emb_a, hosts_a, *ts_a, emb_b, hosts_b, *ts_b, &undirected_topo, &topo_owned, &bayes_config
                    );
                    let cosine = crate::rca::math::cosine_similarity(emb_a, emb_b);
                    let time_delta = ((*ts_a as i64) - (*ts_b as i64)).abs() as f32 / 1_000_000.0;
                    bayesian_matrix[i][j] = prob;
                    bayesian_matrix[j][i] = prob;
                    llr_matrix[i][j] = llr_prop;
                    llr_matrix[j][i] = llr_prop;
                    cosine_matrix[i][j] = cosine;
                    cosine_matrix[j][i] = cosine;
                    time_matrix[i][j] = time_delta;
                    time_matrix[j][i] = time_delta;
                }
            }

            // Phase 1: ML Pruning with high recall threshold
            let clustering_threshold = bayes_config.emergent_threshold;

            let math_clusters = crate::rca::math::cluster_by_threshold(&bayesian_matrix, clustering_threshold);

            tracing::info!(
                "ai_causal_clustering: [PASS 1 - {}] Math clustering: {} incidents → {} clusters (threshold={:.2})",
                osi_layer_name, n, math_clusters.len(), clustering_threshold
            );

            // Phase 2: AI Causal Evaluation
            let mut eval_futures = Vec::new();
            let eval_sem = std::sync::Arc::new(tokio::sync::Semaphore::new(50));

            for local_indices in math_clusters {
                let mut signature_ids = Vec::new();
                let mut sum_llr = 0.0f32;
                let mut sum_cosine = 0.0f32;
                let mut sum_time_delta = 0.0f32;
                let mut sum_bayes_prob = 0.0f32;
                let mut pair_count = 0u32;
                let mut topo_path_exists = false;
                
                for &u in &local_indices {
                    let (cand_idx, _, _, _) = &part_embeddings[u];
                    signature_ids.push(*cand_idx);
                    
                    for &v in &local_indices {
                        if u < v {  // upper-triangle only to avoid double-counting
                            sum_llr += llr_matrix[u][v];
                            sum_cosine += cosine_matrix[u][v];
                            sum_time_delta += time_matrix[u][v];
                            sum_bayes_prob += bayesian_matrix[u][v];
                            pair_count += 1;
                            if llr_matrix[u][v] > 0.0 { topo_path_exists = true; }
                        }
                    }
                }

                // Compute mean pairwise metrics (defaults for single-signature clusters)
                let mean_cosine = if pair_count > 0 { sum_cosine / pair_count as f32 } else { 1.0 };
                let mean_llr = if pair_count > 0 { sum_llr / pair_count as f32 } else { 0.0 };
                let mean_bayes_prob = if pair_count > 0 { sum_bayes_prob / pair_count as f32 } else { 0.0 };
                let max_llr = if pair_count > 0 { sum_llr / pair_count as f32 } else { 0.0 };
                
                let mut candidate_incidents_json = Vec::new();
                let mut incident_name = "Unknown Incident".to_string();

                for (idx, &cand_idx) in signature_ids.iter().enumerate() {
                    let orig_idx = candidate_indices[cand_idx];
                    let ed = &window_profile.error_distribution[orig_idx];
                    if idx == 0 { incident_name = ed.masked_signature.clone(); }

                    // We treat the raw anomaly signature as the incident for regional
                    candidate_incidents_json.push(serde_json::json!({
                        "id": idx,
                        "spark_incident": ed.masked_signature,
                        "hosts_affected": ed.hosts_affected,
                        "severity_mix": format!("sev_max: {}", ed.max_severity),
                        "frequency_pct": ed.pct,
                    }));
                }

                if local_indices.len() > 1 {
                    crate::metrics::RCA_SPARKS_EVALUATED.inc();
                    if let Some(evaluator) = ctx.causal_evaluator.clone() {
                        let payload = serde_json::json!({
                            "mathematical_evidence": {
                                "bayesian_probability": mean_bayes_prob,
                                "mean_semantic_similarity_cosine": mean_cosine,
                                "mean_temporal_delta_ms": if pair_count > 0 { sum_time_delta / pair_count as f32 } else { 0.0 },
                                "topological_path_exists": topo_path_exists,
                                "edge_count": pair_count,
                            },
                            "candidate_incidents": candidate_incidents_json
                        });

                        let payload_str = serde_json::to_string(&payload).unwrap();
                        let incident_name_clone = incident_name.clone();
                        let sem_clone = eval_sem.clone();
                        
                        eval_futures.push(tokio::spawn(async move {
                            let _permit = sem_clone.acquire().await.unwrap();
                            tracing::info!("Causal Evaluator Payload: {} bytes, {} candidate incidents", payload_str.len(), candidate_incidents_json.len());
                            let mut local_clusters = Vec::new();
                            match evaluator.evaluate_causal_chain(&payload_str).await {
                                Ok(verdict) => {
                                    crate::metrics::RCA_GEMINI_REQUESTS.with_label_values(&["success"]).inc();
                                    for scenario in verdict.causal_scenarios {
                                        tracing::info!("AI Causal Verdict for scenario in cluster: confidence={}, reasoning={}", 
                                            scenario.confidence_score, scenario.reasoning);
                                        
                                        let scenario_signature_ids: Vec<usize> = scenario.incident_indices.iter()
                                            .filter_map(|&i| signature_ids.get(i).copied())
                                            .collect();
                                        
                                        if !scenario_signature_ids.is_empty() {
                                            local_clusters.push(gemini::IncidentCluster {
                                                incident_name: incident_name_clone.clone(),
                                                signature_ids: scenario_signature_ids,
                                                max_llr_propagation: max_llr,
                                                osi_layer_classification: scenario.osi_layer_classification.clone().or_else(|| Some("Layer 7 - Application".to_string())),
                                                mean_cosine,
                                                mean_llr,
                                                mean_bayes_prob,
                                                edge_count: pair_count,
                                            });
                                        }
                                    }
                                }
                                Err(e) => {
                                    let err_str = e.to_string().to_lowercase();
                                    if err_str.contains("timeout") || err_str.contains("deadline") {
                                        crate::metrics::RCA_GEMINI_REQUESTS.with_label_values(&["timeout"]).inc();
                                    } else {
                                        crate::metrics::RCA_GEMINI_REQUESTS.with_label_values(&["failure"]).inc();
                                    }
                                    tracing::error!("Failed AI evaluation for {}: {}", incident_name_clone, e);
                                }
                            }
                            local_clusters
                        }));
                    } else {
                        let single_cluster = gemini::IncidentCluster {
                            incident_name: incident_name.clone(),
                            signature_ids: signature_ids.clone(),
                            max_llr_propagation: max_llr,
                            osi_layer_classification: Some("Layer 7 - Application (Multi-Node Fallback)".to_string()),
                            mean_cosine,
                            mean_llr,
                            mean_bayes_prob,
                            edge_count: pair_count,
                        };
                        eval_futures.push(tokio::spawn(async move { vec![single_cluster] }));
                    }
                } else {
                    let single_cluster = gemini::IncidentCluster {
                        incident_name: incident_name.clone(),
                        signature_ids: vec![signature_ids[0]],
                        max_llr_propagation: 0.0,
                        osi_layer_classification: Some("Layer 7 - Application (Single-Node Fault)".to_string()),
                        mean_cosine: 1.0,   // Self-similarity for single-signature
                        mean_llr: 0.0,       // No propagation path for single-signature
                        mean_bayes_prob: 0.0, // No pairwise probability for single-signature
                        edge_count: 0,        // No edges in a single-node cluster
                    };
                    eval_futures.push(tokio::spawn(async move { vec![single_cluster] }));
                }
            }

            for future in eval_futures {
                if let Ok(mut res) = future.await {
                    all_clusters.append(&mut res);
                }
            }
        }

        let remapped: Vec<gemini::IncidentCluster> = all_clusters.into_iter().map(|mut c| {
            c.signature_ids = c.signature_ids.iter()
                .filter_map(|&id| candidate_indices.get(id).copied())
                .collect();
            c
        }).collect();
        
        tracing::info!("Unified ML->AI Pipeline generated {} valid cluster(s)", remapped.len());
        remapped
    } else {
        // ── Spark Gravity Graph (Deterministic, Domain-Partitioned) ──
        // Regional incidents isolate Application vs Network domains.
        // The Hive-Mind correlator discovers cross-domain links at the global level.
        info!(
            "Using GRAPH clustering mode (α={:.2}, β={:.2}, γ={:.2}, threshold={:.2})",
            graph_config.alpha, graph_config.beta, graph_config.gamma, graph_config.base_threshold
        );
        
        // Partition candidates by CMDB domain
        let mut app_candidate_indices: Vec<usize> = Vec::new();  // indices into candidate_indices
        let mut net_candidate_indices: Vec<usize> = Vec::new();
        
        for (cand_idx, &orig_idx) in candidate_indices.iter().enumerate() {
            let ed = &window_profile.error_distribution[orig_idx];
            
            // Check if ANY host in this signature exists in the topology CMDB
            let has_cmdb_host = ed.hosts.iter().any(|host| ctx.topology_map.load().contains_key(host));
            if !has_cmdb_host {
                // None of this signature's hosts are in the CMDB (e.g. gke-metrics-agent-*).
                // Exclude from incident clustering entirely — these are real system telemetry
                // that have no place in the chaos-scenario incident pipeline.
                continue;
            }
            
            let is_network = ed.hosts.iter().any(|host| {
                ctx.topology_map.load().get(host).map_or(false, |node| {
                    matches!(node.domain, crate::rca::topology::DomainType::Network)
                })
            });
            if is_network {
                net_candidate_indices.push(cand_idx);
            } else {
                app_candidate_indices.push(cand_idx);
            }
        }
        
        info!(
            "Domain partition: {} app candidates, {} network candidates",
            app_candidate_indices.len(), net_candidate_indices.len()
        );
        
        // Helper: build sub-partition error dist + embeddings and run graph clustering
        let run_partition = |partition_indices: &[usize], label: &str| -> Vec<gemini::IncidentCluster> {
            if partition_indices.is_empty() {
                return vec![];
            }
            
            let part_error_dist: Vec<profiler::ErrorFrequency> = partition_indices.iter()
                .map(|&ci| candidate_error_dist[ci].clone())
                .collect();
            
            let mut part_embeddings: AHashMap<usize, Vec<f32>> = AHashMap::new();
            for (new_idx, &ci) in partition_indices.iter().enumerate() {
                if let Some(emb) = candidate_embeddings.get(&ci) {
                    part_embeddings.insert(new_idx, emb.clone());
                }
            }
            
            let mut clusters = super::graph_cluster::cluster_signatures(
                &part_error_dist,
                &part_embeddings,
                &window_profile.temporal_cascade,
                &**ctx.topology_map.load(),
                &graph_config,
                config.epoch_interval * 3,
            );
            
            // Remap: partition-local index → candidate-space index → original error_distribution index
            for cluster in &mut clusters {
                cluster.signature_ids = cluster.signature_ids.iter()
                    .filter_map(|&part_idx| partition_indices.get(part_idx))
                    .filter_map(|&cand_idx| candidate_indices.get(cand_idx).copied())
                    .collect();
            }
            
            info!(
                "{} graph: {} sigs → {} clusters",
                label, partition_indices.len(), clusters.len()
            );
            
            clusters
        };
        
        let mut all_clusters = run_partition(&app_candidate_indices, "App");
        all_clusters.extend(run_partition(&net_candidate_indices, "Net"));
        
        all_clusters
    };
    
    info!("Clustering produced {} cluster(s): {:?}", clusters.len(), clusters);

    // 7. Profile Generation & Dispatch
    let mut futures = Vec::new();
    let window_batch = std::sync::Arc::new(window_batch);
    let window_profile = std::sync::Arc::new(window_profile);
    let sig_embedding_cache = std::sync::Arc::new(sig_embedding_cache);
    let new_sparks = std::sync::Arc::new(new_sparks);

    // Wrap the pre-computed embeddings (from hoisted Context Assembly) in Arc for concurrent use
    let unique_msgs = std::sync::Arc::new(unique_msgs_vec);
    let unique_embs = std::sync::Arc::new(unique_embs_vec);

    let narrative_sem = std::sync::Arc::new(tokio::sync::Semaphore::new(50));

    for cluster in clusters {
        let ctx = ctx.clone();
        let cluster = cluster.clone();
        let window_batch = window_batch.clone();
        let window_profile = window_profile.clone();
        let sig_embedding_cache = sig_embedding_cache.clone();
        let new_sparks = new_sparks.clone();
        let config = config.clone();
        let unique_msgs = unique_msgs.clone();
        let unique_embs = unique_embs.clone();
        let sem_clone = narrative_sem.clone();

        futures.push(tokio::spawn(async move {
        let _permit = sem_clone.acquire().await.unwrap();
        let mut cluster_signatures = Vec::new();
        for &id in &cluster.signature_ids {
            if let Some(ed) = window_profile.error_distribution.get(id) {
                cluster_signatures.push(ed.masked_signature.clone());
            }
        }

        // Only process clusters that contain at least one of our new_sparks!
        let contains_new_spark = new_sparks.iter().any(|s| {
            cluster_signatures.iter().any(|sig| sig == &s.signature)
        });

        if !contains_new_spark {
            let sample_new_sparks: Vec<String> = new_sparks.iter().take(3).map(|s| s.signature.clone()).collect();
            tracing::error!("CLUSTER {:?} IGNORED! No overlap with new_sparks. new_sparks sample: {:?}, cluster_sigs: {:?}", cluster.incident_name, sample_new_sparks, cluster_signatures);
            return None;
        }

        // Build a synthetic correlated batch containing only the logs in this cluster
        let mut cluster_sparks = Vec::new();
        for &id in &cluster.signature_ids {
            if let Some(emb) = sig_embedding_cache.get(&id) {
                cluster_sparks.push(emb.clone());
            }
        }

        let primary_spark = new_sparks.iter().find(|s| cluster_signatures.iter().any(|sig| sig == &s.signature)).unwrap_or(&new_sparks[0]).clone();

        let extraction_threshold = if config.clustering_mode == "bayesian" {
            config.bayes_semantic_null_baseline
        } else {
            config.similarity_threshold
        };

        let mut matches = Vec::new();
        for emb in &cluster_sparks {
            let df = correlation::find_correlated_events(
                &window_batch,
                emb,
                extraction_threshold,
                500,
                &unique_msgs,
                &unique_embs,
                &**ctx.topology_map.load(),
                None,
                Some(&primary_spark.host),
                Some(config.bayes_max_hops),
            );
            if df.num_rows() > 0 {
                matches.push(df);
            }
        }
        let cluster_batch = if !matches.is_empty() {
            let match_schema = matches[0].schema();
            concat_batches(&match_schema, &matches).unwrap_or_else(|_| correlation::empty_correlated_batch())
        } else {
            // Fix A: Correlation found no matching rows. Instead of an empty batch
            // (which produces a profile with spark_host=""), seed with a synthetic
            // 1-row batch from the primary spark so the profile has a valid host.
            info!(
                "find_correlated_events returned 0 matches — seeding profile from primary spark host='{}'",
                primary_spark.host
            );
            build_spark_seed_batch(&primary_spark, epoch_ts)
        };

        let topo_arc = ctx.topology_map.load();
        let mut profile = profiler::build_statistical_profile(&cluster_batch, Some(&ctx.masker), Some(&*topo_arc));

        // Fix B: Defense-in-depth — if the profile *still* has no spark_host
        // (e.g. the seed batch was somehow filtered out), inject the primary
        // spark's host so no downstream consumer ever sees an empty string.
        if profile.spark_host.is_empty() && !primary_spark.host.is_empty() {
            warn!(
                "Profile spark_host was empty after build — injecting primary spark host '{}'",
                primary_spark.host
            );
            profile.spark_host = primary_spark.host.clone();
            profile.spark_error = primary_spark.message.clone();
            if profile.hosts.is_empty() {
                profile.hosts.push(primary_spark.host.clone());
            }
        }
        
        // Enrich with topological neighbors for Gemini context
        let mut neighbors: std::collections::HashSet<String> = std::collections::HashSet::new();
        for host in &profile.hosts {
            if let Some(n) = ctx.topology_map.load().get(host) {
                for neighbor in &n.neighbors {
                    neighbors.insert(neighbor.clone());
                }
            }
        }
        profile.topological_neighbors = neighbors.into_iter().collect();

        // ── R-1 Performance Fix: Use cached embeddings for suppression scrub ──
        // Instead of calling embed_batch() per-entry inside .retain(), build a
        // signature→embedding lookup from the pre-computed cache, then do pure
        // in-memory HashMap lookups. Eliminates ~20-40 individual ONNX calls.
        let mut sig_to_emb_lookup: AHashMap<&str, &Vec<f32>> = AHashMap::new();
        for (idx, emb) in sig_embedding_cache.iter() {
            if let Some(ed) = window_profile.error_distribution.get(*idx) {
                sig_to_emb_lookup.insert(&ed.signature, emb);
            }
        }
        
        profile.error_distribution.retain(|ed| {
            if ed.max_severity <= 3 {
                if let Some(emb) = sig_to_emb_lookup.get(ed.signature.as_str()) {
                    !matches!(ctx.suppression_manager.evaluate(emb, now), suppression::SuppressionResult::Suppressed { .. })
                } else {
                    true // No cached embedding → not suppressed
                }
            } else {
                true
            }
        });
        
        let severity_map: std::collections::HashMap<&str, u8> = profile.error_distribution.iter().map(|ed| (ed.signature.as_str(), ed.max_severity)).collect();

        profile.temporal_cascade.retain(|tc| {
            let max_severity = severity_map.get(tc.signature.as_str()).copied().unwrap_or(7);
            if max_severity <= 3 {
                if let Some(emb) = sig_to_emb_lookup.get(tc.signature.as_str()) {
                    !matches!(ctx.suppression_manager.evaluate(emb, now), suppression::SuppressionResult::Suppressed { .. })
                } else {
                    true
                }
            } else {
                true
            }
        });

        // Generate narrative
        let (raw_response, gemini_succeeded) = match tokio::time::timeout(
            std::time::Duration::from_secs(config.gemini_timeout_secs),
            ctx.narrative_engine.generate_narrative(&primary_spark, &profile),
        ).await {
            Ok(Ok(r)) => (r, true),
            Ok(Err(e)) => {
                crate::metrics::GEMINI_API_FAILURES.inc();
                warn!("Gemini generation failed: {}", e);
                (format!(r#"{{"canonical_fault": "{}", "slack_narrative": "{} cascade"}}"#, primary_spark.message, primary_spark.message), false)
            }
            Err(_) => {
                crate::metrics::GEMINI_API_FAILURES.inc();
                warn!("Gemini generation timed out after {}s", config.gemini_timeout_secs);
                (format!(r#"{{"canonical_fault": "{}", "slack_narrative": "{} cascade"}}"#, primary_spark.message, primary_spark.message), false)
            }
        };

        let (canonical_fault, slack_narrative, severity, osi) = parse_gemini_narrative(&raw_response, &primary_spark.message);

        // Use all individual cluster spark embeddings natively, no more mush centroid
        let signature_embeddings = if cluster_sparks.is_empty() {
            vec![primary_spark.embedding.clone()]
        } else {
            cluster_sparks.clone()
        };

        let mut emit_anomaly = primary_spark.clone();
        emit_anomaly.message = cluster.incident_name.clone();

        // Publish the primary spark's ORIGINAL embedding to the incident bus. The local cooldown
        // cache will use the complete `signature_embeddings` matrix to ensure perfect
        // high-fidelity semantic signal matching for new hosts experiencing the same incident.
        emit_anomaly.embedding = primary_spark.embedding.clone();

        let source = if gemini_succeeded { "gemini" } else { "heuristic" };

        dispatch::send_webhooks(&ctx.dispatch_config, &emit_anomaly, &profile, &slack_narrative, source, epoch_ts, Some(&cluster_batch), config.similarity_threshold, cluster_signatures.len(), None).await;

        let corr_id = dispatch::build_dedup_key(&emit_anomaly, &profile, epoch_ts);

        let mut domain_str = "Unknown".to_string();
        let mut layer_str = "DataPlane".to_string();
        if let Some(host) = profile.hosts.first() {
            if let Some(node) = ctx.topology_map.load().get(host) {
                domain_str = format!("{:?}", node.domain);
                layer_str = format!("{:?}", node.layer);
            }
        }

        let math_json = serde_json::json!({
            "linguistic_cosine": cluster.mean_cosine,
            "llr_propagation": cluster.mean_llr,
            "bayesian_probability": if cluster.edge_count > 0 { cluster.mean_bayes_prob } else { (profile.fire_pct / 100.0).clamp(0.0, 1.0) },
            "osi_layer_classification": &osi,
            "edge_count": cluster.edge_count,
            "hosts_impacted_count": profile.hosts.len(),
        }).to_string();

        if let Some(producer) = &ctx.producer {
            crate::metrics::RCA_INCIDENTS_EMITTED.inc();
            producer.publish_incident(&corr_id, Some(&slack_narrative), Some(&canonical_fault), severity, &ctx.zone_id, &domain_str, &layer_str, epoch_ts, &emit_anomaly, &profile, &config, Some(math_json.clone())).await;
        }

        // Register the new incident in the unified cache with ALL emission payload snapshotted
        {
            let confidence = if profile.total_events > 0 { (profile.fire_pct / 100.0).clamp(0.0, 1.0) } else { 0.0 };
            let (rerank_model, rerank_threshold_val, rerank_confidence_val) = if config.rerank_enabled {
                (Some("JINA-reranker-v1-turbo-en".to_string()), config.rerank_threshold, confidence)
            } else {
                (None, 0.0, 0.0)
            };

            let cached = CachedIncident {
                corr_id: corr_id.clone(),
                incident_name: cluster.incident_name.clone(),
                signature_embeddings: signature_embeddings.clone(),
                signatures: cluster_signatures.clone(),
                hosts: profile.hosts.iter().cloned().collect(),
                created_epoch: epoch_ts,
                last_seen_epoch: epoch_ts,
                epoch_count: 1,
                primary_anomaly: emit_anomaly.clone(),
                rca_narrative: Some(slack_narrative.clone()),
                canonical_fault: Some(canonical_fault.clone()),
                severity,
                osi_layer_classification: osi.clone(),
                correlation_math_json: Some(math_json.clone()),
                max_llr_propagation: cluster.max_llr_propagation,
                zone_id: ctx.zone_id.to_string(),
                domain: domain_str.clone(),
                layer: layer_str.clone(),
                spark_host: profile.spark_host.clone(),
                spark_error: profile.spark_error.clone(),
                fire_host: profile.fire_host.clone(),
                fire_error: profile.fire_error.clone(),
                fire_pct: profile.fire_pct,
                error_distribution: profile.error_distribution.clone(),
                temporal_cascade: profile.temporal_cascade.clone(),
                severity_mix: profile.severity_mix.clone(),
                anomaly_embedding: emit_anomaly.embedding.clone(),
                cosine_threshold: config.graph_min_semantic_cosine,
                rerank_model: rerank_model,
                rerank_threshold: rerank_threshold_val,
                rerank_confidence: rerank_confidence_val,
                unique_templates: 0,
                last_alerted_epoch: 0,
            };

            let mut cache = ctx.incident_cache.write().await;
            cache.register_incident(cached);
        }

        Some(SparkResult {
            message: cluster.incident_name.clone(),
            embedding: primary_spark.embedding.clone(),
            epoch_ts,
            chained_idx: None,
        })
        }));
    }

    for future in futures {
        if let Ok(Some(res)) = future.await {
            committed.push(res);
        }
    }

    {
        let mut cache = ctx.incident_cache.write().await;
        cache.ensure_matrix();
    }

    // Write incident manifest to GCS/local store for Forensics Agent triggers
    let cache = ctx.incident_cache.read().await;
    let mut manifest_incidents = Vec::new();
    for incident in cache.incidents.values() {
        if incident.last_seen_epoch == epoch_ts {
            // Parse OSI layers from classification string
            let mut osi_layers = Vec::new();
            if let Some(ref osi) = incident.osi_layer_classification {
                let s = osi.to_lowercase();
                if s.contains("layer 1") || s.contains("physical") { osi_layers.push(1); }
                if s.contains("layer 2") || s.contains("data link") || s.contains("datalink") { osi_layers.push(2); }
                if s.contains("layer 3") || s.contains("network") { osi_layers.push(3); }
                if s.contains("layer 4") || s.contains("transport") { osi_layers.push(4); }
                if s.contains("layer 7") || s.contains("application") { osi_layers.push(7); }
            }

            // Resolve affected tier from spark_host FQDN
            let affected_tier = if incident.spark_host.contains("spprod") {
                "spprod"
            } else if incident.spark_host.contains("gprod") {
                "gprod"
            } else if incident.spark_host.contains("pprod") {
                "pprod"
            } else if incident.spark_host.contains("cprod") {
                "cprod"
            } else {
                "unknown"
            };

            let entry = serde_json::json!({
                "incident_id": incident.corr_id,
                "timestamp_ns": incident.primary_anomaly.timestamp_ns,
                "spark_host": incident.spark_host,
                "spark_error": incident.spark_error,
                "severity": incident.severity,
                "osi_layers_implicated": osi_layers,
                "affected_tier": affected_tier,
                "root_cause_analysis": incident.rca_narrative,
                "statistical_profile": incident.primary_anomaly.message,
            });
            manifest_incidents.push(entry);
        }
    }
    drop(cache);

    if !manifest_incidents.is_empty() {
        let manifest_path = format!("{}/incidents/incidents-w{}.json", config.gcs_prefix, epoch_ts);
        let manifest_bytes = bytes::Bytes::from(serde_json::to_vec(&manifest_incidents).unwrap());
        match ctx.store.put(&object_store::path::Path::from(manifest_path.clone()), manifest_bytes.into()).await {
            Ok(_) => {
                info!("Successfully wrote incident manifest to GCS: {}", manifest_path);
            }
            Err(e) => {
                error!("Failed to write incident manifest to GCS: {}", e);
            }
        }
    }

    Ok(committed)
}


/// Build a synthetic 1-row correlated batch from a single Anomaly.
/// Used as a fallback when `find_correlated_events()` returns 0 matches,
/// so that `build_statistical_profile()` always has at least the spark
/// host/message/severity rather than producing an empty profile.
fn build_spark_seed_batch(spark: &anomaly::Anomaly, _epoch_ts: i64) -> arrow::record_batch::RecordBatch {
    use arrow::array::{Int64Array, UInt8Array, StringArray, Float32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, true),
        Field::new("host", DataType::Utf8, true),
        Field::new("severity", DataType::UInt8, true),
        Field::new("message", DataType::Utf8, true),
        Field::new("signature", DataType::Utf8, true),
        Field::new("mask_args", DataType::Utf8, true),
        Field::new("sim_score", DataType::Float32, false),
    ]));

    arrow::record_batch::RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![spark.timestamp_ns])),
        Arc::new(StringArray::from(vec![spark.host.as_str()])),
        Arc::new(UInt8Array::from(vec![spark.severity])),
        Arc::new(StringArray::from(vec![spark.message.as_str()])),
        Arc::new(StringArray::from(vec![spark.signature.as_str()])),
        Arc::new(StringArray::from(vec!["[]"])),
        Arc::new(Float32Array::from(vec![1.0f32])),  // perfect self-similarity
    ]).expect("build_spark_seed_batch: schema/column mismatch")
}

pub fn parse_gemini_narrative(raw_response: &str, default_fault: &str) -> (String, String, i32, Option<String>) {
    let mut clean_response = raw_response.trim().to_string();
    if let Some(start) = clean_response.find("```json") {
        if let Some(end) = clean_response[start + 7..].rfind("```") {
            clean_response = clean_response[start + 7..start + 7 + end].trim().to_string();
        } else {
            clean_response = clean_response[start + 7..].trim().to_string();
        }
    } else if let Some(start) = clean_response.find('{') {
        // Do NOT use rfind('}') to trim the end, because if the JSON is truncated mid-string
        // and contains an inner '}', this will obliterate the rest of the text.
        // serde_json::from_str will safely fail if it's truncated, triggering our manual extraction.
        clean_response = clean_response[start..].trim().to_string();
    }

    match serde_json::from_str::<serde_json::Value>(&clean_response) {
        Ok(val) => {
            let fault = val.get("canonical_fault").and_then(|v| v.as_str()).unwrap_or(default_fault).to_string();
            
            let rc = val.get("root_cause").and_then(|v| v.as_str()).unwrap_or("");
            let br = val.get("blast_radius").and_then(|v| v.as_str()).unwrap_or("");
            let ra = val.get("recommended_action").and_then(|v| v.as_str()).unwrap_or("");
            
            let mut narrative = String::new();
            if !rc.is_empty() { narrative.push_str(&format!("**Root Cause:** {}\n\n", rc)); }
            if !br.is_empty() { narrative.push_str(&format!("**Blast Radius:** {}\n\n", br)); }
            if !ra.is_empty() { narrative.push_str(&format!("**Recommended Action:** {}", ra)); }
            let narrative = narrative.trim().to_string();
            let narrative = if narrative.is_empty() {
                val.get("slack_narrative")
                   .and_then(|v| v.as_str())
                   .unwrap_or(default_fault)
                   .to_string()
            } else {
                narrative
            };

            let sev = val.get("severity").and_then(|v| {
                if let Some(n) = v.as_i64() {
                    Some(n)
                } else if let Some(s) = v.as_str() {
                    s.parse::<i64>().ok()
                } else {
                    None
                }
            }).unwrap_or(4) as i32;
            let osi = val.get("osi_layer_classification").and_then(|v| v.as_str()).map(|s| s.to_string());
            (fault, narrative, sev, osi)
        },
        Err(e) => {
            tracing::warn!("Failed to parse narrative JSON: {}. Attempting manual extraction...", e);
            let mut fault = default_fault.to_string();
            let sev = 4;

            let extract_str = |key: &str| -> String {
                if let Some(idx) = clean_response.find(&format!("\"{}\"", key)) {
                    let rest = clean_response[idx + key.len() + 2..].trim();
                    if rest.starts_with(':') {
                        let rest = rest[1..].trim();
                        if rest.starts_with('"') {
                            let content = rest[1..].to_string();
                            let mut clean_content = content.as_str();
                            // Simple heuristic for end of string in fallback
                            if let Some(end_idx) = clean_content.find("\",\n") {
                                clean_content = &clean_content[..end_idx];
                            } else if let Some(end_idx) = clean_content.find("\",\r") {
                                clean_content = &clean_content[..end_idx];
                            } else if let Some(end_idx) = clean_content.rfind("\"}") {
                                clean_content = &clean_content[..end_idx];
                            } else if clean_content.ends_with('"') {
                                clean_content = &clean_content[..clean_content.len()-1];
                            }
                            return clean_content.replace("\\n", "\n").replace("\\\"", "\"").to_string();
                        }
                    }
                }
                String::new()
            };

            let ext_fault = extract_str("canonical_fault");
            if !ext_fault.is_empty() { fault = ext_fault; }

            let rc = extract_str("root_cause");
            let br = extract_str("blast_radius");
            let ra = extract_str("recommended_action");

            let mut narrative = String::new();
            if !rc.is_empty() { narrative.push_str(&format!("**Root Cause:** {}\n\n", rc)); }
            if !br.is_empty() { narrative.push_str(&format!("**Blast Radius:** {}\n\n", br)); }
            if !ra.is_empty() { narrative.push_str(&format!("**Recommended Action:** {}", ra)); }
            
            // Legacy fallback if the old model is still returning slack_narrative
            if narrative.is_empty() {
                narrative = extract_str("slack_narrative");
            }
            
            let narrative = narrative.trim().to_string();
            let narrative = if narrative.is_empty() { clean_response.clone() } else { narrative };

            let extract_sev = |key: &str| -> Option<i32> {
                let s = extract_str(key);
                s.parse::<i32>().ok()
            };

            let osi = extract_str("osi_layer_classification");
            let osi_opt = if osi.is_empty() { None } else { Some(osi) };
            
            (fault, narrative, extract_sev("severity").unwrap_or(sev), osi_opt)
        }
    }
}
