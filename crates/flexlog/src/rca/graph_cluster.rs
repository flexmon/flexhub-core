//! Spark Gravity Graph — Deterministic incident clustering via weighted graph
//! connected components.
//!
//! Replaces the Gemini `cluster_anomalies()` LLM call with pure in-process
//! mathematics. The edge weight between two error signatures is computed as:
//!
//!   `w(A,B) = α·cosine(embA, embB) + β·topo(hostsA, hostsB) + γ·temporal(A,B)`
//!
//! Connected components above an auto-tuned threshold form incident clusters.
//! All parameters are configurable in the RCA job YAML.

use ahash::AHashMap;
use tracing::{info, debug};

use super::correlation;
use super::gemini::IncidentCluster;
use super::profiler::ErrorFrequency;
use crate::rca::topology::TopologyNode;


/// Graph clustering configuration — matches the YAML-configurable fields
/// in `RcaConfig`.
#[derive(Debug, Clone)]
pub struct GraphClusterConfig {
    /// Semantic similarity weight (default: 0.60)
    pub alpha: f32,
    /// Topological adjacency weight (default: 0.25)
    pub beta: f32,
    /// Temporal proximity weight (default: 0.15)
    pub gamma: f32,
    /// Edge weights for BFS shortest path hop count (index 0 = 1 hop, etc.)
    pub topo_hop_weights: Vec<f32>,
    /// Base clustering threshold, auto-tuned upward in storms (default: 0.45)
    pub base_threshold: f32,
    /// Cooldown bypass: cosine below this = emergent signature (default: 0.80)
    pub emergent_threshold: f32,
    /// Minimum raw cosine similarity required before topology/temporal boosting
    /// can contribute. Prevents topological adjacency from creating false causal
    /// links between semantically unrelated errors. (default: 0.25)
    pub min_semantic_cosine: f32,
}

impl Default for GraphClusterConfig {
    fn default() -> Self {
        Self {
            alpha: 0.60,
            beta: 0.25,
            gamma: 0.15,
            topo_hop_weights: vec![0.3, 0.2, 0.1],
            base_threshold: 0.45,
            emergent_threshold: 0.80,
            min_semantic_cosine: 0.40,
        }
    }
}

impl GraphClusterConfig {
    /// Construct from the parent `RcaConfig`.
    pub fn from_rca_config(rca: &crate::config::RcaConfig) -> Self {
        Self {
            alpha: rca.graph_alpha,
            beta: rca.graph_beta,
            gamma: rca.graph_gamma,
            topo_hop_weights: rca.graph_topo_hop_weights.clone(),
            base_threshold: rca.graph_cluster_threshold,
            emergent_threshold: rca.graph_emergent_threshold,
            min_semantic_cosine: rca.graph_min_semantic_cosine,
        }
    }
}

// ═══════════════════════════════════════════════════════════
// Core Math
// ═══════════════════════════════════════════════════════════

/// Compute topological adjacency weight between two sets of hosts using BFS shortest path.
///
/// Returns the weight from `topo_hop_weights` corresponding to the shortest path hop count
/// between any host in A and any host in B. Returns 0.0 if there is no path within `max_hops`.
fn topo_adjacency(
    hosts_a: &[String],
    hosts_b: &[String],
    undirected_topo: &AHashMap<&String, Vec<&String>>,
    config: &GraphClusterConfig,
) -> f32 {
    if config.topo_hop_weights.is_empty() { return 0.0; }
    let max_hops = config.topo_hop_weights.len();

    let mut best_weight = 0.0;

    for ha in hosts_a {
        // Bounded BFS from `ha` up to `max_hops` depth
        let mut queue = std::collections::VecDeque::new();
        let mut visited = std::collections::HashSet::new();

        queue.push_back((ha, 0));
        visited.insert(ha);

        while let Some((curr, depth)) = queue.pop_front() {
            if depth > 0 && hosts_b.contains(curr) {
                let weight = config.topo_hop_weights[depth - 1];
                if weight > best_weight {
                    best_weight = weight;
                }
                break; // Found the shortest path from `ha` to `hosts_b`
            }

            if depth < max_hops {
                if let Some(neighbors) = undirected_topo.get(curr) {
                    for &neighbor in neighbors {
                        if visited.insert(neighbor) {
                            queue.push_back((neighbor, depth + 1));
                        }
                    }
                }
            }
        }
    }

    best_weight
}

/// Compute temporal proximity between two timestamps.
///
/// Returns 1.0 if same instant, linearly decays to 0.0 over `window_ns`.
fn temporal_proximity(ts_a_ns: i64, ts_b_ns: i64, window_ns: i64) -> f32 {
    if window_ns <= 0 {
        return 0.0;
    }
    let delta = (ts_a_ns - ts_b_ns).unsigned_abs() as f64;
    (1.0 - (delta / window_ns as f64)).max(0.0) as f32
}

/// Auto-tune the clustering threshold based on storm density.
///
/// During calm periods (≤30 signatures), uses the base threshold.
/// During storms, logarithmically tightens to prevent over-merging.
/// Caps at 0.75 to ensure some clustering always occurs.
pub fn auto_threshold(n_signatures: usize, base: f32) -> f32 {
    if n_signatures <= 30 {
        return base;
    }
    let storm_factor = (n_signatures as f32 / 30.0).ln().max(0.0);
    (base + storm_factor * 0.05).min(0.75)
}

/// Compute the composite edge weight between two error signatures.
///
/// Enforces a semantic floor gate: if the raw cosine similarity between
/// the two embeddings is below `min_semantic_cosine`, the edge weight is
/// forced to 0.0 regardless of topological or temporal proximity. This
/// prevents shared infrastructure adjacency from creating false causal
/// links between semantically unrelated error signatures.
fn edge_weight(
    emb_a: &[f32],
    hosts_a: &[String],
    ts_a_ns: i64,
    emb_b: &[f32],
    hosts_b: &[String],
    ts_b_ns: i64,
    undirected_topo: &AHashMap<&String, Vec<&String>>,
    config: &GraphClusterConfig,
    window_ns: i64,
) -> f32 {
    let semantic = correlation::cosine_similarity(emb_a, emb_b);

    // Semantic floor gate: if the raw cosine similarity is below the
    // minimum, topology and temporal proximity cannot compensate.
    // This is the critical guard against mega-clusters in storm conditions
    // where many unrelated errors share topology neighbors and fire in
    // the same epoch window.
    if semantic < config.min_semantic_cosine {
        return 0.0;
    }

    let topology = topo_adjacency(hosts_a, hosts_b, undirected_topo, config);
    let temporal = temporal_proximity(ts_a_ns, ts_b_ns, window_ns);

    // Semantic Identity Bypass: If the signatures are mathematically identical
    // and happen concurrently, force the cluster edge to 1.0. This prevents
    // identical failures across disconnected topologies from splitting into
    // separate regional incidents during storm thresholds.
    if semantic >= 0.99 && temporal >= 0.8 {
        return 1.0;
    }

    config.alpha * semantic + config.beta * topology + config.gamma * temporal
}

// ═══════════════════════════════════════════════════════════
// Emergent Signature Test
// ═══════════════════════════════════════════════════════════

// is_emergent_signature is now a method on IncidentCache in daemon.rs.
// Test-only backward-compatible version preserved in #[cfg(test)] below.

// ═══════════════════════════════════════════════════════════
// Graph Clustering
// ═══════════════════════════════════════════════════════════

/// Node in the Spark Gravity Graph.
struct GraphNode {
    /// Index into the original error distribution
    sig_index: usize,
    /// Pre-computed embedding vector
    embedding: Vec<f32>,
    /// Hosts reporting this signature
    hosts: Vec<String>,
    /// Representative signature text (masked, for exact matching)
    signature: String,
    /// Hydrated signature text (for incident naming)
    hydrated_signature: String,
    /// First-seen timestamp in nanoseconds
    first_seen_ns: i64,
    /// Max severity (lower = worse: 0=emergency, 3=error)
    max_severity: u8,
}

/// Run the Spark Gravity Graph clustering algorithm.
///
/// Takes the error distribution from the sliding window profile,
/// pre-computed embeddings, and topology map. Returns `Vec<IncidentCluster>`
/// in the same format as `gemini::cluster_anomalies()`, making it a
/// drop-in replacement.
pub fn cluster_signatures(
    error_distribution: &[ErrorFrequency],
    sig_embeddings: &AHashMap<usize, Vec<f32>>,
    temporal_cascade: &[super::profiler::CascadeEntry],
    topo: &AHashMap<String, TopologyNode>,
    config: &GraphClusterConfig,
    window_secs: i64,
) -> Vec<IncidentCluster> {
    // 0. Pre-compute undirected topology map for BFS
    let mut undirected_topo: AHashMap<&String, Vec<&String>> = AHashMap::new();
    for (node_name, node) in topo {
        for neighbor in &node.neighbors {
            undirected_topo.entry(node_name).or_default().push(neighbor);
            undirected_topo.entry(neighbor).or_default().push(node_name);
        }
    }

    // 1. Build graph nodes from eligible signatures
    let mut nodes: Vec<GraphNode> = Vec::new();

    for (i, ed) in error_distribution.iter().enumerate() {
        if let Some(emb) = sig_embeddings.get(&i) {
            // Find earliest timestamp for this signature from the cascade
            let first_seen = temporal_cascade.iter()
                .find(|tc| tc.signature == ed.signature)
                .map(|tc| tc.first_seen_ns)
                .unwrap_or(0);

            nodes.push(GraphNode {
                sig_index: i,
                embedding: emb.clone(),
                hosts: ed.hosts.clone(),
                signature: ed.masked_signature.clone(),
                hydrated_signature: ed.signature.clone(),
                first_seen_ns: first_seen,
                max_severity: ed.max_severity,
            });
        }
    }

    if nodes.is_empty() {
        return Vec::new();
    }

    let n = nodes.len();
    let threshold = auto_threshold(n, config.base_threshold);
    let window_ns = window_secs * 1_000_000_000;

    debug!(
        "Spark Gravity Graph: {} nodes, threshold={:.3} (base={:.3}, auto-tuned for {} sigs)",
        n, threshold, config.base_threshold, n
    );

    // 2. Build pairwise adjacency (upper triangle)
    // For n < 1000, O(n²) is fine. For larger storms the auto-threshold
    // tightening ensures clusters stay small regardless.
    let mut adj = vec![0.0f32; n * n];


    for i in 0..n {
        for j in (i + 1)..n {
            let w = edge_weight(
                &nodes[i].embedding, &nodes[i].hosts, nodes[i].first_seen_ns,
                &nodes[j].embedding, &nodes[j].hosts, nodes[j].first_seen_ns,
                &undirected_topo, config, window_ns,
            );
            adj[i * n + j] = w;
            adj[j * n + i] = w;
            if w >= threshold {

                info!(
                    "  EDGE [{} ↔ {}] w={:.3} | hosts: {:?} ↔ {:?}",
                    &nodes[i].signature[..nodes[i].signature.len().min(60)],
                    &nodes[j].signature[..nodes[j].signature.len().min(60)],
                    w,
                    &nodes[i].hosts,
                    &nodes[j].hosts,
                );
            }
        }
    }

    // 3. Extract connected components via BFS
    let mut visited = vec![false; n];
    let mut clusters: Vec<Vec<usize>> = Vec::new();

    for start in 0..n {
        if visited[start] {
            continue;
        }
        let mut component = Vec::new();
        let mut queue = vec![start];
        visited[start] = true;

        while let Some(node) = queue.pop() {
            component.push(node);
            for neighbor in 0..n {
                if !visited[neighbor] && adj[node * n + neighbor] >= threshold {
                    visited[neighbor] = true;
                    queue.push(neighbor);
                }
            }
        }

        clusters.push(component);
    }

    // 4. Convert to IncidentCluster format
    let mut result: Vec<IncidentCluster> = Vec::new();
    let mut singletons = 0;

    for component in &clusters {
        if component.is_empty() {
            continue;
        }

        let signature_ids: Vec<usize> = component.iter()
            .map(|&node_idx| nodes[node_idx].sig_index)
            .collect();

        // Generate an incident name from the highest-severity (lowest number)
        // signature in the cluster
        let primary_node = component.iter()
            .min_by_key(|&&idx| nodes[idx].max_severity)
            .unwrap();
        let primary = &nodes[*primary_node];

        let incident_name = derive_incident_name(&primary.hydrated_signature, &primary.hosts);

        if component.len() == 1 {
            singletons += 1;
        }

        result.push(IncidentCluster {
            incident_name,
            signature_ids,
            max_llr_propagation: 0.0,
            osi_layer_classification: None,
            mean_cosine: 0.0,
            mean_llr: 0.0,
            mean_bayes_prob: 0.0,
            edge_count: 0,
        });
    }

    info!(
        "Spark Gravity Graph: {} nodes → {} clusters ({} multi-node, {} singletons), threshold={:.3}",
        n, clusters.len(), clusters.len() - singletons, singletons, threshold
    );

    result
}

/// Derive a human-readable incident name from the primary signature.
///
/// Extracts the semantic core of the error message (strips severity prefixes,
/// truncates to a readable length) to produce a cluster name similar to what
/// Gemini would generate.
pub fn derive_incident_name(signature: &str, _hosts: &[String]) -> String {
    // Strip common severity prefixes
    let cleaned = signature
        .trim_start_matches("FATAL: ")
        .trim_start_matches("CRITICAL: ")
        .trim_start_matches("ERROR: ")
        .trim_start_matches("EMERGENCY: ");

    // Truncate to a reasonable length for UI display
    let max_len = 80;
    let core = if cleaned.len() > max_len {
        &cleaned[..max_len]
    } else {
        cleaned
    };

    core.to_string()
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    /// Local CooldownEntry for backward-compatible tests
    #[derive(Clone, Debug)]
    pub struct CooldownEntry {
        pub corr_id: String,
        pub signature: String,
        pub embedding: Vec<f32>,
        pub dominant_signatures: Vec<String>,
        pub dominant_embeddings: Vec<Vec<f32>>,
        pub epoch_ts: i64,
        pub emit_anomaly: super::super::anomaly::Anomaly,
        pub rca_narrative: Option<String>,
    }

    /// Test-only version of is_emergent_signature using local CooldownEntry.
    fn is_emergent_signature(
        hosts: &[String],
        sig_embedding: &[f32],
        cache: &super::AHashMap<String, Vec<CooldownEntry>>,
        emergent_threshold: f32,
    ) -> bool {
        use super::correlation;
        for host in hosts {
            match cache.get(host) {
                Some(entries) => {
                    let is_repeat = entries.iter().any(|e| {
                        if correlation::cosine_similarity(sig_embedding, &e.embedding) >= emergent_threshold {
                            return true;
                        }
                        e.dominant_embeddings.iter().any(|dom_emb| {
                            correlation::cosine_similarity(sig_embedding, dom_emb) >= emergent_threshold
                        })
                    });
                    if !is_repeat { return true; }
                }
                None => { return true; }
            }
        }
        false
    }

    use super::*;
    use crate::rca::topology::DomainType;

    fn make_topo() -> AHashMap<String, TopologyNode> {
        let mut topo = AHashMap::new();
        // Auth LDAP scenario topology
        topo.insert("auth-service-01".into(), TopologyNode {
            domain: DomainType::Application,
            layer: crate::rca::topology::LayerType::ControlPlane,
            neighbors: vec!["db-reader-01".into(), "redis-cluster-01".into()],
            zone: None,
            region: None,
        });
        topo.insert("api-gateway-01".into(), TopologyNode {
            domain: DomainType::Application,
            layer: crate::rca::topology::LayerType::Northbound,
            neighbors: vec!["auth-service-01".into(), "payment-api-01".into(), "inventory-api-01".into()],
            zone: None,
            region: None,
        });
        topo.insert("web-portal-01".into(), TopologyNode {
            domain: DomainType::Application,
            layer: crate::rca::topology::LayerType::Northbound,
            neighbors: vec!["api-gateway-01".into()],
            zone: None,
            region: None,
        });
        // Network scenario topology
        topo.insert("core-router-01".into(), TopologyNode {
            domain: DomainType::Network,
            layer: crate::rca::topology::LayerType::DataPlane,
            neighbors: vec!["ingress-router-01".into(), "switch-a".into(), "switch-c".into()],
            zone: None,
            region: None,
        });
        topo.insert("ingress-router-01".into(), TopologyNode {
            domain: DomainType::Network,
            layer: crate::rca::topology::LayerType::DataPlane,
            neighbors: vec!["core-router-01".into()],
            zone: None,
            region: None,
        });
        topo.insert("switch-a".into(), TopologyNode {
            domain: DomainType::Network,
            layer: crate::rca::topology::LayerType::DataPlane,
            neighbors: vec!["core-router-01".into(), "edge-router-01".into(), "spine-sw-01".into()],
            zone: None,
            region: None,
        });
        // Payment API (not neighbor of auth-service)
        topo.insert("payment-api-01".into(), TopologyNode {
            domain: DomainType::Application,
            layer: crate::rca::topology::LayerType::Northbound,
            neighbors: vec!["kafka-broker-01".into(), "db-writer-01".into()],
            zone: None,
            region: None,
        });
        // Redis (neighbor of auth-service)
        topo.insert("redis-cluster-01".into(), TopologyNode {
            domain: DomainType::Application,
            layer: crate::rca::topology::LayerType::DataPlane,
            neighbors: vec!["auth-service-01".into()],
            zone: None,
            region: None,
        });
        topo
    }

    fn fake_embedding(seed: u8) -> Vec<f32> {
        // Deterministic pseudo-embedding using a prime-based hash.
        // Seeds close together produce similar embeddings;
        // distant seeds (e.g., 10 vs 200) produce near-orthogonal vectors.
        let mut emb = vec![0.0f32; 384];
        let prime = 31u64;
        let mut state = seed as u64;
        for i in 0..384 {
            state = state.wrapping_mul(prime).wrapping_add(i as u64 + 7);
            // Map to [-1, 1] range
            emb[i] = ((state % 10007) as f32 / 5003.5) - 1.0;
        }
        // Normalize
        let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
        if norm > 1e-8 {
            for v in emb.iter_mut() { *v /= norm; }
        }
        emb
    }

    fn similar_embedding(base: &[f32], perturbation: f32) -> Vec<f32> {
        // Create an embedding similar to `base` with controlled noise
        let mut emb = base.to_vec();
        for (i, v) in emb.iter_mut().enumerate() {
            *v += (i as f32 * perturbation).sin() * perturbation;
        }
        let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
        for v in emb.iter_mut() { *v /= norm; }
        emb
    }

    #[test]
    fn test_topo_direct_neighbor() {
        let topo = make_topo();
        let mut undirected_topo: AHashMap<&String, Vec<&String>> = AHashMap::new();
        for (node_name, node) in &topo {
            for neighbor in &node.neighbors {
                undirected_topo.entry(node_name).or_default().push(neighbor);
                undirected_topo.entry(neighbor).or_default().push(node_name);
            }
        }
        let config = GraphClusterConfig::default();
        let score = topo_adjacency(
            &["auth-service-01".into()],
            &["api-gateway-01".into()],
            &undirected_topo, &config
        );
        assert_eq!(score, 0.3, "api-gateway-01 has auth-service-01 as neighbor (1-hop = 0.3)");
    }

    #[test]
    fn test_topo_cross_domain() {
        let topo = make_topo();
        let mut undirected_topo: AHashMap<&String, Vec<&String>> = AHashMap::new();
        for (node_name, node) in &topo {
            for neighbor in &node.neighbors {
                undirected_topo.entry(node_name).or_default().push(neighbor);
                undirected_topo.entry(neighbor).or_default().push(node_name);
            }
        }
        let config = GraphClusterConfig::default();
        let score = topo_adjacency(
            &["auth-service-01".into()],
            &["core-router-01".into()],
            &undirected_topo, &config
        );
        assert_eq!(score, 0.0, "Application vs Network = 0.0");
    }

    #[test]
    fn test_temporal_proximity_same_instant() {
        let score = temporal_proximity(1_000_000_000, 1_000_000_000, 180_000_000_000);
        assert!((score - 1.0).abs() < 1e-5);
    }

    #[test]
    fn test_temporal_proximity_beyond_window() {
        let score = temporal_proximity(0, 200_000_000_000, 180_000_000_000);
        assert_eq!(score, 0.0);
    }

    #[test]
    fn test_auto_threshold_calm() {
        assert_eq!(auto_threshold(10, 0.45), 0.45);
        assert_eq!(auto_threshold(30, 0.45), 0.45);
    }

    #[test]
    fn test_auto_threshold_storm() {
        let t100 = auto_threshold(100, 0.45);
        assert!(t100 > 0.45, "Storm should tighten: {}", t100);
        assert!(t100 < 0.60, "Should not over-tighten: {}", t100);
    }

    #[test]
    fn test_auto_threshold_catastrophic() {
        let t500 = auto_threshold(500, 0.45);
        assert!(t500 <= 0.75, "Cap at 0.75: {}", t500);
    }

    #[test]
    fn test_cluster_related_signatures() {
        // Two semantically similar errors on topologically adjacent hosts
        // should cluster together.
        let topo = make_topo();
        let config = GraphClusterConfig::default();

        let base_emb = fake_embedding(42);
        let similar_emb = similar_embedding(&base_emb, 0.05); // Very similar

        let error_dist = vec![
            ErrorFrequency {
                signature: "FATAL: LDAP connection timeout".into(),
                count: 5,
                hosts_affected: 1,
                hosts: vec!["auth-service-01".into()],
                max_severity: 1,
                pct: 50.0,
                masked_signature: String::new(),
            },
            ErrorFrequency {
                signature: "CRITICAL: Downstream auth timed out".into(),
                count: 3,
                hosts_affected: 1,
                hosts: vec!["api-gateway-01".into()],
                max_severity: 3,
                pct: 30.0,
                masked_signature: String::new(),
            },
        ];

        let mut sig_embs: AHashMap<usize, Vec<f32>> = AHashMap::new();
        sig_embs.insert(0, base_emb);
        sig_embs.insert(1, similar_emb);

        let cascade = vec![];

        let clusters = cluster_signatures(
            &error_dist, &sig_embs, &cascade, &topo, &config, 180,
        );

        assert_eq!(clusters.len(), 1, "Related signatures should form ONE cluster");
        assert_eq!(clusters[0].signature_ids.len(), 2, "Both signatures in cluster");
    }

    #[test]
    fn test_cluster_unrelated_signatures() {
        // Two semantically different errors on topologically disconnected hosts
        // (different domains) should NOT cluster.
        let topo = make_topo();
        let config = GraphClusterConfig::default();

        let emb_a = fake_embedding(10); // Auth-like
        let emb_b = fake_embedding(200); // Network-like, very different seed

        let error_dist = vec![
            ErrorFrequency {
                signature: "FATAL: LDAP connection timeout".into(),
                count: 5,
                hosts_affected: 1,
                hosts: vec!["auth-service-01".into()],
                max_severity: 1,
                pct: 50.0,
                masked_signature: String::new(),
            },
            ErrorFrequency {
                signature: "FATAL: BGP route withdrawn".into(),
                count: 3,
                hosts_affected: 1,
                hosts: vec!["core-router-01".into()],
                max_severity: 1,
                pct: 30.0,
                masked_signature: String::new(),
            },
        ];

        let mut sig_embs: AHashMap<usize, Vec<f32>> = AHashMap::new();
        sig_embs.insert(0, emb_a);
        sig_embs.insert(1, emb_b);

        let clusters = cluster_signatures(
            &error_dist, &sig_embs, &[], &topo, &config, 180,
        );

        assert_eq!(clusters.len(), 2, "Unrelated signatures should be SEPARATE clusters");
    }

    #[test]
    fn test_emergent_signature_new_host() {
        let cache: AHashMap<String, Vec<CooldownEntry>> = AHashMap::new();
        let emb = fake_embedding(42);

        assert!(
            is_emergent_signature(&["brand-new-host".into()], &emb, &cache, 0.80),
            "Host not in cache = emergent"
        );
    }

    #[test]
    fn test_emergent_signature_same_error_repeat() {
        let emb = fake_embedding(42);
        let mut cache: AHashMap<String, Vec<CooldownEntry>> = AHashMap::new();
        cache.insert("auth-service-01".into(), vec![
            CooldownEntry {
                corr_id: "inc-001".into(),
                signature: "LDAP timeout".into(),
                embedding: emb.clone(), // Same embedding = exact repeat
                dominant_signatures: vec![],
                dominant_embeddings: vec![],
                epoch_ts: 1000,
                emit_anomaly: super::super::anomaly::Anomaly {
                    message: "LDAP timeout".into(),
                    severity: 1,
                    embedding: emb.clone(),
                    timestamp_ns: 1000,
                    host: "auth-service-01".into(),
                    signature: "LDAP timeout".into(),
                },
                rca_narrative: None,
            }
        ]);

        assert!(
            !is_emergent_signature(&["auth-service-01".into()], &emb, &cache, 0.80),
            "Same embedding on same host = crash-loop = NOT emergent"
        );
    }

    #[test]
    fn test_emergent_signature_different_error_same_host() {
        let emb_old = fake_embedding(42);
        let emb_new = fake_embedding(200); // Very different embedding

        let mut cache: AHashMap<String, Vec<CooldownEntry>> = AHashMap::new();
        cache.insert("auth-service-01".into(), vec![
            CooldownEntry {
                corr_id: "inc-001".into(),
                signature: "LDAP timeout".into(),
                embedding: emb_old.clone(),
                dominant_signatures: vec![],
                dominant_embeddings: vec![],
                epoch_ts: 1000,
                emit_anomaly: super::super::anomaly::Anomaly {
                    message: "LDAP timeout".into(),
                    severity: 1,
                    embedding: emb_old.clone(),
                    timestamp_ns: 1000,
                    host: "auth-service-01".into(),
                    signature: "LDAP timeout".into(),
                },
                rca_narrative: None,
            }
        ]);

        assert!(
            is_emergent_signature(&["auth-service-01".into()], &emb_new, &cache, 0.80),
            "Different error on same host = emergent = should cluster"
        );
    }

    #[test]
    fn test_emergent_signature_matches_dominant_error() {
        let emb_spark = fake_embedding(42);
        let emb_dominant = fake_embedding(100);
        let emb_new = fake_embedding(100); // Same as dominant, should match

        let mut cache: AHashMap<String, Vec<CooldownEntry>> = AHashMap::new();
        cache.insert("auth-service-01".into(), vec![
            CooldownEntry {
                corr_id: "inc-001".into(),
                signature: "LDAP timeout".into(),
                embedding: emb_spark.clone(),
                dominant_signatures: vec!["Database connection failed".into()],
                dominant_embeddings: vec![emb_dominant.clone()],
                epoch_ts: 1000,
                emit_anomaly: super::super::anomaly::Anomaly {
                    message: "LDAP timeout".into(),
                    severity: 1,
                    embedding: emb_spark.clone(),
                    timestamp_ns: 1000,
                    host: "auth-service-01".into(),
                    signature: "LDAP timeout".into(),
                },
                rca_narrative: None,
            }
        ]);

        assert!(
            !is_emergent_signature(&["auth-service-01".into()], &emb_new, &cache, 0.80),
            "New spark matches a dominant error embedding = NOT emergent"
        );
    }

    #[test]
    fn test_emergent_signature_misses_dominant_error() {
        let emb_spark = fake_embedding(42);
        let emb_dominant = fake_embedding(100);
        let emb_new = fake_embedding(200); // Completely different

        let mut cache: AHashMap<String, Vec<CooldownEntry>> = AHashMap::new();
        cache.insert("auth-service-01".into(), vec![
            CooldownEntry {
                corr_id: "inc-001".into(),
                signature: "LDAP timeout".into(),
                embedding: emb_spark.clone(),
                dominant_signatures: vec!["Database connection failed".into()],
                dominant_embeddings: vec![emb_dominant.clone()],
                epoch_ts: 1000,
                emit_anomaly: super::super::anomaly::Anomaly {
                    message: "LDAP timeout".into(),
                    severity: 1,
                    embedding: emb_spark.clone(),
                    timestamp_ns: 1000,
                    host: "auth-service-01".into(),
                    signature: "LDAP timeout".into(),
                },
                rca_narrative: None,
            }
        ]);

        assert!(
            is_emergent_signature(&["auth-service-01".into()], &emb_new, &cache, 0.80),
            "New spark misses both spark and dominant embeddings = emergent"
        );
    }

    #[test]
    fn test_derive_incident_name() {
        let name = derive_incident_name(
            "FATAL: LDAP backend connection timeout",
            &["auth-service-01".into()],
        );
        assert_eq!(name, "LDAP backend connection timeout");
    }
}
