//! Bayesian Incident Correlation Model — Phase 1
//!
//! Replaces the linear weighted-sum (`α·cos + β·topo + γ·temporal`) with a
//! Bayesian log-odds combiner over two independent evidence channels:
//!
//!   Channel 1 — Semantic Affinity:  LLR from cosine similarity
//!   Channel 2 — Spatio-Temporal:    hop-weighted spatial × temporal decay
//!
//! `P(correlated) = σ(log_prior + LLR_semantic + LLR_propagation)`

use ahash::AHashMap;
use tracing::{info, debug};

use super::gemini::IncidentCluster;
use super::profiler::{ErrorFrequency, CascadeEntry};
use crate::rca::topology::TopologyNode;

// ═══════════════════════════════════════════════════════════
// Configuration
// ═══════════════════════════════════════════════════════════

use crate::rca::math::{BayesianConfig, bayesian_edge_weight};

pub fn build_bayesian_config(rca: &crate::config::RcaConfig) -> BayesianConfig {
    BayesianConfig {
        semantic_null_baseline: rca.bayes_semantic_null_baseline,
        semantic_sharpness: rca.bayes_semantic_sharpness,
        hop_decay_rate: rca.bayes_hop_decay_rate,
        tau_hop_secs: rca.bayes_tau_hop_secs,
        no_path_penalty: rca.bayes_no_path_penalty,
        max_hops: rca.bayes_max_hops,
        log_prior: rca.bayes_log_prior,
        emergent_threshold: rca.bayes_cluster_threshold,
        same_host_temporal_boost: rca.bayes_same_host_temporal_boost,
        same_host_temporal_scale: rca.bayes_same_host_temporal_scale,
    }
}

// ═══════════════════════════════════════════════════════════
// Clustering (same connected-components as graph_cluster)
// ═══════════════════════════════════════════════════════════

/// Build an undirected topology adjacency map from the CMDB.
pub fn build_undirected_topo<'a>(topo: &'a AHashMap<String, TopologyNode>) -> AHashMap<&'a String, Vec<&'a String>> {
    let mut out: AHashMap<&String, Vec<&String>> = AHashMap::new();
    for (name, node) in topo {
        for neighbor in &node.neighbors {
            out.entry(name).or_default().push(neighbor);
            out.entry(neighbor).or_default().push(name);
        }
    }
    out
}

/// Run Bayesian clustering over candidate error signatures.
pub fn bayesian_cluster_signatures(
    error_distribution: &[ErrorFrequency],
    sig_embeddings: &AHashMap<usize, Vec<f32>>,
    temporal_cascade: &[CascadeEntry],
    topo: &AHashMap<String, TopologyNode>,
    config: &BayesianConfig,
) -> Vec<IncidentCluster> {
    let undirected_topo = build_undirected_topo(topo);

    // 1. Build graph nodes
    struct Node { sig_index: usize, embedding: Vec<f32>, hosts: Vec<String>, signature: String, first_seen_ns: i64, max_severity: u8 }
    let mut nodes: Vec<Node> = Vec::new();
    for (i, ed) in error_distribution.iter().enumerate() {
        if let Some(emb) = sig_embeddings.get(&i) {
            let first_seen = temporal_cascade.iter()
                .find(|tc| tc.signature == ed.signature)
                .map(|tc| tc.first_seen_ns)
                .unwrap_or(0);
            nodes.push(Node { sig_index: i, embedding: emb.clone(), hosts: ed.hosts.clone(), signature: ed.signature.clone(), first_seen_ns: first_seen, max_severity: ed.max_severity });
        }
    }
    if nodes.is_empty() { return Vec::new(); }

    let n = nodes.len();
    let threshold = config.emergent_threshold;

    debug!("Bayesian clustering: {} nodes, threshold={:.2}", n, threshold);

    // 2. Pairwise adjacency
    let mut adj = vec![0.0f32; n * n];
    for i in 0..n {
        for j in (i + 1)..n {
            let (p, _, _) = bayesian_edge_weight(
                &nodes[i].embedding, &nodes[i].hosts, nodes[i].first_seen_ns,
                &nodes[j].embedding, &nodes[j].hosts, nodes[j].first_seen_ns,
                &undirected_topo, topo, config,
            );
            adj[i * n + j] = p;
            adj[j * n + i] = p;
            if p >= threshold {
                info!(
                    "  EDGE [{} ↔ {}] P={:.3} | hosts: {:?} ↔ {:?}",
                    &nodes[i].signature[..nodes[i].signature.len().min(50)],
                    &nodes[j].signature[..nodes[j].signature.len().min(50)],
                    p, &nodes[i].hosts, &nodes[j].hosts,
                );
            }
        }
    }

    // 3. Connected components via BFS
    let mut visited = vec![false; n];
    let mut clusters: Vec<Vec<usize>> = Vec::new();
    for start in 0..n {
        if visited[start] { continue; }
        let mut comp = Vec::new();
        let mut queue = vec![start];
        visited[start] = true;
        while let Some(node) = queue.pop() {
            comp.push(node);
            for neighbor in 0..n {
                if !visited[neighbor] && adj[node * n + neighbor] >= threshold {
                    visited[neighbor] = true;
                    queue.push(neighbor);
                }
            }
        }
        clusters.push(comp);
    }

    // 4. Convert to IncidentCluster
    let mut result = Vec::new();
    let mut singletons = 0;
    for comp in &clusters {
        if comp.is_empty() { continue; }
        let sig_ids: Vec<usize> = comp.iter().map(|&idx| nodes[idx].sig_index).collect();
        let primary = comp.iter().min_by_key(|&&idx| nodes[idx].max_severity).unwrap();
        let p = &nodes[*primary];
        let name = super::graph_cluster::derive_incident_name(&p.signature, &p.hosts);
        if comp.len() == 1 { singletons += 1; }
        
        let mut max_llr = 0.0f32;
        for &idx in comp {
            if idx != *primary {
                let (_, _, llr) = bayesian_edge_weight(
                    &p.embedding, &p.hosts, p.first_seen_ns,
                    &nodes[idx].embedding, &nodes[idx].hosts, nodes[idx].first_seen_ns,
                    &undirected_topo, topo, config,
                );
                if llr > max_llr {
                    max_llr = llr;
                }
            }
        }
        
        result.push(IncidentCluster { incident_name: name, signature_ids: sig_ids, max_llr_propagation: max_llr, osi_layer_classification: None, mean_cosine: 0.0, mean_llr: 0.0, mean_bayes_prob: 0.0, edge_count: 0 });
    }

    info!(
        "Bayesian clustering: {} nodes → {} clusters ({} multi, {} single)",
        n, clusters.len(), clusters.len() - singletons, singletons
    );
    result
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD against Chaos Monkey scenarios
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rca::topology::{DomainType, LayerType};
    use crate::rca::math::min_hop_distance;

    fn default_cfg() -> BayesianConfig { BayesianConfig::default() }

    /// Build the chaos-monkey topology (subset relevant for tests).
    fn chaos_topo() -> AHashMap<String, TopologyNode> {
        let mut t = AHashMap::new();
        let app = |neighbors: Vec<&str>| TopologyNode {
            domain: DomainType::Application,
            layer: LayerType::ControlPlane,
            neighbors: neighbors.into_iter().map(String::from).collect(),
            zone: None,
            region: None,
        };
        let net = |neighbors: Vec<&str>| TopologyNode {
            domain: DomainType::Network,
            layer: LayerType::DataPlane,
            neighbors: neighbors.into_iter().map(String::from).collect(),
            zone: None,
            region: None,
        };
        // App topology
        t.insert("auth-service-02".into(), app(vec!["db-reader-02", "redis-cluster-02"]));
        t.insert("api-gateway-02".into(), app(vec!["auth-service-02", "payment-api-02", "inventory-api-02"]));
        t.insert("payment-api-02".into(), app(vec!["kafka-broker-02", "db-writer-01"]));
        t.insert("webhook-worker-02".into(), app(vec!["kafka-broker-02", "rabbitmq-cluster-02"]));
        t.insert("kafka-broker-02".into(), app(vec!["zookeeper-02"]));
        t.insert("inventory-api-02".into(), app(vec!["ecommerce-api"]));
        t.insert("ecommerce-ui".into(), app(vec!["ecommerce-api"]));
        t.insert("web-portal-02".into(), app(vec!["api-gateway-02"]));
        // Network topology
        t.insert("core-router-02".into(), net(vec!["ingress-router-02", "switch-b", "switch-d"]));
        t.insert("ingress-router-02".into(), net(vec!["core-router-02"]));
        t.insert("switch-b".into(), net(vec!["core-router-02", "edge-router-02", "spine-sw-02"]));
        t.insert("spine-sw-02".into(), net(vec!["switch-b", "leaf-sw-03", "leaf-sw-04"]));
        t.insert("edge-router-02".into(), net(vec!["switch-b"]));
        t
    }

    /// Create two 384-dim embeddings with a target cosine similarity.
    fn make_pair(target_cos: f32) -> (Vec<f32>, Vec<f32>) {
        let mut a = vec![0.0f32; 384];
        a[0] = 1.0; a[1] = 0.5; a[2] = 0.3;
        // b = mix of a (for similarity) + orthogonal component
        let mut b = vec![0.0f32; 384];
        let mix = target_cos.max(0.0).min(1.0);
        b[0] = mix; b[1] = mix * 0.5; b[2] = mix * 0.3;
        b[3] = (1.0 - mix * mix).sqrt(); // orthogonal
        // Normalize
        let norm_a: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
        let norm_b: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
        for x in a.iter_mut() { *x /= norm_a; }
        for x in b.iter_mut() { *x /= norm_b; }
        (a, b)
    }

    fn ns(secs: i64) -> i64 { secs * 1_000_000_000 }
    fn ms(millis: i64) -> i64 { millis * 1_000_000 }

    // ─── Hop Distance Tests ──

    #[test]
    fn test_hop_same_host() {
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let d = min_hop_distance(
            &["api-gateway-02".into()], &["api-gateway-02".into()], &ut, 6,
        );
        assert_eq!(d, Some(0));
    }

    #[test]
    fn test_hop_direct_neighbor() {
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let d = min_hop_distance(
            &["api-gateway-02".into()], &["auth-service-02".into()], &ut, 6,
        );
        assert_eq!(d, Some(1));
    }

    #[test]
    fn test_hop_two_hops() {
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        // api-gateway-02 → payment-api-02 → kafka-broker-02
        let d = min_hop_distance(
            &["api-gateway-02".into()], &["kafka-broker-02".into()], &ut, 6,
        );
        assert_eq!(d, Some(2));
    }

    #[test]
    fn test_hop_no_path_cross_domain() {
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        // App host ↔ Network host — no path in our test topology
        let d = min_hop_distance(
            &["auth-service-02".into()], &["core-router-02".into()], &ut, 6,
        );
        assert_eq!(d, None);
    }

    #[test]
    fn test_hop_unknown_host() {
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let d = min_hop_distance(
            &["gke-metrics-agent-twv82".into()], &["auth-service-02".into()], &ut, 6,
        );
        assert_eq!(d, None);
    }

    // ─── Bayesian Edge Weight Tests ──

    #[test]
    fn test_same_scenario_neighbors_high_p() {
        // Auth LDAP scenario: auth-service-02 ↔ api-gateway-02
        // 1-hop neighbors, semantically similar (both auth/timeout errors)
        // At regional scale (tau=1.0s), errors propagate between hosts in milliseconds
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.70);

        let p = bayesian_edge_weight(
            &ea, &["auth-service-02".into()], ms(100_000),
            &eb, &["api-gateway-02".into()], ms(100_200), // 200ms later
            &ut, &topo, &cfg,
        );
        assert!(p.0 > 0.70, "Same-scenario neighbors should have P > 0.70, got {:.3}", p.0);
    }

    #[test]
    fn test_cross_scenario_distant_low_p() {
        // DB Pool (payment-api-02) ↔ Webhook Blackhole (webhook-worker-02)
        // 3 hops apart, different error semantics (cosine ~0.35)
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.35);

        let p = bayesian_edge_weight(
            &ea, &["payment-api-02".into()], ns(100),
            &eb, &["webhook-worker-02".into()], ns(100),
            &ut, &topo, &cfg,
        );
        assert!(p.0 < 0.50, "Cross-scenario should have P < 0.50, got {:.3}", p.0);
    }

    #[test]
    fn test_no_topology_path_penalized_p() {
        // gke-metrics-agent (not in topology) ↔ any known host
        // With no_path_penalty=-2.0, topology-less hosts are strongly penalized
        // cosine=0.50 is below baseline 0.60, so semantic is negative
        // log_odds = -2.0 + 10*(0.50-0.60) + (-2.0) = -5.0 → P ≈ 0.007
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let mut cfg = default_cfg();
        cfg.no_path_penalty = -2.0;
        let (ea, eb) = make_pair(0.50);

        let p = bayesian_edge_weight(
            &ea, &["gke-metrics-agent-twv82".into()], ns(100),
            &eb, &["auth-service-02".into()], ns(100),
            &ut, &topo, &cfg,
        );
        // With -2.0 penalty and cosine below baseline, very low
        assert!(p.0 < 0.05, "No-path with below-baseline cosine should be very low, got {:.3}", p.0);
    }

    #[test]
    fn test_same_host_high_p() {
        // Same host, two different error signatures
        // At regional scale (tau=1.0s), same-host events within 200ms are strongly correlated
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.50);

        let p = bayesian_edge_weight(
            &ea, &["auth-service-02".into()], ms(100_000),
            &eb, &["auth-service-02".into()], ms(100_200), // 200ms later
            &ut, &topo, &cfg,
        );
        assert!(p.0 > 0.70, "Same-host should have P > 0.70, got {:.3}", p.0);
    }

    #[test]
    fn test_network_cascade_high_p() {
        // BGP scenario: core-router-02 ↔ ingress-router-02 (1-hop)
        // At regional scale, sub-second propagation between network peers
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.65);

        let p = bayesian_edge_weight(
            &ea, &["core-router-02".into()], ms(100_000),
            &eb, &["ingress-router-02".into()], ms(100_300), // 300ms later
            &ut, &topo, &cfg,
        );
        assert!(p.0 > 0.70, "Network cascade should have P > 0.70, got {:.3}", p.0);
    }

    #[test]
    fn test_semantically_similar_but_far_moderate_p() {
        // Two moderately similar errors (cosine=0.45) on hosts with no topology path
        // Semantic is negative (below 0.60 baseline), no propagation evidence (neutral 0.0)
        // log_odds = -2.0 + 10*(0.45-0.60) + 0.0 = -3.5 → P ≈ 0.029
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.45);

        // App host ↔ Network host — no path between domains
        let p = bayesian_edge_weight(
            &ea, &["auth-service-02".into()], ns(100),
            &eb, &["core-router-02".into()], ns(100),
            &ut, &topo, &cfg,
        );
        assert!(p.0 < 0.50, "Similar but no path should be < 0.50, got {:.3}", p.0);
    }

    #[test]
    fn test_negative_semantic_evidence() {
        // Completely unrelated errors (cosine=0.15, well below null baseline)
        // Even on neighboring hosts with sub-second timing
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.15);

        let p = bayesian_edge_weight(
            &ea, &["api-gateway-02".into()], ms(100_000),
            &eb, &["auth-service-02".into()], ms(100_200),
            &ut, &topo, &cfg,
        );
        assert!(p.0 < 0.40, "Negative semantic should reduce P even for neighbors, got {:.3}", p.0);
    }

    #[test]
    fn test_temporal_decay_matters() {
        // Same scenario, 1-hop neighbors — close in time vs far apart
        // With tau=1.0s: 100ms gap → temporal ≈ 0.90, 5s gap → temporal ≈ 0.007
        let topo = chaos_topo();
        let ut = build_undirected_topo(&topo);
        let cfg = default_cfg();
        let (ea, eb) = make_pair(0.60);

        let p_close = bayesian_edge_weight(
            &ea, &["core-router-02".into()], ms(100_000),
            &eb, &["ingress-router-02".into()], ms(100_100), // 100ms later
            &ut, &topo, &cfg,
        );
        let p_far = bayesian_edge_weight(
            &ea, &["core-router-02".into()], ms(100_000),
            &eb, &["ingress-router-02".into()], ms(105_000), // 5s later
            &ut, &topo, &cfg,
        );
        assert!(p_close > p_far, "Closer in time should have higher P: {:.3} vs {:.3}", p_close.0, p_far.0);
    }
}
