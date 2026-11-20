use ahash::AHashMap;
use std::collections::VecDeque;
use crate::rca::topology::TopologyGraph;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct BayesianConfig {
    pub semantic_null_baseline: f32,
    pub semantic_sharpness: f32,
    pub hop_decay_rate: f32,
    pub tau_hop_secs: f32,
    pub no_path_penalty: f32,
    pub max_hops: usize,
    pub log_prior: f32,
    pub emergent_threshold: f32,
    /// Base LLR bonus for same-host (hop=0) incidents
    pub same_host_temporal_boost: f32,
    /// Temporal multiplier scaling for same-host decay
    pub same_host_temporal_scale: f32,
}

impl Default for BayesianConfig {
    fn default() -> Self {
        Self {
            semantic_null_baseline: 0.60,
            semantic_sharpness: 10.0,
            hop_decay_rate: 0.4,
            tau_hop_secs: 1.0,
            no_path_penalty: 0.0,
            max_hops: 6,
            log_prior: -2.0,
            emergent_threshold: 0.90,
            same_host_temporal_boost: 2.0,
            same_host_temporal_scale: 2.0,
        }
    }
}

/// Compute cosine similarity between two vectors.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len(), "Dimension mismatch");
    if a.is_empty() {
        return 0.0;
    }

    let mut dot: f32 = 0.0;
    let mut norm_a: f32 = 0.0;
    let mut norm_b: f32 = 0.0;

    for i in 0..a.len() {
        dot += a[i] * b[i];
        norm_a += a[i] * a[i];
        norm_b += b[i] * b[i];
    }

    let denom = norm_a.sqrt() * norm_b.sqrt();
    if denom < f32::EPSILON {
        return 0.0;
    }
    dot / denom
}

// ══════════════════════════════════════════════════════════════════════
// CSR-native graph operations — use TopologyGraph directly.
// ══════════════════════════════════════════════════════════════════════

/// Minimum hop distance between two host sets using the CSR TopologyGraph.
///
/// O(N + E) — directly traverses the CSR adjacency array.
/// Replaces `min_hop_distance()` which traverses the `AHashMap<&String, Vec<&String>>`
/// adjacency list and incurs O(N) per-neighbor lookup via `nodes.iter().position()`.
pub fn min_hop_distance_graph(
    hosts_a: &[String],
    hosts_b: &[String],
    graph: &TopologyGraph,
    max_hops: u32,
) -> Option<u32> {
    graph.min_hop_distance_sets(hosts_a, hosts_b, max_hops)
}

/// Bayesian edge weight using the CSR TopologyGraph directly.
///
/// Identical semantics to `bayesian_edge_weight()` but:
/// - Uses `TopologyGraph::min_hop_distance_sets()` for O(N+E) BFS (vs O(N*K))
/// - Uses `TopologyGraph::structural_similarity()` for structural prior
///   (GNN embedding cosine if available, otherwise K-Landmark cosine)
/// - Region lookup uses NodeMeta.region directly (no AHashMap<String, TopologyNode> lookup)
pub fn bayesian_edge_weight_graph(
    emb_a: &[f32], hosts_a: &[String], ts_a_ns: i64,
    emb_b: &[f32], hosts_b: &[String], ts_b_ns: i64,
    graph: &TopologyGraph,
    config: &BayesianConfig,
) -> (f32, f32, f32) {
    // Region check — use NodeMeta.region directly
    let region_a = hosts_a.iter().find_map(|h| {
        graph.find_node(h).and_then(|id| graph.node(id))
            .and_then(|m| if m.region.is_empty() { None } else { Some(m.region.clone()) })
    });
    let region_b = hosts_b.iter().find_map(|h| {
        graph.find_node(h).and_then(|id| graph.node(id))
            .and_then(|m| if m.region.is_empty() { None } else { Some(m.region.clone()) })
    });
    if let (Some(ra), Some(rb)) = (region_a, region_b) {
        if ra != rb {
            return (0.0, -10.0, -10.0);
        }
    }

    // Structural similarity prior — GNN cosine or K-Landmark cosine
    let struct_sim = graph.structural_similarity(hosts_a, hosts_b);
    // Blend structural similarity into semantic score: 0.3×struct + 0.7×text_cosine
    let text_cosine = cosine_similarity(emb_a, emb_b);
    let blended_cosine = 0.7 * text_cosine + 0.3 * struct_sim;
    let llr_semantic = config.semantic_sharpness * (blended_cosine - config.semantic_null_baseline);

    let llr_propagation = match min_hop_distance_graph(hosts_a, hosts_b, graph, config.max_hops as u32) {
        None => config.no_path_penalty,
        Some(0) => {
            let dt_secs = (ts_a_ns - ts_b_ns).unsigned_abs() as f64 / 1e9;
            let temporal = (-(dt_secs as f32) / config.tau_hop_secs).exp();
            config.same_host_temporal_boost + config.same_host_temporal_scale * temporal
        }
        Some(hops) => {
            let spatial = (-(hops as f32) * config.hop_decay_rate).exp();
            let dt_secs = (ts_a_ns - ts_b_ns).unsigned_abs() as f64 / 1e9;
            let expected_delay = config.tau_hop_secs * (hops as f32);
            let temporal = (-(dt_secs as f32) / expected_delay).exp();
            let score = spatial * temporal;
            if score > 0.1 {
                ((score * 10.0).ln() * 2.0).clamp(-4.0, 4.0)
            } else {
                -2.0
            }
        }
    };

    let log_odds = config.log_prior + llr_semantic + llr_propagation;
    let prob = 1.0 / (1.0 + (-log_odds).exp());
    (prob, llr_semantic, llr_propagation)
}

/// Structural role similarity between two node sets (GNN or Landmark embedding).
/// Returns ∈ [0, 1] where 1.0 means topologically identical role.
/// Used for cross-site incident pattern matching (e.g. INAR failure at den01 → abq01 pattern).
pub fn cross_site_similarity(hosts_a: &[String], hosts_b: &[String], graph: &TopologyGraph) -> f32 {
    graph.structural_similarity(hosts_a, hosts_b)
}

// ══════════════════════════════════════════════════════════════════════
// Legacy BFS operations — kept for backward compatibility.
// ══════════════════════════════════════════════════════════════════════

/// Compute BFS shortest path between two disjoint host sets.
pub fn min_hop_distance(
    hosts_a: &[String],
    hosts_b: &[String],
    undirected_topo: &AHashMap<&String, Vec<&String>>,
    max_hops: usize,
) -> Option<u32> {
    let mut best: Option<u32> = None;
    for ha in hosts_a {
        if hosts_b.contains(ha) {
            return Some(0);
        }
        let mut visited = std::collections::HashSet::new();
        let mut queue = VecDeque::new();
        queue.push_back((ha, 0u32));
        visited.insert(ha);

        while let Some((curr, depth)) = queue.pop_front() {
            if depth > 0 && hosts_b.contains(curr) {
                let d = best.map_or(depth, |b: u32| b.min(depth));
                best = Some(d);
                break;
            }
            if (depth as usize) < max_hops {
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
    best
}

/// Build an undirected topology adjacency map from the CMDB.
pub fn build_undirected_topo<'a>(
    topo: &'a ahash::AHashMap<String, crate::rca::topology::TopologyNode>,
) -> ahash::AHashMap<&'a String, Vec<&'a String>> {
    let mut out: ahash::AHashMap<&String, Vec<&String>> = ahash::AHashMap::new();
    for (name, node) in topo {
        for neighbor in &node.neighbors {
            out.entry(name).or_default().push(neighbor);
            out.entry(neighbor).or_default().push(name);
        }
    }
    out
}

/// Compute the Bayesian edge weight P(correlated) ∈ [0, 1].
pub fn bayesian_edge_weight(
    emb_a: &[f32], hosts_a: &[String], ts_a_ns: i64,
    emb_b: &[f32], hosts_b: &[String], ts_b_ns: i64,
    undirected_topo: &AHashMap<&String, Vec<&String>>,
    topo: &AHashMap<String, crate::rca::topology::TopologyNode>,
    config: &BayesianConfig,
) -> (f32, f32, f32) {
    let mut region_a = None;
    for ha in hosts_a {
        if let Some(node) = topo.get(ha) {
            if let Some(r) = &node.region {
                region_a = Some(r.clone());
                break;
            }
        }
    }
    let mut region_b = None;
    for hb in hosts_b {
        if let Some(node) = topo.get(hb) {
            if let Some(r) = &node.region {
                region_b = Some(r.clone());
                break;
            }
        }
    }

    if let (Some(ra), Some(rb)) = (region_a, region_b) {
        if ra != rb {
            return (0.0, -10.0, -10.0);
        }
    }

    let cosine = cosine_similarity(emb_a, emb_b);
    let llr_semantic = config.semantic_sharpness * (cosine - config.semantic_null_baseline);

    let llr_propagation = match min_hop_distance(hosts_a, hosts_b, undirected_topo, config.max_hops) {
        None => config.no_path_penalty,
        Some(0) => {
            let dt_secs = (ts_a_ns - ts_b_ns).unsigned_abs() as f64 / 1e9;
            let temporal = (-(dt_secs as f32) / config.tau_hop_secs).exp();
            config.same_host_temporal_boost + config.same_host_temporal_scale * temporal
        }
        Some(hops) => {
            let spatial = (-(hops as f32) * config.hop_decay_rate).exp();
            let dt_secs = (ts_a_ns - ts_b_ns).unsigned_abs() as f64 / 1e9;
            let expected_delay = config.tau_hop_secs * (hops as f32);
            let temporal = (-(dt_secs as f32) / expected_delay).exp();
            let score = spatial * temporal;
            if score > 0.1 {
                ((score * 10.0).ln() * 2.0).clamp(-4.0, 4.0)
            } else {
                -2.0
            }
        }
    };

    let log_odds = config.log_prior + llr_semantic + llr_propagation;
    let prob = 1.0 / (1.0 + (-log_odds).exp());

    (prob, llr_semantic, llr_propagation)
}

/// Cluster indices using Union-Find connected components on a Bayesian affinity matrix.
///
/// Two incidents `i` and `j` are linked (same component) when `matrix[i][j] >= threshold`.
/// Returns clusters as `Vec<Vec<usize>>`, each inner vec sorted ascending,
/// outer vec sorted largest cluster first.
pub fn cluster_by_threshold(matrix: &[Vec<f32>], threshold: f32) -> Vec<Vec<usize>> {
    let n = matrix.len();
    if n == 0 {
        return vec![];
    }

    // Union-Find with path compression + union by rank
    let mut parent: Vec<usize> = (0..n).collect();
    let mut rank: Vec<usize> = vec![0; n];

    fn find(parent: &mut [usize], x: usize) -> usize {
        if parent[x] != x {
            parent[x] = find(parent, parent[x]);
        }
        parent[x]
    }

    fn union(parent: &mut [usize], rank: &mut [usize], a: usize, b: usize) {
        let ra = find(parent, a);
        let rb = find(parent, b);
        if ra == rb {
            return;
        }
        if rank[ra] < rank[rb] {
            parent[ra] = rb;
        } else if rank[ra] > rank[rb] {
            parent[rb] = ra;
        } else {
            parent[rb] = ra;
            rank[ra] += 1;
        }
    }

    for i in 0..n {
        for j in (i + 1)..n {
            if matrix[i][j] >= threshold {
                union(&mut parent, &mut rank, i, j);
            }
        }
    }

    // Collect components
    let mut components: AHashMap<usize, Vec<usize>> = AHashMap::new();
    for i in 0..n {
        let root = find(&mut parent, i);
        components.entry(root).or_default().push(i);
    }

    let mut clusters: Vec<Vec<usize>> = components.into_values().collect();
    // Sort indices within each cluster
    for c in &mut clusters {
        c.sort_unstable();
    }
    // Sort clusters largest-first
    clusters.sort_by(|a, b| b.len().cmp(&a.len()));
    clusters
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_identity_matrix_all_singletons() {
        // Diagonal = 1.0, off-diagonal = 0.0 → N singleton clusters
        let matrix = vec![
            vec![1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0],
            vec![0.0, 0.0, 1.0],
        ];
        let clusters = cluster_by_threshold(&matrix, 0.5);
        assert_eq!(clusters.len(), 3);
        for c in &clusters {
            assert_eq!(c.len(), 1);
        }
    }

    #[test]
    fn test_fully_connected_single_cluster() {
        // All edges ≥ threshold → 1 cluster
        let matrix = vec![
            vec![1.0, 0.8, 0.7],
            vec![0.8, 1.0, 0.9],
            vec![0.7, 0.9, 1.0],
        ];
        let clusters = cluster_by_threshold(&matrix, 0.5);
        assert_eq!(clusters.len(), 1);
        assert_eq!(clusters[0], vec![0, 1, 2]);
    }

    #[test]
    fn test_block_diagonal_two_clusters() {
        // Two blocks: {0,1} and {2,3}
        let matrix = vec![
            vec![1.0, 0.9, 0.1, 0.05],
            vec![0.9, 1.0, 0.05, 0.1],
            vec![0.1, 0.05, 1.0, 0.85],
            vec![0.05, 0.1, 0.85, 1.0],
        ];
        let clusters = cluster_by_threshold(&matrix, 0.5);
        assert_eq!(clusters.len(), 2);
        // Both clusters should have exactly 2 elements
        assert_eq!(clusters[0].len(), 2);
        assert_eq!(clusters[1].len(), 2);
        // Verify the groups are correct (order doesn't matter)
        let flat: Vec<usize> = clusters.iter().flatten().copied().collect();
        assert!(flat.contains(&0));
        assert!(flat.contains(&1));
        assert!(flat.contains(&2));
        assert!(flat.contains(&3));
    }

    #[test]
    fn test_threshold_sensitivity() {
        // Edge weight exactly at boundary
        let matrix = vec![
            vec![1.0, 0.50, 0.49],
            vec![0.50, 1.0, 0.49],
            vec![0.49, 0.49, 1.0],
        ];
        let clusters = cluster_by_threshold(&matrix, 0.50);
        // 0-1 linked (0.50 >= 0.50), 2 isolated (0.49 < 0.50)
        assert_eq!(clusters.len(), 2);
        let big = &clusters[0];
        assert_eq!(big.len(), 2);
        assert!(big.contains(&0) && big.contains(&1));
        let small = &clusters[1];
        assert_eq!(small, &vec![2]);
    }

    #[test]
    fn test_transitive_chain() {
        // 0→1 linked, 1→2 linked, but 0→2 NOT directly linked.
        // Union-Find should still group all three via transitivity.
        let matrix = vec![
            vec![1.0, 0.7, 0.1],
            vec![0.7, 1.0, 0.6],
            vec![0.1, 0.6, 1.0],
        ];
        let clusters = cluster_by_threshold(&matrix, 0.5);
        assert_eq!(clusters.len(), 1);
        assert_eq!(clusters[0], vec![0, 1, 2]);
    }

    #[test]
    fn test_empty_matrix() {
        let clusters = cluster_by_threshold(&[], 0.5);
        assert!(clusters.is_empty());
    }

    #[test]
    fn test_single_element() {
        let matrix = vec![vec![1.0]];
        let clusters = cluster_by_threshold(&matrix, 0.5);
        assert_eq!(clusters.len(), 1);
        assert_eq!(clusters[0], vec![0]);
    }

    #[test]
    fn test_bayesian_cross_zone_with_topology_path() {
        let mut topo = AHashMap::new();
        let n1 = String::from("CN-1-router");
        let n2 = String::from("PPN-1-router");
        topo.insert(&n1, vec![&n2]);
        topo.insert(&n2, vec![&n1]);

        let config = BayesianConfig::default();
        let emb_a = vec![0.5; 384];
        let emb_b = vec![0.5; 384];
        
        let (prob, _, llr_prop) = bayesian_edge_weight(
            &emb_a, &[n1.clone()], 1000,
            &emb_b, &[n2.clone()], 1005,
            &topo, &AHashMap::new(), &config
        );

        assert!(llr_prop > 0.0, "Expected positive propagation score for linked hosts");
        assert!(prob > 0.5, "Expected high probability for linked hosts with identical embeddings");
    }

    #[test]
    fn test_bayesian_cross_zone_no_topology_path() {
        let topo = AHashMap::new();
        let n1 = String::from("CN-1-router");
        let n2 = String::from("PPN-1-router");

        let mut config = BayesianConfig::default();
        config.no_path_penalty = -5.0; // Enforce cross-zone isolation when no path exists
        let emb_a = vec![0.5; 384];
        let emb_b = vec![0.5; 384];
        
        let (prob, _, llr_prop) = bayesian_edge_weight(
            &emb_a, &[n1.clone()], 1000,
            &emb_b, &[n2.clone()], 1005,
            &topo, &AHashMap::new(), &config
        );

        assert_eq!(llr_prop, config.no_path_penalty, "Expected no path penalty");
        assert!(prob < 0.2, "Expected low probability for unlinked hosts even with identical embeddings");
    }

    #[test]
    fn test_bayesian_independent_scenarios_separated() {
        let mut topo = AHashMap::new();
        let n1 = String::from("hostA");
        let n2 = String::from("hostB");
        topo.insert(&n1, vec![&n2]);
        topo.insert(&n2, vec![&n1]);

        let config = BayesianConfig::default();
        let mut emb_a = vec![0.0; 384];
        emb_a[0] = 1.0;
        let mut emb_b = vec![0.0; 384];
        emb_b[1] = 1.0; // Orthogonal embedding -> Cosine similarity 0.0
        
        let (prob, llr_sem, _) = bayesian_edge_weight(
            &emb_a, &[n1.clone()], 1000,
            &emb_b, &[n2.clone()], 1005,
            &topo, &AHashMap::new(), &config
        );

        assert!(llr_sem < 0.0, "Expected negative semantic score for orthogonal embeddings");
        assert!(prob < 0.1, "Expected low probability despite topology link due to disjoint semantics");
    }

    #[test]
    fn test_network_ingress_cross_zone_hop_distance() {
        let mut topo = AHashMap::new();
        let n1 = String::from("ingress-router-1");
        let n2 = String::from("core-switch");
        let n3 = String::from("ingress-router-2");
        topo.insert(&n1, vec![&n2]);
        topo.insert(&n2, vec![&n1, &n3]);
        topo.insert(&n3, vec![&n2]);

        let config = BayesianConfig::default();
        let emb_a = vec![0.5; 384];
        let emb_b = vec![0.5; 384];
        
        let (prob, _, llr_prop) = bayesian_edge_weight(
            &emb_a, &[n1.clone()], 1000,
            &emb_b, &[n3.clone()], 1005, // 2 hops apart
            &topo, &AHashMap::new(), &config
        );

        assert!(llr_prop > 0.0, "Expected positive propagation score for 2 hops");
        assert!(prob > 0.5, "Expected high probability for 2 hops with identical embeddings");
    }
}

