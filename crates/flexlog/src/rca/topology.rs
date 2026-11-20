use anyhow::{Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use ahash::AHashMap;
use tracing::{info, warn};

// ══════════════════════════════════════════════════════════════════════
// Legacy CMDB types — kept for backward compatibility with callers that
// still use AHashMap<String, TopologyNode>.  Do not remove.
// ══════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub enum DomainType {
    Network,
    Application,
    Storage,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase")]
pub enum LayerType {
    DataPlane,
    ControlPlane,
    Northbound,
    #[serde(rename = "OSS/BSS")]
    OssBss,
}

fn default_layer() -> LayerType {
    LayerType::DataPlane
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyNode {
    #[serde(rename = "type")]
    pub domain: DomainType,
    #[serde(default = "default_layer")]
    pub layer: LayerType,
    #[serde(default)]
    pub neighbors: Vec<String>,
    #[serde(default)]
    pub zone: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyDocument {
    pub nodes: HashMap<String, TopologyNode>,
}

#[derive(Debug, Clone)]
pub struct BridgeEdge {
    pub node_a: String,
    pub zone_a: String,
    pub node_b: String,
    pub zone_b: String,
}

pub fn detect_bridge_edges(topo: &AHashMap<String, TopologyNode>) -> Vec<BridgeEdge> {
    let mut bridges = Vec::new();
    for (name, node) in topo {
        let zone_a = node.zone.as_deref().unwrap_or("unknown");
        for neighbor in &node.neighbors {
            if let Some(n_node) = topo.get(neighbor) {
                let zone_b = n_node.zone.as_deref().unwrap_or("unknown");
                if zone_a != zone_b && zone_a != "unknown" && zone_b != "unknown" {
                    bridges.push(BridgeEdge {
                        node_a: name.clone(),
                        zone_a: zone_a.to_string(),
                        node_b: neighbor.clone(),
                        zone_b: zone_b.to_string(),
                    });
                }
            }
        }
    }
    bridges
}

// ══════════════════════════════════════════════════════════════════════
// Geographic / POP Site Code Extraction Utility
// ══════════════════════════════════════════════════════════════════════

/// Extracts a standardized site prefix (e.g., nac, naw03, nae11, den)
/// from a hostname using prioritized token rules.
pub fn extract_virtual_site_pop(hostname: &str) -> Option<String> {
    let s = hostname.to_lowercase();
    let tokens: Vec<&str> = s.split(|c| c == '.' || c == '-').collect();
    
    // 1st pass: look for nae\d+, naw\d+, nac\d+
    for &t in &tokens {
        if (t.starts_with("nae") || t.starts_with("naw") || t.starts_with("nac")) 
            && t.len() > 3 
            && t[3..].chars().all(|c| c.is_ascii_digit()) 
        {
            return Some(t.to_string());
        }
    }
    
    // 2nd pass: look for exact matches of nae, naw, nac
    for &t in &tokens {
        if t == "nae" || t == "naw" || t == "nac" {
            return Some(t.to_string());
        }
    }
    
    // 3rd pass: look for exact matches of den, chi, res
    for &t in &tokens {
        if t == "den" || t == "chi" || t == "res" {
            return Some(t.to_string());
        }
    }
    
    None
}

// ══════════════════════════════════════════════════════════════════════
// TopologyGraph — CSR sparse graph with rich carrier network metadata.
//
// Replaces spine_topology.yaml + AHashMap<String, TopologyNode>.
// Built from the BQ topology lookup tables at daemon startup (15-min refresh).
// Stores full carrier circuit, IP, BGP, and SMAC satellite metadata.
// ══════════════════════════════════════════════════════════════════════

/// Reserved role label for the synthetic per-site anchor nodes that
/// [`TopologyGraph::build`] injects. Deployments must not use this label
/// for real devices.
pub const VIRTUAL_SITE_ROLE: &str = "VirtualSiteNode";

/// Pluggable topology source.
///
/// Open core ships no built-in hydrator — a deployment provides one (e.g. a
/// BigQuery- or CMDB-backed implementation) and the daemon calls
/// [`TopologyHydrator::hydrate`] at startup and on refresh. Open core's own
/// fallback path loads a static YAML topology instead
/// (see [`fetch_topology_graph_from_gcs_yaml`]).
#[async_trait::async_trait]
pub trait TopologyHydrator: Send + Sync {
    /// Build a fresh [`TopologyGraph`] from the backing source.
    async fn hydrate(&self) -> Result<TopologyGraph>;
}

/// Factory that builds a [`TopologyHydrator`] from opaque deployment config.
///
/// The config blob is the `topology_hydrator` value from the RCA manifest,
/// passed through verbatim; open core never inspects its shape.
pub type TopologyHydratorFactory =
    fn(serde_yaml::Value) -> Result<Box<dyn TopologyHydrator>>;

static HYDRATOR_FACTORY: std::sync::OnceLock<TopologyHydratorFactory> = std::sync::OnceLock::new();

/// Register the process-wide topology-hydrator factory.
///
/// A deployment's entrypoint calls this once at startup (before the RCA daemon
/// runs) to plug in its hydrator implementation. Open core never calls this;
/// with no factory registered the daemon falls back to static YAML topology.
/// The first registration wins; later calls are ignored.
pub fn register_topology_hydrator_factory(factory: TopologyHydratorFactory) {
    let _ = HYDRATOR_FACTORY.set(factory);
}

/// Return the registered hydrator factory, if any.
pub fn topology_hydrator_factory() -> Option<TopologyHydratorFactory> {
    HYDRATOR_FACTORY.get().copied()
}

/// Type of connection between two nodes.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum EdgeType {
    /// Physical carrier leased line (INAR → AGGS via Lumen/ZAYO/Shaw)
    CarrierCircuit,
    /// BGP peering (DCAR → GoBGP resolver)
    Bgp,
    /// Core inter-site backbone circuit
    Backbone,
    /// Synthetic monitor probe path (canary → target)
    Probe,
    /// Management plane connection
    Management,
    /// Logical virtual link (SMAC cluster → core node)
    #[default]
    VirtualLink,
}

/// Full metadata for a node in the topology.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeMeta {
    /// Fully-qualified domain name (primary identifier)
    pub fqdn: String,
    /// Short hostname (first FQDN label)
    pub short_name: String,
    /// Device role label. Opaque to open core; assigned by the hydrator's
    /// classifier. The reserved value [`VIRTUAL_SITE_ROLE`] marks synthetic
    /// site-anchor nodes. Empty string means "unclassified".
    #[serde(default)]
    pub device_type: String,
    /// Whether this node acts as a site core / backbone anchor. Used by the
    /// graph's virtual-link and landmark-selection heuristics. Set by the
    /// hydrator; open core never infers it.
    #[serde(default)]
    pub is_core: bool,
    /// Site zone (e.g. "naw03", "nae11", "nac01")
    pub site: String,
    /// Region (first three chars of `site`, by convention)
    pub region: String,
    /// All interface IP addresses for this device
    pub ips: Vec<String>,
    /// Cluster name — hydrator-specific, optional
    #[serde(default)]
    pub smac_cluster: Option<String>,
    /// Satellite / carrier ID — hydrator-specific, optional
    #[serde(default)]
    pub satellite_id: Option<u32>,
    /// Logical core-node anchor — hydrator-specific, optional
    #[serde(default)]
    pub core_node: Option<String>,
    /// BGP AS number — hydrator-specific, optional
    #[serde(default)]
    pub as_number: Option<u32>,
    /// Zone ownership — for inter-zone bridge detection
    #[serde(default)]
    pub zone: Option<String>,
}

impl NodeMeta {
    /// True if this is a synthetic per-site anchor node.
    pub fn is_virtual_site(&self) -> bool {
        self.device_type == VIRTUAL_SITE_ROLE
    }

    /// Convert to legacy TopologyNode for backward compat.
    pub fn to_topology_node(&self, neighbors: &[String]) -> TopologyNode {
        TopologyNode {
            // Every current device role sits in the Network domain.
            domain: DomainType::Network,
            layer: LayerType::DataPlane,
            neighbors: neighbors.to_vec(),
            zone: self.zone.clone(),
            region: if self.region.is_empty() { None } else { Some(self.region.clone()) },
        }
    }
}

/// Rich metadata for a directed edge in the GC topology.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EdgeMeta {
    pub edge_type: EdgeType,
    /// Carrier circuit identifier (e.g. "443439181", "BBKR6743")
    pub circuit_id: Option<String>,
    /// Carrier name (e.g. "LUMEN TECHNOLOGIES INC", "ZAYO", "SHAW")
    pub carrier: Option<String>,
    /// Interface on the src side
    pub interface_a: Option<String>,
    /// Interface on the dst side
    pub interface_z: Option<String>,
    /// BGP remote AS number (for Bgp edges)
    pub remote_as: Option<u32>,
}

/// K-Landmark structural embeddings.
///
/// Each node's embedding is its BFS distance vector to K landmark nodes
/// (one high-degree core router per site). Cosine similarity between two
/// node embeddings approximates topological proximity.
///
/// Replaces the O(N³) all-pairs BFS in `compute_structural_embeddings()`.
#[derive(Debug, Clone)]
pub struct LandmarkEmbeddings {
    /// Which node_ids were chosen as landmarks
    pub landmark_ids: Vec<u32>,
    /// Normalized landmark distance vectors, indexed by node_id.
    /// `embeddings[node_id]` = f32 slice of length K.
    pub embeddings: Vec<Vec<f32>>,
    /// K (embedding dimension)
    pub k: usize,
}

impl LandmarkEmbeddings {
    /// Cosine similarity between two nodes — O(K) dot product.
    pub fn cosine(&self, a: u32, b: u32) -> f32 {
        let ea = &self.embeddings[a as usize];
        let eb = &self.embeddings[b as usize];
        // Already L2-normalized so dot product = cosine
        ea.iter().zip(eb.iter()).map(|(x, y)| x * y).sum()
    }

    /// Return an empty (no-topology) embedding set.
    pub fn empty() -> Self {
        Self { landmark_ids: Vec::new(), embeddings: Vec::new(), k: 0 }
    }
}

/// Trained Node2Vec GNN embeddings — loaded from Arrow IPC on GCS.
///
/// Each node gets a fixed 64-dim embedding capturing structural role:
/// all INARs cluster together, all DCARs cluster together, regardless
/// of geographic site. Enables cross-site failure pattern transfer.
#[derive(Debug, Clone)]
pub struct GnnEmbeddings {
    /// node_id → 64-dim embedding
    pub embeddings: Vec<[f32; 64]>,
    /// Training version timestamp
    pub version: u64,
}

impl GnnEmbeddings {
    /// Cosine similarity between two nodes using GNN embeddings — O(64).
    pub fn cosine(&self, a: u32, b: u32) -> f32 {
        let ea = &self.embeddings[a as usize];
        let eb = &self.embeddings[b as usize];
        let dot: f32 = ea.iter().zip(eb.iter()).map(|(x, y)| x * y).sum();
        let na: f32 = ea.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-8);
        let nb: f32 = eb.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-8);
        dot / (na * nb)
    }
}

/// CSR sparse graph — the live GC network topology.
///
/// Built from the BQ topology lookup tables (15-min refresh). Replaces the static
/// `spine_topology.yaml` and its hollow abstract switch labels.
///
/// Layout:
/// - Node i's neighbors: `neighbors[offsets[i]..offsets[i+1]]`
/// - Parallel edge metadata: `edges[offsets[i]..offsets[i+1]]`
pub struct TopologyGraph {
    // ── Multi-key node lookup ──────────────────────────────────────────
    /// FQDN → node_id  (primary lookup)
    pub node_index:  AHashMap<String, u32>,
    /// IP address → node_id  (from new_ipintmap)
    pub ip_index:    AHashMap<String, u32>,
    /// Short hostname → node_id  (e.g. "inar02-gprod.den01")
    pub host_index:  AHashMap<String, u32>,

    // ── Node metadata (parallel array, indexed by node_id) ────────────
    pub nodes: Vec<NodeMeta>,

    // ── CSR adjacency (undirected) ─────────────────────────────────────
    /// offsets[i]..offsets[i+1] = neighbor range for node i
    pub offsets:   Vec<u32>,
    /// Flat neighbor node_ids
    pub neighbors: Vec<u32>,
    /// Edge metadata parallel to `neighbors`
    pub edges: Vec<EdgeMeta>,

    // ── Structural embeddings ──────────────────────────────────────────
    /// K-Landmark BFS embeddings (computed at hydration time, O(K*(N+E)))
    pub landmark_embs: LandmarkEmbeddings,
    /// GNN Node2Vec embeddings (loaded from GCS Arrow IPC, weekly refresh)
    pub gnn_embs: Option<GnnEmbeddings>,

    /// Hydration timestamp (Unix seconds)
    pub version: u64,
    /// Whether this is an inferred topology where all hosts are 1 hop apart
    pub inferred: bool,
}

impl TopologyGraph {
    /// Create an empty graph (no-topology fallback).
    pub fn empty() -> Self {
        Self {
            node_index: AHashMap::new(),
            ip_index:   AHashMap::new(),
            host_index: AHashMap::new(),
            nodes: Vec::new(),
            offsets: vec![0],
            neighbors: Vec::new(),
            edges: Vec::new(),
            landmark_embs: LandmarkEmbeddings::empty(),
            gnn_embs: None,
            version: 0,
            inferred: false,
        }
    }

    /// Create an inferred 1-hop topology.
    pub fn inferred() -> Self {
        Self {
            node_index: AHashMap::new(),
            ip_index:   AHashMap::new(),
            host_index: AHashMap::new(),
            nodes: Vec::new(),
            offsets: vec![0],
            neighbors: Vec::new(),
            edges: Vec::new(),
            landmark_embs: LandmarkEmbeddings::empty(),
            gnn_embs: None,
            version: 0,
            inferred: true,
        }
    }

    /// Build CSR graph from raw node + edge lists.
    pub fn build(
        nodes: Vec<NodeMeta>,
        raw_edges: Vec<(u32, u32, EdgeMeta)>,
        version: u64,
    ) -> Self {
        // ── Post-process to inject VirtualSiteNodes and draw virtual links ──
        let mut nodes_working = nodes;
        let mut edges_working = raw_edges;

        // Collect all existing nodes to easily check presence by FQDN
        let mut existing_fqdns: AHashMap<String, usize> = nodes_working.iter().enumerate()
            .map(|(idx, n)| (n.fqdn.clone(), idx))
            .collect();

        // Identify the core nodes for each site
        let mut site_cores: AHashMap<String, Vec<usize>> = AHashMap::new();
        for (idx, node) in nodes_working.iter().enumerate() {
            if node.is_core {
                site_cores.entry(node.site.clone()).or_default().push(idx);
            }
        }

        // Scan all nodes to ensure they have their VirtualNode-<site> and draw virtual links
        let mut i = 0;
        while i < nodes_working.len() {
            let node_fqdn = nodes_working[i].fqdn.clone();
            let is_virtual = nodes_working[i].is_virtual_site();

            if let Some(site) = extract_virtual_site_pop(&node_fqdn) {
                if !is_virtual {
                    let vnode_fqdn = format!("VirtualNode-{}", site);

                    let vnode_idx = if let Some(&idx) = existing_fqdns.get(&vnode_fqdn) {
                        idx
                    } else {
                        let new_idx = nodes_working.len();
                        let vnode = NodeMeta {
                            fqdn: vnode_fqdn.clone(),
                            short_name: vnode_fqdn.clone(),
                            device_type: VIRTUAL_SITE_ROLE.to_string(),
                            is_core: false,
                            site: site.clone(),
                            region: site.get(..3).unwrap_or("").to_string(),
                            ips: Vec::new(),
                            smac_cluster: None,
                            satellite_id: None,
                            core_node: None,
                            as_number: None,
                            zone: None,
                        };
                        nodes_working.push(vnode);
                        existing_fqdns.insert(vnode_fqdn.clone(), new_idx);
                        new_idx
                    };

                    let edge_exists = edges_working.iter().any(|(a, b, _)| {
                        ((*a as usize == i) && (*b as usize == vnode_idx)) ||
                        ((*a as usize == vnode_idx) && (*b as usize == i))
                    });

                    if !edge_exists {
                        edges_working.push((
                            i as u32,
                            vnode_idx as u32,
                            EdgeMeta {
                                edge_type: EdgeType::VirtualLink,
                                circuit_id: Some(format!("VIRTUAL-SITE-LINK-{}", site)),
                                carrier: Some("Virtual-POP-Backplane".to_string()),
                                ..Default::default()
                            }
                        ));
                    }

                    if let Some(cores) = site_cores.get(&site) {
                        for &core_idx in cores {
                            let core_edge_exists = edges_working.iter().any(|(a, b, _)| {
                                ((*a as usize == vnode_idx) && (*b as usize == core_idx)) ||
                                ((*a as usize == core_idx) && (*b as usize == vnode_idx))
                            });
                            if !core_edge_exists {
                                edges_working.push((
                                    vnode_idx as u32,
                                    core_idx as u32,
                                    EdgeMeta {
                                        edge_type: EdgeType::VirtualLink,
                                        circuit_id: Some(format!("VIRTUAL-CORE-LINK-{}", site)),
                                        carrier: Some("Virtual-POP-Backplane".to_string()),
                                        ..Default::default()
                                    }
                                ));
                            }
                        }
                    }
                }
            }
            i += 1;
        }

        let n = nodes_working.len();
        let nodes = nodes_working;
        let raw_edges = edges_working;

        // ── Multi-key index ─────────────────────────────────────────
        let mut node_index: AHashMap<String, u32> = AHashMap::with_capacity(n);
        let mut ip_index:   AHashMap<String, u32> = AHashMap::new();
        let mut host_index: AHashMap<String, u32> = AHashMap::with_capacity(n);

        for (id, meta) in nodes.iter().enumerate() {
            node_index.insert(meta.fqdn.clone(), id as u32);
            if !meta.short_name.is_empty() {
                host_index.insert(meta.short_name.clone(), id as u32);
            }
            for ip in &meta.ips {
                ip_index.insert(ip.clone(), id as u32);
            }
        }

        // ── Degree count ────────────────────────────────────────────
        let mut degree = vec![0u32; n];
        for (src, dst, _) in &raw_edges {
            if (*src as usize) < n { degree[*src as usize] += 1; }
            if (*dst as usize) < n { degree[*dst as usize] += 1; }
        }

        // ── CSR offsets (exclusive prefix sum) ──────────────────────
        let mut offsets = vec![0u32; n + 1];
        for i in 0..n {
            offsets[i + 1] = offsets[i] + degree[i];
        }

        let total = offsets[n] as usize;
        let mut neighbors = vec![0u32; total];
        let mut edges_flat: Vec<EdgeMeta> = (0..total).map(|_| EdgeMeta::default()).collect();
        let mut cursor = offsets.clone();

        for (src, dst, meta) in raw_edges {
            let src = src as usize;
            let dst = dst as usize;
            if src < n {
                let pos = cursor[src] as usize;
                neighbors[pos] = dst as u32;
                edges_flat[pos] = meta.clone();
                cursor[src] += 1;
            }
            if dst < n {
                let pos = cursor[dst] as usize;
                neighbors[pos] = src as u32;
                edges_flat[pos] = meta;
                cursor[dst] += 1;
            }
        }

        let mut graph = Self {
            node_index, ip_index, host_index, nodes,
            offsets, neighbors, edges: edges_flat,
            landmark_embs: LandmarkEmbeddings::empty(),
            gnn_embs: None,
            version,
            inferred: false,
        };

        // Compute landmark embeddings immediately after CSR construction
        graph.landmark_embs = graph.compute_landmark_embeddings(64);
        graph
    }

    // ── Node lookup ───────────────────────────────────────────────────

    /// O(1) — look up a node by FQDN, short hostname, or IP address.
    pub fn find_node(&self, query: &str) -> Option<u32> {
        self.node_index.get(query)
            .or_else(|| self.host_index.get(query))
            .or_else(|| self.ip_index.get(query))
            .copied()
    }

    /// Get a node metadata by name or query string.
    pub fn get_node(&self, query: &str) -> Option<&NodeMeta> {
        let id = self.find_node(query)?;
        self.node(id)
    }

    /// Shortest path hop distance (calls hop_distance).
    pub fn shortest_path(&self, a: &str, b: &str) -> Option<u32> {
        if self.inferred {
            if a == b { return Some(0); }
            return Some(1);
        }
        let id_a = self.find_node(a)?;
        let id_b = self.find_node(b)?;
        self.hop_distance(id_a, id_b)
    }

    /// Return node metadata by ID.
    #[inline]
    pub fn node(&self, id: u32) -> Option<&NodeMeta> {
        self.nodes.get(id as usize)
    }

    // ── CSR traversal ─────────────────────────────────────────────────

    /// O(1) — slice of all neighbor IDs for a node.
    #[inline]
    pub fn neighbors_of(&self, node_id: u32) -> &[u32] {
        let id = node_id as usize;
        if id + 1 >= self.offsets.len() { return &[]; }
        let start = self.offsets[id] as usize;
        let end   = self.offsets[id + 1] as usize;
        &self.neighbors[start..end]
    }

    /// O(1) — slice of edge metadata parallel to `neighbors_of(node_id)`.
    #[inline]
    pub fn edges_of(&self, node_id: u32) -> &[EdgeMeta] {
        let id = node_id as usize;
        if id + 1 >= self.offsets.len() { return &[]; }
        let start = self.offsets[id] as usize;
        let end   = self.offsets[id + 1] as usize;
        &self.edges[start..end]
    }

    // ── BFS operations ────────────────────────────────────────────────

    /// O(N+E) — BFS hop distance between two node IDs. Returns None if unreachable.
    pub fn hop_distance(&self, a: u32, b: u32) -> Option<u32> {
        if self.inferred {
            if a == b { return Some(0); }
            return Some(1);
        }
        if a == b { return Some(0); }
        let n = self.nodes.len();
        let mut visited = vec![u32::MAX; n];
        let mut queue = VecDeque::new();
        visited[a as usize] = 0;
        queue.push_back(a);
        while let Some(curr) = queue.pop_front() {
            let dist = visited[curr as usize];
            for &nb in self.neighbors_of(curr) {
                let nb_idx = nb as usize;
                if nb_idx < n && visited[nb_idx] == u32::MAX {
                    visited[nb_idx] = dist + 1;
                    if nb == b { return Some(dist + 1); }
                    queue.push_back(nb);
                }
            }
        }
        None
    }

    /// O(N+E) — minimum hop distance between any host in set A and any host in set B.
    pub fn min_hop_distance_sets(
        &self,
        hosts_a: &[String],
        hosts_b: &[String],
        max_hops: u32,
    ) -> Option<u32> {
        if self.inferred {
            for ha in hosts_a {
                if hosts_b.contains(ha) { return Some(0); }
            }
            if !hosts_a.is_empty() && !hosts_b.is_empty() {
                return Some(1);
            }
            return None;
        }
        // O(1) same-host check
        for ha in hosts_a {
            if hosts_b.contains(ha) { return Some(0); }
        }
        let mut best: Option<u32> = None;
        for ha in hosts_a {
            let Some(start) = self.find_node(ha) else { continue };
            let n = self.nodes.len();
            let mut visited = vec![u32::MAX; n];
            let mut queue = VecDeque::new();
            visited[start as usize] = 0;
            queue.push_back(start);
            'bfs: while let Some(curr) = queue.pop_front() {
                let dist = visited[curr as usize];
                if dist >= max_hops { continue; }
                for &nb in self.neighbors_of(curr) {
                    let nb_idx = nb as usize;
                    if nb_idx >= n || visited[nb_idx] != u32::MAX { continue; }
                    visited[nb_idx] = dist + 1;
                    // Check if this neighbor is in hosts_b
                    if let Some(meta) = self.nodes.get(nb_idx) {
                        if hosts_b.contains(&meta.fqdn) || hosts_b.contains(&meta.short_name) {
                            let d = best.map_or(dist + 1, |b: u32| b.min(dist + 1));
                            best = Some(d);
                            break 'bfs;
                        }
                    }
                    queue.push_back(nb);
                }
            }
        }
        best
    }

    /// O(N+E) — all nodes within max_hops of a given node.
    pub fn blast_radius(&self, node_id: u32, max_hops: u32) -> Vec<(u32, u32)> {
        let n = self.nodes.len();
        let mut visited = vec![u32::MAX; n];
        let mut result = Vec::new();
        let mut queue = VecDeque::new();
        visited[node_id as usize] = 0;
        queue.push_back(node_id);
        while let Some(curr) = queue.pop_front() {
            let dist = visited[curr as usize];
            if curr != node_id { result.push((curr, dist)); }
            if dist >= max_hops { continue; }
            for &nb in self.neighbors_of(curr) {
                let nb_idx = nb as usize;
                if nb_idx < n && visited[nb_idx] == u32::MAX {
                    visited[nb_idx] = dist + 1;
                    queue.push_back(nb);
                }
            }
        }
        result
    }

    // ── K-Landmark BFS Embeddings ─────────────────────────────────────
    //
    // Replaces compute_structural_embeddings() O(N³) in graph_embed.rs.
    // Complexity: O(K × (N + E)) — 1000× faster, 80× less memory.

    /// Select K landmark nodes: highest-degree node per site, up to K total.
    fn select_landmarks(&self, k: usize) -> Vec<u32> {
        // Pick highest-degree node per site
        let mut by_site: AHashMap<&str, (u32, usize)> = AHashMap::new();
        for (id, meta) in self.nodes.iter().enumerate() {
            let degree = self.neighbors_of(id as u32).len();
            let entry = by_site.entry(meta.site.as_str()).or_insert((id as u32, 0));
            if degree > entry.1 { *entry = (id as u32, degree); }
        }
        // Also include highest-degree BBRs and DCARs (cross-site backbone)
        let mut global_top: Vec<(usize, u32)> = self.nodes.iter().enumerate()
            .filter(|(_, m)| m.is_core)
            .map(|(id, _)| (self.neighbors_of(id as u32).len(), id as u32))
            .collect();
        global_top.sort_unstable_by(|a, b| b.0.cmp(&a.0));

        let mut landmarks: Vec<u32> = by_site.values().map(|(id, _)| *id).collect();
        for (_, id) in global_top.iter().take(k / 4) {
            if !landmarks.contains(id) { landmarks.push(*id); }
        }
        landmarks.sort_unstable();
        landmarks.truncate(k);
        landmarks
    }

    /// Compute K-Landmark BFS embeddings. Runs K BFS passes total — O(K×(N+E)).
    pub fn compute_landmark_embeddings(&self, k: usize) -> LandmarkEmbeddings {
        let n = self.nodes.len();
        if n == 0 { return LandmarkEmbeddings::empty(); }

        let landmarks = self.select_landmarks(k);
        let actual_k = landmarks.len();
        if actual_k == 0 { return LandmarkEmbeddings::empty(); }

        // Initialize with large penalty (unreachable)
        let mut embeddings: Vec<Vec<f32>> = vec![vec![10.0f32; actual_k]; n];

        for (lm_idx, &lm_node) in landmarks.iter().enumerate() {
            // BFS from this landmark — O(N + E)
            let mut dist = vec![u32::MAX; n];
            let mut queue = VecDeque::new();
            dist[lm_node as usize] = 0;
            queue.push_back(lm_node);
            while let Some(curr) = queue.pop_front() {
                let d = dist[curr as usize];
                embeddings[curr as usize][lm_idx] = d as f32;
                for &nb in self.neighbors_of(curr) {
                    let nb_idx = nb as usize;
                    if nb_idx < n && dist[nb_idx] == u32::MAX {
                        dist[nb_idx] = d + 1;
                        queue.push_back(nb);
                    }
                }
            }
        }

        // L2-normalize each embedding vector (so dot product = cosine)
        for emb in embeddings.iter_mut() {
            let norm: f32 = emb.iter().map(|x| x * x).sum::<f32>().sqrt();
            if norm > 1e-8 { emb.iter_mut().for_each(|x| *x /= norm); }
        }

        LandmarkEmbeddings { landmark_ids: landmarks, embeddings, k: actual_k }
    }

    // ── Structural similarity ─────────────────────────────────────────

    /// Best-available structural similarity between two host name sets.
    /// Uses GNN embeddings if loaded, falls back to landmark cosine.
    pub fn structural_similarity(&self, hosts_a: &[String], hosts_b: &[String]) -> f32 {
        if self.inferred {
            for ha in hosts_a {
                if hosts_b.contains(ha) { return 1.0; }
            }
            return 0.0;
        }
        let id_a = hosts_a.iter().find_map(|h| self.find_node(h));
        let id_b = hosts_b.iter().find_map(|h| self.find_node(h));
        match (id_a, id_b) {
            (Some(a), Some(b)) => {
                if let Some(gnn) = &self.gnn_embs {
                    gnn.cosine(a, b)
                } else if self.landmark_embs.k > 0 {
                    self.landmark_embs.cosine(a, b)
                } else {
                    0.0
                }
            }
            _ => 0.0,
        }
    }

    // ── Legacy adapter ────────────────────────────────────────────────

    /// Emit a legacy `AHashMap<String, TopologyNode>` for backward-compat
    /// callers that still use `build_undirected_topo()` / `min_hop_distance()`.
    pub fn to_legacy_map(&self) -> AHashMap<String, TopologyNode> {
        let mut out = AHashMap::with_capacity(self.nodes.len());
        for (id, meta) in self.nodes.iter().enumerate() {
            let neighbor_fqdns: Vec<String> = self.neighbors_of(id as u32)
                .iter()
                .filter_map(|&nb| self.nodes.get(nb as usize).map(|m| m.fqdn.clone()))
                .collect();
            out.insert(meta.fqdn.clone(), meta.to_topology_node(&neighbor_fqdns));
        }
        out
    }

    /// Build a `TopologyGraph` from a legacy `AHashMap<String, TopologyNode>`.
    /// Used when falling back to YAML loading.
    pub fn from_legacy_map(map: &AHashMap<String, TopologyNode>) -> Self {
        let mut nodes: Vec<NodeMeta> = Vec::with_capacity(map.len());
        let mut node_id_map: AHashMap<String, u32> = AHashMap::with_capacity(map.len());

        // Pass 1: register all nodes
        for (fqdn, tnode) in map.iter() {
            let id = nodes.len() as u32;
            node_id_map.insert(fqdn.clone(), id);
            let short_name = fqdn.split('.').next().unwrap_or(fqdn).to_string();
            let site = fqdn.split('.').nth(1).unwrap_or("").to_string();
            let region = site.get(..3).unwrap_or("").to_string();
            nodes.push(NodeMeta {
                fqdn: fqdn.clone(),
                short_name,
                // Open core does not classify hosts; the hydrator sets this.
                device_type: String::new(),
                is_core: false,
                site,
                region,
                ips: Vec::new(),
                smac_cluster: None,
                satellite_id: None,
                core_node: None,
                as_number: None,
                zone: tnode.zone.clone(),
            });
        }

        // Pass 2: build edges from neighbor lists
        let mut raw_edges: Vec<(u32, u32, EdgeMeta)> = Vec::new();
        for (fqdn, tnode) in map.iter() {
            let Some(&src_id) = node_id_map.get(fqdn) else { continue };
            for neighbor in &tnode.neighbors {
                if let Some(&dst_id) = node_id_map.get(neighbor) {
                    if src_id < dst_id { // deduplicate undirected edges
                        raw_edges.push((src_id, dst_id, EdgeMeta {
                            edge_type: EdgeType::VirtualLink,
                            ..Default::default()
                        }));
                    }
                }
            }
        }

        let version = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        Self::build(nodes, raw_edges, version)
    }

    /// Number of nodes in the graph.
    pub fn node_count(&self) -> usize { self.nodes.len() }

    /// Number of undirected edges (CSR stores each edge twice).
    pub fn edge_count(&self) -> usize { self.neighbors.len() / 2 }
}

// ══════════════════════════════════════════════════════════════════════
// GCS Topology Loading
// ══════════════════════════════════════════════════════════════════════

/// Fetch the legacy YAML topology from GCS (backward compat).
pub async fn fetch_topology_from_gcs(bucket: &str, path: &str) -> Result<AHashMap<String, TopologyNode>> {
    let auth = gcp_auth::provider().await.context("Failed to load GCP TokenProvider for topology fetch")?;
    let token = auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await?;

    let url = format!(
        "https://storage.googleapis.com/download/storage/v1/b/{}/o/{}?alt=media",
        urlencoding::encode(bucket),
        urlencoding::encode(path)
    );

    let client = Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;

    let res = client.get(&url)
        .bearer_auth(token.as_str())
        .send()
        .await
        .context("Failed to send request to GCS for topology.yaml")?;

    if !res.status().is_success() {
        let status = res.status();
        let body = res.text().await.unwrap_or_default();
        if status.as_u16() == 404 {
            warn!("Topology file not found in GCS: gs://{}/{}", bucket, path);
            return Ok(AHashMap::new());
        }
        anyhow::bail!("GCS API error {}: {}", status, body);
    }

    let yaml_str = res.text().await?;
    let parsed: TopologyDocument = serde_yaml::from_str(&yaml_str)
        .context("Failed to parse topology YAML")?;

    let mut amap = AHashMap::new();
    for (k, v) in parsed.nodes {
        amap.insert(k, v);
    }

    let bridges = detect_bridge_edges(&amap);
    let zones: std::collections::HashSet<&str> = amap.values()
        .filter_map(|n| n.zone.as_deref())
        .collect();

    info!(
        "Loaded topology: {} nodes, {} zones ({:?}), {} bridge edges",
        amap.len(), zones.len(), zones, bridges.len()
    );

    Ok(amap)
}

/// Fetch YAML topology and wrap in a `TopologyGraph`.
/// Used as the YAML fallback when BQ hydration and Arrow IPC are unavailable.
pub async fn fetch_topology_graph_from_gcs_yaml(
    bucket: &str,
    path: &str,
) -> Result<TopologyGraph> {
    let legacy = fetch_topology_from_gcs(bucket, path).await?;
    if legacy.is_empty() {
        return Ok(TopologyGraph::empty());
    }
    let graph = TopologyGraph::from_legacy_map(&legacy);
    info!(
        "TopologyGraph from YAML: {} nodes, {} edges, {} landmarks",
        graph.node_count(), graph.edge_count(), graph.landmark_embs.k
    );
    Ok(graph)
}

// ══════════════════════════════════════════════════════════════════════
// Tests
// ══════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn make_node(fqdn: &str, site: &str) -> NodeMeta {
        NodeMeta {
            fqdn: fqdn.to_string(),
            short_name: fqdn.split('.').next().unwrap_or(fqdn).to_string(),
            device_type: String::new(),
            is_core: false,
            site: site.to_string(),
            region: site.get(..3).unwrap_or("").to_string(),
            ips: Vec::new(),
            smac_cluster: None,
            satellite_id: None,
            core_node: None,
            as_number: None,
            zone: None,
        }
    }

    #[test]
    fn test_csr_build_and_bfs() {
        // Two nodes sit at POP site "naw03", so build() injects one shared
        // VirtualNode-naw03 anchor → 5 nodes total. The FQDNs carry the site
        // token so extract_virtual_site_pop() can recognize the POP.
        let nodes = vec![
            make_node("mac-ctrl-01.naw03.example.com", "naw03"),
            make_node("aggr-02.den01.example.com", "den01"),
            make_node("aggr-03.rks01.example.com", "rks01"),
            make_node("router-01.naw03.example.com", "naw03"),
        ];
        let edges = vec![
            (0u32, 1u32, EdgeMeta { edge_type: EdgeType::VirtualLink, ..Default::default() }),
            (1u32, 2u32, EdgeMeta { edge_type: EdgeType::CarrierCircuit, circuit_id: Some("443439181".into()), carrier: Some("LUMEN".into()), ..Default::default() }),
            (1u32, 3u32, EdgeMeta { edge_type: EdgeType::Bgp, ..Default::default() }),
        ];
        let graph = TopologyGraph::build(nodes, edges, 0);
        assert_eq!(graph.node_count(), 5); // 4 real + 1 injected VirtualNode-naw03
        assert_eq!(graph.hop_distance(0, 2), Some(2)); // node0 → node1 → node2
        assert_eq!(graph.hop_distance(0, 3), Some(2)); // node0 → node1 → node3
        assert_eq!(graph.hop_distance(0, 0), Some(0));
        assert_eq!(graph.hop_distance(2, 3), Some(2)); // node2 → node1 → node3
    }

    #[test]
    fn test_landmark_embeddings_computed() {
        // Node 0 sits at POP site "naw03" → build() injects one VirtualNode-naw03
        // anchor, so the 3 real nodes become 4 embedded nodes.
        let nodes = vec![
            make_node("mac-ctrl-01.naw03.example.com", "naw03"),
            make_node("aggr-02.den01.example.com", "den01"),
            make_node("aggr-03.rks01.example.com", "rks01"),
        ];
        let edges = vec![
            (0u32, 1u32, EdgeMeta::default()),
            (1u32, 2u32, EdgeMeta::default()),
        ];
        let graph = TopologyGraph::build(nodes, edges, 0);
        assert_eq!(graph.landmark_embs.embeddings.len(), 4); // 3 real + 1 injected VirtualNode
        // Adjacent nodes should have higher cosine than non-adjacent
        let cos_01 = graph.landmark_embs.cosine(0, 1);
        let cos_02 = graph.landmark_embs.cosine(0, 2);
        assert!(cos_01 > cos_02, "adjacent nodes should be more similar: {} vs {}", cos_01, cos_02);
    }

    #[test]
    fn test_find_node_multi_key() {
        let mut node = make_node("aggr-02.site-01.example.com", "den01");
        node.ips = vec!["10.1.2.3".to_string()];
        node.short_name = "inar02-gprod.den01".to_string();
        let graph = TopologyGraph::build(vec![node], vec![], 0);
        assert_eq!(graph.find_node("aggr-02.site-01.example.com"), Some(0));
        assert_eq!(graph.find_node("inar02-gprod.den01"), Some(0));
        assert_eq!(graph.find_node("10.1.2.3"), Some(0));
        assert_eq!(graph.find_node("unknown"), None);
    }


    #[test]
    fn test_legacy_roundtrip() {
        let mut legacy: AHashMap<String, TopologyNode> = AHashMap::new();
        legacy.insert("host-a".into(), TopologyNode {
            domain: DomainType::Network, layer: LayerType::DataPlane,
            neighbors: vec!["host-b".into()], zone: None, region: None,
        });
        legacy.insert("host-b".into(), TopologyNode {
            domain: DomainType::Network, layer: LayerType::DataPlane,
            neighbors: vec!["host-a".into()], zone: None, region: None,
        });
        let graph = TopologyGraph::from_legacy_map(&legacy);
        assert_eq!(graph.node_count(), 2);
        assert_eq!(graph.hop_distance(0, 1).or(graph.hop_distance(1, 0)), Some(1));
    }

    fn topo_node(domain: DomainType, zone: &str, neighbors: Vec<&str>) -> TopologyNode {
        TopologyNode {
            domain, layer: LayerType::DataPlane,
            neighbors: neighbors.into_iter().map(String::from).collect(),
            zone: Some(zone.to_string()), region: None,
        }
    }

    #[test]
    fn test_zone_annotation_parsed() {
        let yaml = r#"
nodes:
  core-router-01:
    type: Network
    layer: DataPlane
    zone: CN-1
    neighbors: [ingress-router-01]
  ingress-router-01:
    type: Network
    zone: CN-1
    neighbors: [core-router-01]
"#;
        let doc: TopologyDocument = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(doc.nodes["core-router-01"].zone.as_deref(), Some("CN-1"));
        assert_eq!(doc.nodes["ingress-router-01"].zone.as_deref(), Some("CN-1"));
    }

    #[test]
    fn test_bridge_detection_interconnect() {
        let mut t = AHashMap::new();
        t.insert("interconnect-gw-01".into(), topo_node(DomainType::Network, "CN-1", vec!["interconnect-gw-02"]));
        t.insert("interconnect-gw-02".into(), topo_node(DomainType::Network, "PPN-1", vec!["interconnect-gw-01"]));
        let bridges = detect_bridge_edges(&t);
        assert_eq!(bridges.len(), 2);
        assert!(bridges.iter().any(|b| b.node_a == "interconnect-gw-01" && b.zone_b == "PPN-1"));
    }

    #[test]
    fn test_geographic_fallback_and_virtual_sites() {
        let nodes = vec![
            make_node("node-a01.nac.example", "nac"),
            make_node("node-b01.naw03.example", "naw03"),
            make_node("node-c02.nae11.example", "nae11"),
        ];

        let graph = TopologyGraph::build(nodes, vec![], 0);

        // Assert VirtualNodes are created and accessible
        assert!(graph.get_node("VirtualNode-nae11").is_some());
        assert_eq!(graph.get_node("VirtualNode-nae11").unwrap().device_type, VIRTUAL_SITE_ROLE);

        assert!(graph.get_node("VirtualNode-nac").is_some());
        assert_eq!(graph.get_node("VirtualNode-nac").unwrap().device_type, VIRTUAL_SITE_ROLE);

        assert!(graph.get_node("VirtualNode-naw03").is_some());
        assert_eq!(graph.get_node("VirtualNode-naw03").unwrap().device_type, VIRTUAL_SITE_ROLE);

        // Assert shortest path to the virtual site evaluates to exactly 1 hop
        assert_eq!(graph.shortest_path("node-a01.nac.example", "VirtualNode-nac"), Some(1));
        assert_eq!(graph.shortest_path("node-b01.naw03.example", "VirtualNode-naw03"), Some(1));
        assert_eq!(graph.shortest_path("node-c02.nae11.example", "VirtualNode-nae11"), Some(1));
    }

    #[test]
    fn test_inferred_topology_mode() {
        let graph = TopologyGraph::inferred();
        assert!(graph.inferred);
        assert_eq!(graph.shortest_path("host-a", "host-a"), Some(0));
        assert_eq!(graph.shortest_path("host-a", "host-b"), Some(1));
        assert_eq!(graph.hop_distance(0, 0), Some(0));
        assert_eq!(graph.hop_distance(0, 1), Some(1));

        let set_a = vec!["host-a".to_string()];
        let set_b = vec!["host-b".to_string()];
        assert_eq!(graph.min_hop_distance_sets(&set_a, &set_a, 6), Some(0));
        assert_eq!(graph.min_hop_distance_sets(&set_a, &set_b, 6), Some(1));
        assert_eq!(graph.structural_similarity(&set_a, &set_a), 1.0);
        assert_eq!(graph.structural_similarity(&set_a, &set_b), 0.0);
    }
}
