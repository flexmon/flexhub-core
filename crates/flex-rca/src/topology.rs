use anyhow::{Context, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use ahash::AHashMap;
use tracing::{info, warn};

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
    /// Zone ownership (e.g. "CN-1", "PPN-1", "shared").
    /// Edges between nodes with different zones are inter-zone bridge edges.
    #[serde(default)]
    pub zone: Option<String>,
    /// Geographic region (e.g. "North America", "APAC") for regional RCA segregation
    #[serde(default)]
    pub region: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopologyDocument {
    pub nodes: HashMap<String, TopologyNode>,
}

/// An edge that crosses zone boundaries in the topology graph.
#[derive(Debug, Clone)]
pub struct BridgeEdge {
    pub node_a: String,
    pub zone_a: String,
    pub node_b: String,
    pub zone_b: String,
}

/// Detect all inter-zone bridge edges in the topology graph.
/// A bridge edge exists when two connected nodes have different `zone` values.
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

/// Fetches the topology YAML from a GCS bucket and parses it into a CMDB structure.
/// Returns a map of `host -> TopologyNode`.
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
    
    // Log zone-aware topology stats
    let bridges = detect_bridge_edges(&amap);
    let zones: std::collections::HashSet<&str> = amap.values()
        .filter_map(|n| n.zone.as_deref())
        .collect();
    
    info!(
        "Loaded topology: {} nodes, {} zones ({:?}), {} bridge edges",
        amap.len(), zones.len(), zones, bridges.len()
    );
    for bridge in &bridges {
        info!(
            "  Bridge: {} ({}) ↔ {} ({})",
            bridge.node_a, bridge.zone_a, bridge.node_b, bridge.zone_b
        );
    }
    
    Ok(amap)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topo_node(domain: DomainType, zone: &str, neighbors: Vec<&str>) -> TopologyNode {
        TopologyNode {
            domain,
            layer: LayerType::DataPlane,
            neighbors: neighbors.into_iter().map(String::from).collect(),
            zone: Some(zone.to_string()),
            region: None,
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
    fn test_backward_compat_no_zone() {
        let yaml = r#"
nodes:
  core-router-01:
    type: Network
    neighbors: [ingress-router-01]
  ingress-router-01:
    type: Network
    neighbors: [core-router-01]
"#;
        let doc: TopologyDocument = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(doc.nodes["core-router-01"].zone, None);
    }

    #[test]
    fn test_bridge_detection_interconnect() {
        let mut t = AHashMap::new();
        t.insert("interconnect-gw-01".into(), topo_node(DomainType::Network, "CN-1", vec!["interconnect-gw-02"]));
        t.insert("interconnect-gw-02".into(), topo_node(DomainType::Network, "PPN-1", vec!["interconnect-gw-01"]));

        let bridges = detect_bridge_edges(&t);
        assert_eq!(bridges.len(), 2); // bidirectional
        assert!(bridges.iter().any(|b| b.node_a == "interconnect-gw-01" && b.zone_b == "PPN-1"));
    }

    #[test]
    fn test_bridge_detection_shared_db() {
        let mut t = AHashMap::new();
        t.insert("shared-db-cluster".into(), topo_node(DomainType::Application, "shared", vec!["inventory-api-01", "inventory-api-02"]));
        t.insert("inventory-api-01".into(), topo_node(DomainType::Application, "CN-1", vec!["shared-db-cluster"]));
        t.insert("inventory-api-02".into(), topo_node(DomainType::Application, "PPN-1", vec!["shared-db-cluster"]));

        let bridges = detect_bridge_edges(&t);
        // shared-db → inv-01 (shared→CN-1), shared-db → inv-02 (shared→PPN-1)
        // inv-01 → shared-db (CN-1→shared), inv-02 → shared-db (PPN-1→shared)
        assert_eq!(bridges.len(), 4);
    }

    #[test]
    fn test_no_bridge_within_zone() {
        let mut t = AHashMap::new();
        t.insert("auth-service-02".into(), topo_node(DomainType::Application, "PPN-1", vec!["redis-cluster-02"]));
        t.insert("redis-cluster-02".into(), topo_node(DomainType::Application, "PPN-1", vec!["auth-service-02"]));

        let bridges = detect_bridge_edges(&t);
        assert!(bridges.is_empty());
    }

    #[test]
    fn test_unknown_zone_no_bridge() {
        // Nodes without zones should not generate bridge edges
        let mut t = AHashMap::new();
        t.insert("host-a".into(), TopologyNode {
            domain: DomainType::Application, layer: LayerType::DataPlane,
            neighbors: vec!["host-b".into()], zone: None, region: None,
        });
        t.insert("host-b".into(), topo_node(DomainType::Application, "CN-1", vec!["host-a"]));

        let bridges = detect_bridge_edges(&t);
        assert!(bridges.is_empty()); // "unknown" zones don't create bridges
    }
}
