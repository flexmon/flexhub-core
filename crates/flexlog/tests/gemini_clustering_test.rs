#![cfg(feature = "integration-tests")]
use flexlog::rca::gemini::{VertexGeminiEngine, GeminiConfig, IncidentCluster};
use flexlog::rca::gemini::NarrativeEngine;

#[tokio::test]
#[ignore]
async fn test_gemini_noise_isolation() {
    // 1. Initialize Vertex AI Engine
    let config = GeminiConfig {
        enabled: true,
        project_id: "test-project".to_string(),
        location: "us-central1".to_string(),
        model: "gemini-2.5-flash".to_string(),
    };
    
    let engine = VertexGeminiEngine::new(config).await.expect("Failed to create VertexGeminiEngine");

    // 2. Construct complex simulated payload
    let enriched_json_str = r#"{
      "active_errors": [
        {
          "signature_id": 0,
          "signature": "FATAL: Connection pool exhausted, maximum connections reached",
          "occurrences": 15,
          "hosts": ["shared-db-cluster"],
          "severity": 1
        },
        {
          "signature_id": 1,
          "signature": "ERROR: Database query timed out after 5000ms",
          "occurrences": 5,
          "hosts": ["ecommerce-api"],
          "severity": 2
        },
        {
          "signature_id": 2,
          "signature": "ERROR: Unable to update inventory, db connection refused",
          "occurrences": 8,
          "hosts": ["inventory-api"],
          "severity": 2
        },
        {
          "signature_id": 3,
          "signature": "CRITICAL: Transaction failed due to database unavailability",
          "occurrences": 4,
          "hosts": ["payment-processor"],
          "severity": 1
        },
        {
          "signature_id": 4,
          "signature": "FATAL: BGP route advertisement withdrawn",
          "occurrences": 2,
          "hosts": ["core-router-01"],
          "severity": 1
        },
        {
          "signature_id": 5,
          "signature": "CRITICAL: No route to host for downstream core",
          "occurrences": 3,
          "hosts": ["ingress-router-01"],
          "severity": 2
        },
        {
          "signature_id": 6,
          "signature": "ERROR: High packet loss on uplink port",
          "occurrences": 12,
          "hosts": ["switch-a"],
          "severity": 3
        },
        {
          "signature_id": 7,
          "signature": "CRITICAL: IPSec tunnel dropped due to missed keepalives",
          "occurrences": 5,
          "hosts": ["vpn-router-01"],
          "severity": 2
        },
        {
          "signature_id": 8,
          "signature": "ERROR exporting metrics to UAS: reading from stream failed: EOF",
          "occurrences": 1,
          "hosts": ["gke-metrics-agent-f77sc"],
          "severity": 3
        },
        {
          "signature_id": 9,
          "signature": "Error: stages[5].type: unknown variant 'melt'",
          "occurrences": 1,
          "hosts": ["flexstream-smts-stats"],
          "severity": 3
        }
      ],
      "topological_neighbors": {
        "ingress-router-01": ["core-router-01"],
        "core-router-01": ["ingress-router-01", "core-router-02", "switch-a"],
        "core-router-02": ["core-router-01", "switch-b"],
        "switch-a": ["core-router-01", "vpn-router-01"],
        "vpn-router-01": ["switch-a"],
        "switch-b": ["core-router-02", "vpn-router-02"],
        "vpn-router-02": ["switch-b"],
        "ecommerce-ui": ["ecommerce-api"],
        "ecommerce-api": ["ecommerce-ui", "shared-db-cluster"],
        "inventory-ui": ["inventory-api"],
        "inventory-api": ["inventory-ui", "shared-db-cluster"],
        "payment-processor": ["shared-db-cluster"],
        "shared-db-cluster": ["ecommerce-api", "inventory-api", "payment-processor"]
      }
    }"#;

    // 3. Call the Engine
    let clusters = engine.cluster_anomalies(enriched_json_str).await.expect("Failed to cluster anomalies");

    // 4. Assertions
    assert!(!clusters.is_empty(), "Clusters should not be empty");
    
    let mut found_db_cluster = false;
    let mut found_network_cluster = false;
    
    for cluster in &clusters {
        let sigs = &cluster.signature_ids;
        
        // Scenario A: DB Failure cascade
        if sigs.contains(&0) {
            found_db_cluster = true;
            assert!(sigs.contains(&1) && sigs.contains(&2) && sigs.contains(&3), "DB cluster failed to group all related app signatures (0, 1, 2, 3)");
            assert!(!sigs.contains(&4), "DB cluster incorrectly grouped with network issue!");
            assert!(!sigs.contains(&8), "DB cluster incorrectly grouped with metric noise!");
            assert!(!sigs.contains(&9), "DB cluster incorrectly grouped with flexstream config noise!");
        }
        
        // Scenario B: Network Routing cascade
        if sigs.contains(&4) {
            found_network_cluster = true;
            assert!(sigs.contains(&5) && sigs.contains(&6) && sigs.contains(&7), "Network cluster failed to group all related routing signatures (4, 5, 6, 7)");
            assert!(!sigs.contains(&0), "Network cluster incorrectly grouped with DB issue!");
            assert!(!sigs.contains(&8), "Network cluster incorrectly grouped with metric noise!");
            assert!(!sigs.contains(&9), "Network cluster incorrectly grouped with flexstream config noise!");
        }
        
        // Noise verification
        if sigs.contains(&8) {
            assert!(!sigs.contains(&0) && !sigs.contains(&4), "Metric noise incorrectly joined a major cluster!");
        }
    }

    assert!(found_db_cluster, "Failed to identify Database cascade cluster");
    assert!(found_network_cluster, "Failed to identify Network cascade cluster");
}

#[tokio::test]
#[ignore]
async fn test_gemini_network_cascade_transitive_grouping() {
    let config = GeminiConfig {
        enabled: true,
        project_id: "test-project".to_string(),
        location: "us-east4".to_string(),
        model: "gemini-2.5-flash".to_string(),
    };
    
    let engine = VertexGeminiEngine::new(config).await.expect("Failed to create VertexGeminiEngine");

    // Construct the payload simulating the user's exact issue!
    // edge-router-02, leaf-sw-04, leaf-sw-03
    let enriched_json_str = r#"{
      "active_errors": [
        {
          "signature_id": 0,
          "signature": "ERROR: ECMP group degraded, removing broken path",
          "occurrences": 28,
          "hosts": ["edge-router-02"],
          "severity": 2
        },
        {
          "signature_id": 1,
          "signature": "ERROR: Line protocol on interface TenGigE0/0/0 changed to down",
          "occurrences": 28,
          "hosts": ["leaf-sw-04"],
          "severity": 2
        },
        {
          "signature_id": 2,
          "signature": "CRITICAL: BFD peer down event received for WAN link",
          "occurrences": 25,
          "hosts": ["leaf-sw-03"],
          "severity": 1
        }
      ],
      "topological_neighbors": {
        "spine-sw-02": ["switch-b", "leaf-sw-03", "leaf-sw-04"],
        "leaf-sw-03": ["spine-sw-02"],
        "leaf-sw-04": ["spine-sw-02"],
        "switch-b": ["core-router-02", "edge-router-02", "spine-sw-02", "vpn-router-02"],
        "edge-router-02": ["switch-b"]
      }
    }"#;

    let clusters = engine.cluster_anomalies(enriched_json_str).await.expect("Failed to cluster anomalies");

    assert!(!clusters.is_empty(), "Clusters should not be empty");
    
    let mut found_network_cluster = false;
    
    for cluster in &clusters {
        let sigs = &cluster.signature_ids;
        if sigs.contains(&0) {
            found_network_cluster = true;
            assert!(sigs.contains(&1) && sigs.contains(&2), "Network cluster failed to group edge-router-02, leaf-sw-04, and leaf-sw-03 together despite sharing a transitive path!");
        }
    }

    assert!(found_network_cluster, "Failed to identify Network cascade cluster");
}
