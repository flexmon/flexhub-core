#![cfg(feature = "integration-tests")]
use flexlog::rca::gemini::{NarrativeEngine, VertexGeminiEngine};

#[tokio::test]
async fn test_react_loop_prometheus_verification() {
    let config = flexlog::rca::gemini::GeminiConfig::from_env();
    if !config.enabled || std::env::var("GEMINI_ENABLED").unwrap_or_default() != "true" {
        return;
    }
    
    let engine = VertexGeminiEngine::new(config).await.unwrap();

    let mock_json = r#"{
        "active_errors": [
            {
                "signature_id": 1,
                "signature": "ERROR: Product catalog load failed",
                "hosts": ["web-portal-02"],
                "occurrences": 5,
                "severity": 3
            },
            {
                "signature_id": 2,
                "signature": "CRITICAL: LACP bundle degraded to fw-ext-01",
                "hosts": ["switch-c"],
                "occurrences": 1,
                "severity": 2
            }
        ],
        "topological_neighbors": {
            "web-portal-02": ["api-gateway-02"],
            "switch-c": ["core-router-01", "fw-ext-01"]
        }
    }"#;

    // The ReAct loop should automatically trigger a tool call to query_prometheus
    // because CRITICAL HEURISTIC 3 says strictly isolate unless verified.
    let clusters = engine.cluster_anomalies(mock_json).await.unwrap();
    
    // Because the mocked prometheus returns a spike for web-portal-02, 
    // Gemini should verify the causality and merge them into one incident.
    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].signature_ids.len(), 2);
}
