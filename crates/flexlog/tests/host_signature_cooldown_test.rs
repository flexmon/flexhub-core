#![cfg(feature = "integration-tests")]
use flexlog::rca::{anomaly, daemon::{IncidentCache, CachedIncident, batch_classify_sparks}};
use ahash::{AHashMap, AHashSet};

#[test]
fn test_incident_cache_classify_sparks() {
    let mut cache = IncidentCache::new();

    let config_threshold = 0.85f32;

    // 1. First spark on host-A
    let anomaly1 = anomaly::Anomaly {
        signature: "Connection timeout on port 80".to_string(),
        host: "host-A".to_string(),
        message: "Connection timeout on port 80".to_string(),
        severity: 1,
        embedding: vec![1.0, 0.0, 0.0],
        timestamp_ns: 1000,
    };

    // Should not match empty cache
    cache.ensure_matrix();
    let host_a = "host-A".to_string();
    let host_b = "host-B".to_string();
    let mut undirected_topo: ahash::AHashMap<&String, Vec<&String>> = ahash::AHashMap::new();
    undirected_topo.insert(&host_a, vec![&host_b]);
    undirected_topo.insert(&host_b, vec![&host_a]);
    let (ongoing, new) = batch_classify_sparks(&[anomaly1.clone()], &cache, config_threshold, &undirected_topo, 6);
    assert!(ongoing.is_empty(), "Expected no ongoing matches for empty cache");
    assert_eq!(new.len(), 1, "All sparks should be new");

    // Register an incident with this signature
    let mut hosts = AHashSet::new();
    hosts.insert("host-A".to_string());

    cache.register_incident(CachedIncident {
        corr_id: "incident-1".to_string(),
        incident_name: "Connection timeout".to_string(),
        signature_embeddings: vec![vec![1.0, 0.0, 0.0]],
        signatures: vec!["Connection timeout on port 80".to_string()],
        hosts,
        created_epoch: 1000,
        last_seen_epoch: 1000,
        epoch_count: 1,
        primary_anomaly: anomaly1.clone(),
        rca_narrative: None,
        canonical_fault: None,
        severity: 4,
        osi_layer_classification: None,
        correlation_math_json: None,
        max_llr_propagation: 0.0,
        zone_id: "test-zone".to_string(),
        domain: "TestDomain".to_string(),
        layer: "DataPlane".to_string(),
        spark_host: "host-A".to_string(),
        spark_error: "Connection timeout on port 80".to_string(),
        fire_host: "host-A".to_string(),
        fire_error: "Connection timeout on port 80".to_string(),
        fire_pct: 100.0,
        error_distribution: vec![],
        temporal_cascade: vec![],
        severity_mix: ahash::AHashMap::new(),
        anomaly_embedding: vec![1.0, 0.0, 0.0],
        cosine_threshold: 0.85,
        rerank_model: None,
        rerank_threshold: 0.0,
        rerank_confidence: 0.0,
    });
    cache.ensure_matrix();

    // 2. Exact same spark on host-A — should match via string signature
    let (ongoing, new) = batch_classify_sparks(&[anomaly1.clone()], &cache, config_threshold, &undirected_topo, 6);
    assert_eq!(ongoing.len(), 1, "Expected 1 ongoing match");
    assert!(ongoing.contains_key("incident-1"), "Should match incident-1");
    assert!(new.is_empty(), "No new sparks expected");

    // 3. Different spark on host-A (orthogonal embedding) — should NOT match
    let anomaly2 = anomaly::Anomaly {
        signature: "Out of memory error in heap".to_string(),
        host: "host-A".to_string(),
        message: "Out of memory error in heap".to_string(),
        severity: 1,
        embedding: vec![0.0, 1.0, 0.0], // Orthogonal -> cosine sim = 0
        timestamp_ns: 2000,
    };

    let (ongoing, new) = batch_classify_sparks(&[anomaly2.clone()], &cache, config_threshold, &undirected_topo, 6);
    assert!(ongoing.is_empty(), "Expected no match for orthogonal signature");
    assert_eq!(new.len(), 1, "Unrelated error should be a new spark");

    // 4. Spark on host-B with SAME signature — should match (no host bypass needed, exact string match)
    let anomaly_b = anomaly::Anomaly {
        signature: "Connection timeout on port 80".to_string(),
        host: "host-B".to_string(),
        message: "Connection timeout on port 80".to_string(),
        severity: 1,
        embedding: vec![1.0, 0.0, 0.0],
        timestamp_ns: 3000,
    };

    let (ongoing, new) = batch_classify_sparks(&[anomaly_b.clone()], &cache, config_threshold, &undirected_topo, 6);
    assert_eq!(ongoing.len(), 1, "Same signature on different host SHOULD match (exact string match)");
    assert!(new.is_empty());

    // 5. Touch the incident to add host-B
    let incident = cache.incidents.get_mut("incident-1").unwrap();
    incident.hosts.insert("host-B".to_string());
    let incident = cache.incidents.get("incident-1").unwrap();
    assert_eq!(incident.hosts.len(), 2, "Should have 2 hosts now");
    assert!(incident.hosts.contains("host-A"));
    assert!(incident.hosts.contains("host-B"));
}

#[test]
fn test_incident_cache_eviction() {
    let mut cache = IncidentCache::new();

    let anomaly1 = anomaly::Anomaly {
        signature: "test".to_string(),
        host: "host-A".to_string(),
        message: "test error".to_string(),
        severity: 1,
        embedding: vec![1.0, 0.0, 0.0],
        timestamp_ns: 1000,
    };

    let mut hosts = AHashSet::new();
    hosts.insert("host-A".to_string());

    cache.register_incident(CachedIncident {
        corr_id: "old-incident".to_string(),
        incident_name: "Old incident".to_string(),
        signature_embeddings: vec![vec![1.0, 0.0, 0.0]],
        signatures: vec!["test".to_string()],
        hosts,
        created_epoch: 1000,
        last_seen_epoch: 1000,
        epoch_count: 1,
        primary_anomaly: anomaly1,
        rca_narrative: None,
        canonical_fault: None,
        severity: 4,
        osi_layer_classification: None,
        correlation_math_json: None,
        max_llr_propagation: 0.0,
        zone_id: "test".to_string(),
        domain: "Test".to_string(),
        layer: "Test".to_string(),
        spark_host: "host-A".to_string(),
        spark_error: "test".to_string(),
        fire_host: "host-A".to_string(),
        fire_error: "test".to_string(),
        fire_pct: 100.0,
        error_distribution: vec![],
        temporal_cascade: vec![],
        severity_mix: ahash::AHashMap::new(),
        anomaly_embedding: vec![1.0, 0.0, 0.0],
        cosine_threshold: 0.85,
        rerank_model: None,
        rerank_threshold: 0.0,
        rerank_confidence: 0.0,
    });

    assert_eq!(cache.incidents.len(), 1);

    // Evict with TTL of 900 seconds (15 min), current epoch is 2000
    // Incident was last seen at 1000, so age = 1000 > 900 → evicted
    cache.evict_stale(2000, 900);
    assert_eq!(cache.incidents.len(), 0, "Stale incident should be evicted");
}
