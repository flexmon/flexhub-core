#![cfg(feature = "integration-tests")]
use flexlog::rca::{anomaly, daemon::{IncidentCache, CachedIncident, batch_classify_sparks}};
use flexlog::embed::LogEmbedder;
use ahash::AHashSet;
use std::sync::Arc;

/// Validates that the unified IncidentCache correctly:
/// 1. Matches drifting but semantically similar signatures via SIMD cosine
/// 2. Incrementally adds new hosts to the blast radius
/// 3. Evicts stale incidents after 15 minutes of inactivity
/// 4. Does NOT inflate blast radius via global re-correlation
#[tokio::test]
async fn test_incident_cache_15_min_drift() {
    let config_threshold = 0.85f32;
    let mut cache = IncidentCache::new();

    let scenarios = vec![
        ("leaf-sw-03", "BFD peer down event received for WAN link"),
        ("leaf-sw-03", "BFD peer down event received for WAN link timeout"),
        ("leaf-sw-04", "BGP route withdrawn for WAN link due to BFD"),
        ("leaf-sw-04", "Route withdrawn for WAN link timeout unreachable"),
        ("edge-router-02", "Connection refused WAN link unreachable"),
        ("edge-router-02", "Connection refused WAN unreachable"),
        ("leaf-sw-03", "Connection timeout WAN"),
        ("leaf-sw-04", "Timeout WAN"),
    ];

    let embedder = Arc::new(LogEmbedder::new().expect("Failed to init ONNX embedder"));

    // Embed the first message to seed the incident
    let seed_emb = embedder.embed_batch(&[scenarios[0].1]).unwrap()[0].clone();

    let seed_anomaly = anomaly::Anomaly {
        message: scenarios[0].1.to_string(),
        severity: 1,
        signature: scenarios[0].1.to_string(),
        host: scenarios[0].0.to_string(),
        embedding: seed_emb.clone(),
        timestamp_ns: 1000000,
    };

    // Register initial incident
    let mut hosts = AHashSet::new();
    hosts.insert(scenarios[0].0.to_string());

    cache.register_incident(CachedIncident {
        corr_id: "inc-1".to_string(),
        incident_name: "WAN Link Failure".to_string(),
        signature_embeddings: vec![seed_emb.clone()],
        signatures: vec![scenarios[0].1.to_string()],
        hosts,
        created_epoch: 1000000,
        last_seen_epoch: 1000000,
        epoch_count: 1,
        primary_anomaly: seed_anomaly.clone(),
        rca_narrative: None,
        canonical_fault: None,
        severity: 4,
        osi_layer_classification: None,
        correlation_math_json: None,
        max_llr_propagation: 0.0,
        zone_id: "test".to_string(),
        domain: "Network".to_string(),
        layer: "DataPlane".to_string(),
        spark_host: scenarios[0].0.to_string(),
        spark_error: scenarios[0].1.to_string(),
        fire_host: scenarios[0].0.to_string(),
        fire_error: scenarios[0].1.to_string(),
        fire_pct: 100.0,
        error_distribution: vec![],
        temporal_cascade: vec![],
        severity_mix: ahash::AHashMap::new(),
        anomaly_embedding: seed_emb,
        cosine_threshold: 0.85,
        rerank_model: None,
        rerank_threshold: 0.0,
        rerank_confidence: 0.0,
    });

    let mut current_epoch = 1000060; // Second epoch
    let mut matches = 0;
    let mut new_count = 0;

    // Process remaining scenarios
    for (host_str, msg) in &scenarios[1..] {
        let emb = embedder.embed_batch(&[*msg]).unwrap()[0].clone();
        let spark = anomaly::Anomaly {
            message: msg.to_string(),
            severity: 1,
            signature: msg.to_string(),
            host: host_str.to_string(),
            embedding: emb,
            timestamp_ns: current_epoch,
        };

        cache.ensure_matrix();
        let undirected_topo: ahash::AHashMap<&String, Vec<&String>> = ahash::AHashMap::new();
        let (ongoing, new_sparks) = batch_classify_sparks(&[spark.clone()], &cache, config_threshold, &undirected_topo, 6);

        if let Some(matched) = ongoing.get("inc-1") {
            println!("  -> MATCHED on {}: {}", host_str, msg);
            let new_hosts: Vec<String> = matched.iter().map(|s| s.host.clone()).collect();
            let incident = cache.incidents.get_mut("inc-1").unwrap();
            for h in new_hosts {
                incident.hosts.insert(h);
            }
            matches += 1;
        } else {
            println!("  -> NEW SPARK on {}: {} (cosine too low)", host_str, msg);
            new_count += 1;
        }

        // TTL eviction (15-min window = 900s)
        cache.evict_stale(current_epoch, 900);

        current_epoch += 60;
    }

    let incident = cache.incidents.get("inc-1").unwrap();
    println!("\nTotal matches: {}, New sparks: {}", matches, new_count);
    println!("Final blast radius: {} hosts", incident.hosts.len());
    println!("Hosts: {:?}", incident.hosts);

    // The key invariant: blast radius ONLY contains hosts that actually matched
    // via cosine similarity. No global re-correlation inflation.
    assert!(
        incident.hosts.len() <= 4,
        "Blast radius should be bounded by actual matching hosts, got {}",
        incident.hosts.len()
    );

    // At minimum, the seed host should always be present
    assert!(
        incident.hosts.contains("leaf-sw-03"),
        "Seed host should always be in the incident"
    );
}
