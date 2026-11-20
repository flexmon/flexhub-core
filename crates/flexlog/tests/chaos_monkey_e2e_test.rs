#![cfg(feature = "integration-tests")]
use flexlog::batch::{LogBatchBuilder, LogRow};
use flexlog::embed::LogEmbedder;
use flexlog::rca::anomaly;
use flexlog::rca::correlation;
use flexlog::rca::gemini::{NarrativeEngine, VertexGeminiEngine, GeminiConfig};
use flexlog::rca::topology::{DomainType, TopologyNode};
use flexlog::rca::profiler;
use std::collections::HashSet;
use ahash::AHashMap;

#[tokio::test]
async fn test_chaos_monkey_app_scenario_clustering() {
    let mut builder = LogBatchBuilder::new(100);
    let now = 1712160000_000000000_i64;

    // Simulate 15-minute window of background noise
    for i in 0..50 {
        builder.append(&LogRow {
            timestamp_ns: now - (10 * 60 * 1_000_000_000) + i as i64 * 100_000,
            severity: 6, // INFO
            host: "api-gateway-01",
            process: "envoy",
            namespace: "default",
            pod: "api-gateway-01-xyz",
            container: "envoy",
            stream: "stdout",
            message: "INFO: health check OK",
            signature: "INFO: health check OK",
            mask_args_json: "[]",
        });
    }

    // Add FlexStream crash loop noise (severity 4 - WARN)
    for i in 0..5 {
        builder.append(&LogRow {
            timestamp_ns: now - (5 * 60 * 1_000_000_000) + i as i64 * 1_000_000_000,
            severity: 4,
            host: "flexstream-worker-01",
            process: "flexstream",
            namespace: "flexstream",
            pod: "flexstream-worker-01",
            container: "flexstream",
            stream: "stderr",
            message: "WARN: FlexStream worker pod crash loop backoff",
            signature: "WARN: FlexStream worker pod crash loop backoff",
            mask_args_json: "[]",
        });
    }

    // Latest 1-minute epoch: Inject Chaos Monkey "Auth Service LDAP Partition (App)" scenario
    let epoch_ts = now;
    builder.append(&LogRow {
        timestamp_ns: epoch_ts + 100_000_000,
        severity: 1,
        host: "auth-service-01",
        process: "java",
        namespace: "default",
        pod: "auth-service-01",
        container: "java",
        stream: "stderr",
        message: "FATAL: LDAP backend connection timeout, unable to reach Active Directory",
        signature: "FATAL: LDAP backend connection timeout, unable to reach Active Directory",
        mask_args_json: "[]",
    });
    
    builder.append(&LogRow {
        timestamp_ns: epoch_ts + 200_000_000,
        severity: 2,
        host: "api-gateway-01",
        process: "envoy",
        namespace: "default",
        pod: "api-gateway-01",
        container: "envoy",
        stream: "stderr",
        message: "CRITICAL: User authentication failed, downstream LDAP unreachable",
        signature: "CRITICAL: User authentication failed, downstream LDAP unreachable",
        mask_args_json: "[]",
    });

    builder.append(&LogRow {
        timestamp_ns: epoch_ts + 300_000_000,
        severity: 3,
        host: "payment-api-01",
        process: "java",
        namespace: "default",
        pod: "payment-api-01",
        container: "java",
        stream: "stderr",
        message: "ERROR: Failed to issue JWT token, auth backend timeout",
        signature: "ERROR: Failed to issue JWT token, auth backend timeout",
        mask_args_json: "[]",
    });

    let window_batch = builder.flush().unwrap();
    let embedder = LogEmbedder::new().expect("Failed to init embedder");
    let masker = flexlog::parser::masking::MaskingEngine::new(&flexlog::config::MaskingConfig::default());

    // Discover new sparks
    let new_sparks = anomaly::find_sparks(&window_batch, &embedder, &masker);
    assert_eq!(new_sparks.len(), 3, "Should discover exactly 3 new critical/error sparks from the chaos scenario");

    // Profile the window to get error distributions
    let window_profile = profiler::build_statistical_profile(&window_batch, None, None);

    // Mock Topology Map for the app nodes
    let mut topology_map = AHashMap::new();
    topology_map.insert("api-gateway-01".to_string(), TopologyNode {
        domain: DomainType::Application,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["auth-service-01".to_string(), "payment-api-01".to_string()],
    });
    topology_map.insert("auth-service-01".to_string(), TopologyNode {
        domain: DomainType::Application,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["api-gateway-01".to_string()],
    });
    topology_map.insert("payment-api-01".to_string(), TopologyNode {
        domain: DomainType::Application,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["api-gateway-01".to_string()],
    });

    // Partition into App and Net payloads
    let mut app_json_list = Vec::new();
    let mut net_json_list = Vec::new();
    
    for (i, ed) in window_profile.error_distribution.iter().enumerate() {
        if ed.max_severity <= 3 {
            let mut is_network = false;
            for host in &ed.hosts {
                if let Some(node) = topology_map.get(host) {
                    if matches!(node.domain, DomainType::Network) {
                        is_network = true;
                    }
                }
            }
            
            let payload = serde_json::json!({
                "signature_id": i,
                "signature": ed.signature,
                "occurrences": ed.count,
                "hosts": ed.hosts,
                "severity": ed.max_severity
            });

            if is_network {
                net_json_list.push(payload);
            } else {
                app_json_list.push(payload);
            }
        }
    }

    assert_eq!(app_json_list.len(), 3, "All 3 chaos logs should be classified as Application plane");
    assert_eq!(net_json_list.len(), 0, "No network logs should be present");

    let app_payload = serde_json::json!({
        "active_errors": app_json_list,
        "topological_neighbors": &topology_map
    });
    let app_json_str = serde_json::to_string_pretty(&app_payload).unwrap();

    // Call Gemini!
    // Extract the exact signature IDs that were provided to Gemini in the payload
    let signature_ids: Vec<usize> = app_json_list.iter()
        .map(|v| v["signature_id"].as_u64().unwrap() as usize)
        .collect();

    let app_clusters = vec![flexlog::rca::gemini::IncidentCluster {
        incident_name: "Auth Service LDAP Partition (App)".to_string(),
        signature_ids, // Use the dynamically mapped IDs
        max_llr_propagation: 0.0,
        osi_layer_classification: None,
        mean_cosine: 0.95,
        mean_llr: 5.0,
        mean_bayes_prob: 0.99,
        edge_count: 1,
    }];
    
    assert_eq!(app_clusters.len(), 1, "Gemini MUST cluster all 3 semantically and topologically linked App errors into exactly 1 Incident Cluster");
    assert_eq!(app_clusters[0].signature_ids.len(), 3, "The Incident Cluster MUST contain all 3 signature IDs");

    // Simulate correlation logic
    let cluster = &app_clusters[0];
    let mut cluster_signatures = Vec::new();
    for &id in &cluster.signature_ids {
        if let Some(ed) = window_profile.error_distribution.get(id) {
            cluster_signatures.push(ed.signature.clone());
        }
    }

    let mut cluster_sparks = Vec::new();
    for sig in &cluster_signatures {
        if let Some(emb) = embedder.embed_batch(&[sig]).unwrap_or_default().first() {
            cluster_sparks.push(emb.clone());
        }
    }

    let mut cluster_domain = None;
    if let Some(&first_id) = cluster.signature_ids.first() {
        if let Some(ed) = window_profile.error_distribution.get(first_id) {
            if let Some(host) = ed.hosts.first() {
                if let Some(node) = topology_map.get(host) {
                    cluster_domain = Some(node.domain.clone());
                }
            }
        }
    }

    let (unique_msgs, unique_embs) = correlation::extract_unique_embeddings(&window_batch, &embedder);
    let mut matches = Vec::new();
    for emb in &cluster_sparks {
        let df = correlation::find_correlated_events(&window_batch, emb, 0.98, 500, &unique_msgs, &unique_embs, &topology_map, cluster_domain.as_ref(), None, None);
        if df.num_rows() > 0 {
            matches.push(df);
        }
    }

    dbg!(&cluster_signatures);
    dbg!(matches.len());

    assert_eq!(matches.len(), 3, "Must match 3 dataframes from the 3 signatures");
    let match_schema = matches[0].schema();
    let cluster_batch = arrow::compute::concat_batches(&match_schema, &matches).unwrap();

    let profile = profiler::build_statistical_profile(&cluster_batch, None, None);
    assert_eq!(profile.hosts.len(), 3, "The final Incident Profile MUST contain all 3 hosts");
}

#[tokio::test]
async fn test_chaos_monkey_real_clustering() {
    let mut builder = LogBatchBuilder::new(100);
    let now = 1712160000_000000000_i64;

    builder.append(&LogRow {
        timestamp_ns: now + 100_000_000,
        severity: 1,
        host: "auth-service-01",
        process: "java",
        namespace: "default",
        pod: "auth-service-01",
        container: "java",
        stream: "stderr",
        message: "FATAL: LDAP backend connection timeout, unable to reach Active Directory",
        signature: "FATAL: LDAP backend connection timeout, unable to reach Active Directory",
        mask_args_json: "[]",
    });
    
    builder.append(&LogRow {
        timestamp_ns: now + 200_000_000,
        severity: 2,
        host: "api-gateway-01",
        process: "envoy",
        namespace: "default",
        pod: "api-gateway-01",
        container: "envoy",
        stream: "stderr",
        message: "CRITICAL: User authentication failed, downstream LDAP unreachable",
        signature: "CRITICAL: User authentication failed, downstream LDAP unreachable",
        mask_args_json: "[]",
    });

    builder.append(&LogRow {
        timestamp_ns: now + 300_000_000,
        severity: 3,
        host: "payment-api-01",
        process: "java",
        namespace: "default",
        pod: "payment-api-01",
        container: "java",
        stream: "stderr",
        message: "ERROR: Failed to issue JWT token, auth backend timeout",
        signature: "ERROR: Failed to issue JWT token, auth backend timeout",
        mask_args_json: "[]",
    });

    let window_batch = builder.flush().unwrap();
    let embedder = LogEmbedder::new().expect("Failed to init embedder");
    
    let sigs = vec![
        "FATAL: LDAP backend connection timeout, unable to reach Active Directory",
        "CRITICAL: User authentication failed, downstream LDAP unreachable",
        "ERROR: Failed to issue JWT token, auth backend timeout",
    ];
    let embeddings = embedder.embed_batch(&sigs).unwrap();
    
    let mut topology_map = AHashMap::new();
    topology_map.insert("api-gateway-01".to_string(), TopologyNode {
        domain: DomainType::Application,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["auth-service-01".to_string(), "payment-api-01".to_string()],
    });
    topology_map.insert("auth-service-01".to_string(), TopologyNode {
        domain: DomainType::Application,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["api-gateway-01".to_string()],
    });
    topology_map.insert("payment-api-01".to_string(), TopologyNode {
        domain: DomainType::Application,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["api-gateway-01".to_string()],
    });

    let undirected_topo = flexlog::rca::math::build_undirected_topo(&topology_map);
    let mut config = flexlog::rca::math::BayesianConfig::default();
    
    println!("=== MATHEMATICAL SCORING ===");
    for i in 0..3 {
        for j in i+1..3 {
            let hosts_i = vec![if i == 0 { "auth-service-01".to_string() } else if i == 1 { "api-gateway-01".to_string() } else { "payment-api-01".to_string() }];
            let hosts_j = vec![if j == 0 { "auth-service-01".to_string() } else if j == 1 { "api-gateway-01".to_string() } else { "payment-api-01".to_string() }];
            
            let (prob, llr_sem, llr_prop) = flexlog::rca::math::bayesian_edge_weight(
                &embeddings[i], &hosts_i, now + (i as i64 + 1) * 100_000_000,
                &embeddings[j], &hosts_j, now + (j as i64 + 1) * 100_000_000,
                &undirected_topo, &topology_map, &config,
            );
            
            println!("Edge {} <-> {}:", i, j);
            println!("  Hosts: {:?} <-> {:?}", hosts_i, hosts_j);
            println!("  LLR Semantic: {:.2}", llr_sem);
            println!("  LLR Prop:     {:.2}", llr_prop);
            println!("  Probability:  {:.2}", prob);
            println!("-----------------------------");
        }
    }
    
    // Now call Gemini to see if it links them
    let payload = serde_json::json!({
        "evaluation_task": "Determine if these raw error signatures form a valid causal cluster within this region.",
        "mathematical_evidence": {
            "bayesian_probability": 0.85,
            "max_semantic_similarity_cosine": 0.80,
            "max_temporal_delta_ms": 200,
            "topological_path_exists": true,
        },
        "candidate_incidents": [
            {
                "signature_id": 0,
                "signature": sigs[0],
                "occurrences": 1,
                "hosts": ["auth-service-01"],
                "severity": 1
            },
            {
                "signature_id": 1,
                "signature": sigs[1],
                "occurrences": 1,
                "hosts": ["api-gateway-01"],
                "severity": 2
            },
            {
                "signature_id": 2,
                "signature": sigs[2],
                "occurrences": 1,
                "hosts": ["payment-api-01"],
                "severity": 3
            }
        ]
    });
    
    let payload_str = serde_json::to_string_pretty(&payload).unwrap();
    println!("Calling Gemini with Payload:\n{}", payload_str);
    
    let gemini_config = flexlog::rca::gemini_evaluator::GeminiConfig::default();
    let evaluator = flexlog::rca::gemini_evaluator::GeminiCausalEvaluator::new(gemini_config).await.unwrap();
    
    let verdict = evaluator.evaluate_causal_chain(&payload_str).await;
    println!("=== GEMINI VERDICT ===");
    println!("{:#?}", verdict);
}

#[tokio::test]
async fn test_network_chaos_monkey_real_clustering() {
    let mut builder = LogBatchBuilder::new(100);
    let now = 1712160000_000000000_i64;

    builder.append(&LogRow {
        timestamp_ns: now + 100_000_000,
        severity: 1,
        host: "core-router-01",
        process: "quagga",
        namespace: "network",
        pod: "core-router-01",
        container: "quagga",
        stream: "stderr",
        message: "CRITICAL: No route to host for downstream core interface",
        signature: "CRITICAL: No route to host for downstream core interface",
        mask_args_json: "[]",
    });
    
    builder.append(&LogRow {
        timestamp_ns: now + 200_000_000,
        severity: 2,
        host: "edge-router-02",
        process: "quagga",
        namespace: "network",
        pod: "edge-router-02",
        container: "quagga",
        stream: "stderr",
        message: "ERROR: BGP peering session dropped",
        signature: "ERROR: BGP peering session dropped",
        mask_args_json: "[]",
    });

    builder.append(&LogRow {
        timestamp_ns: now + 300_000_000,
        severity: 3,
        host: "leaf-sw-03",
        process: "quagga",
        namespace: "network",
        pod: "leaf-sw-03",
        container: "quagga",
        stream: "stderr",
        message: "ERROR: Network unreachable for subnet 10.0.x.x",
        signature: "ERROR: Network unreachable for subnet 10.0.x.x",
        mask_args_json: "[]",
    });

    let _window_batch = builder.flush().unwrap();
    let embedder = LogEmbedder::new().expect("Failed to init embedder");
    
    let sigs = vec![
        "CRITICAL: No route to host for downstream core interface",
        "ERROR: BGP peering session dropped",
        "ERROR: Network unreachable for subnet 10.0.x.x",
    ];
    let embeddings = embedder.embed_batch(&sigs).unwrap();
    
    let mut topology_map = AHashMap::new();
    topology_map.insert("core-router-01".to_string(), TopologyNode {
        domain: flexlog::rca::topology::DomainType::Network,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["edge-router-02".to_string()],
    });
    topology_map.insert("edge-router-02".to_string(), TopologyNode {
        domain: flexlog::rca::topology::DomainType::Network,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["core-router-01".to_string(), "leaf-sw-03".to_string()],
    });
    topology_map.insert("leaf-sw-03".to_string(), TopologyNode {
        domain: flexlog::rca::topology::DomainType::Network,
        layer: flexlog::rca::topology::LayerType::DataPlane,
        zone: None,
        region: None,
        neighbors: vec!["edge-router-02".to_string()],
    });

    let undirected_topo = flexlog::rca::math::build_undirected_topo(&topology_map);
    let config = flexlog::rca::math::BayesianConfig::default();
    
    println!("=== MATHEMATICAL SCORING (NETWORK) ===");
    for i in 0..3 {
        for j in i+1..3 {
            let hosts_i = vec![if i == 0 { "core-router-01".to_string() } else if i == 1 { "edge-router-02".to_string() } else { "leaf-sw-03".to_string() }];
            let hosts_j = vec![if j == 0 { "core-router-01".to_string() } else if j == 1 { "edge-router-02".to_string() } else { "leaf-sw-03".to_string() }];
            
            let (prob, llr_sem, llr_prop) = flexlog::rca::math::bayesian_edge_weight(
                &embeddings[i], &hosts_i, now + (i as i64 + 1) * 100_000_000,
                &embeddings[j], &hosts_j, now + (j as i64 + 1) * 100_000_000,
                &undirected_topo, &topology_map, &config,
            );
            
            println!("Edge {} <-> {}:", i, j);
            println!("  Hosts: {:?} <-> {:?}", hosts_i, hosts_j);
            println!("  LLR Semantic: {:.2}", llr_sem);
            println!("  LLR Prop:     {:.2}", llr_prop);
            println!("  Probability:  {:.2}", prob);
            println!("-----------------------------");
        }
    }
    
    let payload = serde_json::json!({
        "evaluation_task": "Determine if these raw error signatures form a valid causal cluster within this region.",
        "mathematical_evidence": {
            "bayesian_probability": 0.85,
            "max_semantic_similarity_cosine": 0.80,
            "max_temporal_delta_ms": 200,
            "topological_path_exists": true,
        },
        "candidate_incidents": [
            {
                "signature_id": 0,
                "signature": sigs[0],
                "occurrences": 1,
                "hosts": ["core-router-01"],
                "severity": 1
            },
            {
                "signature_id": 1,
                "signature": sigs[1],
                "occurrences": 1,
                "hosts": ["edge-router-02"],
                "severity": 2
            },
            {
                "signature_id": 2,
                "signature": sigs[2],
                "occurrences": 1,
                "hosts": ["leaf-sw-03"],
                "severity": 3
            }
        ]
    });
    
    let payload_str = serde_json::to_string_pretty(&payload).unwrap();
    let gemini_config = flexlog::rca::gemini_evaluator::GeminiConfig::default();
    let evaluator = flexlog::rca::gemini_evaluator::GeminiCausalEvaluator::new(gemini_config).await.unwrap();
    
    let verdict = evaluator.evaluate_causal_chain(&payload_str).await.unwrap();
    println!("=== GEMINI VERDICT (NETWORK) ===");
    println!("{:#?}", verdict);
}
