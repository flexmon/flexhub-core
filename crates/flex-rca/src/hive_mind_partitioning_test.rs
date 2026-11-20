//! Hive-Mind Causal Partitioning Integration Tests
//!
//! These tests validate that the GeminiCausalEvaluator correctly partitions
//! concurrent incident batches into distinct causal scenarios.
//!
//! Each test constructs a generic incident payload and asserts the structural
//! properties of the returned CausalVerdict — number of scenarios, incident
//! isolation between root causes, and noise separation.
//!
//! REQUIRES: `gcloud` authentication for Vertex AI endpoint access.

#[cfg(test)]
mod tests {
    use crate::gemini_evaluator::{GeminiCausalEvaluator, GeminiConfig};

    /// Helper: build a candidate incident JSON object
    fn incident(id: usize, region: &str, spark: &str, hosts: &[&str], ts: i64) -> serde_json::Value {
        serde_json::json!({
            "id": id,
            "region": region,
            "timestamp_utc": ts,
            "spark_incident": spark,
            "hosts_affected": hosts,
            "top_dominant_logs": []
        })
    }

    /// Helper: build the full evaluation payload
    fn eval_payload(
        incidents: Vec<serde_json::Value>,
        bayes_prob: f32,
        topo_path: bool,
    ) -> String {
        serde_json::to_string(&serde_json::json!({
            "evaluation_task": "Partition these candidate incidents into independent causal scenarios. Output one scenario per distinct root cause.",
            "mathematical_evidence": {
                "bayesian_probability": bayes_prob,
                "topological_path_exists": topo_path,
            },
            "candidate_incidents": incidents
        })).unwrap()
    }

    // ────────────────────────────────────────────────────────────────────────────
    // TEST 1: Independent root causes MUST be separated
    // ────────────────────────────────────────────────────────────────────────────
    //
    // Payload: Two completely unrelated failure domains.
    //   • Region-A: Database connection pool exhausted → query timeouts
    //   • Region-B: TLS certificate expired → handshake failures
    // No shared hosts, no upstream dependency, no topological path.
    // Expected: At least 2 distinct causal_scenarios.

    #[tokio::test]
    #[cfg(feature = "integration-tests")]
    async fn test_independent_root_causes_are_separated() {
        let config = GeminiConfig::default();
        let evaluator = GeminiCausalEvaluator::new(config).await
            .expect("Failed to create GeminiCausalEvaluator — is gcloud authenticated?");

        let incidents = vec![
            // Cluster A: Database failure chain in Region-A
            incident(0, "Region-A", "CRITICAL: PostgreSQL connection pool exhausted — max_connections=200 reached", &["db-primary-01", "db-replica-01"], 1700000000),
            incident(1, "Region-A", "ERROR: Query timeout after 30s on orders_table — upstream pool saturated", &["app-server-01", "app-server-02"], 1700000060),
            incident(2, "Region-A", "WARNING: Health check failures on /api/orders — dependency db-primary-01 unhealthy", &["api-gateway-01"], 1700000090),

            // Cluster B: TLS failure in Region-B (completely unrelated)
            incident(3, "Region-B", "CRITICAL: TLS certificate expired for *.payments.internal — NotAfter: 2024-11-14T00:00:00Z", &["payment-proxy-01", "payment-proxy-02"], 1700000020),
            incident(4, "Region-B", "ERROR: TLS handshake failed: certificate has expired — upstream payment-proxy-01:443", &["checkout-service-01"], 1700000080),
        ];

        let payload = eval_payload(incidents, 0.18, false);

        println!("\n{}", "=".repeat(80));
        println!("TEST: Independent Root Causes Must Be Separated");
        println!("{}", "=".repeat(80));
        println!("Payload:\n{}", serde_json::to_string_pretty(
            &serde_json::from_str::<serde_json::Value>(&payload).unwrap()
        ).unwrap());

        let verdict = evaluator.evaluate_causal_chain(&payload).await
            .expect("Gemini evaluation failed");

        println!("\nVerdict: {} scenario(s)", verdict.causal_scenarios.len());
        for (i, s) in verdict.causal_scenarios.iter().enumerate() {
            println!("  Scenario {}: indices={:?}, confidence={:.2}, root_cause_region={}, reasoning={}",
                i, s.incident_indices, s.confidence_score, s.root_cause_region, s.reasoning);
        }

        // ASSERTION: must produce at least 2 scenarios
        assert!(
            verdict.causal_scenarios.len() >= 2,
            "OVER-CLUSTERING: {} scenario(s) returned — expected >= 2. \
             The DB failure in Region-A and TLS expiry in Region-B are independent root causes.",
            verdict.causal_scenarios.len()
        );

        // ASSERTION: incidents 0,1,2 (DB chain) must not appear in the same scenario as 3,4 (TLS chain)
        let db_indices: std::collections::HashSet<usize> = [0, 1, 2].into();
        let tls_indices: std::collections::HashSet<usize> = [3, 4].into();
        for scenario in &verdict.causal_scenarios {
            let s_indices: std::collections::HashSet<usize> = scenario.incident_indices.iter().copied().collect();
            let has_db = s_indices.intersection(&db_indices).count() > 0;
            let has_tls = s_indices.intersection(&tls_indices).count() > 0;
            assert!(
                !(has_db && has_tls),
                "CROSS-CONTAMINATION: Scenario {:?} contains incidents from both the DB chain and the TLS chain.",
                scenario.incident_indices
            );
        }

        println!("✓ PASSED: Independent root causes correctly separated.\n");
    }

    // ────────────────────────────────────────────────────────────────────────────
    // TEST 2: Causally linked incidents MUST be grouped
    // ────────────────────────────────────────────────────────────────────────────
    //
    // Payload: A single propagation chain across two regions.
    //   • Region-A: Shared auth provider goes down
    //   • Region-A + Region-B: Downstream services fail due to auth dependency
    // All incidents trace back to the same root cause (auth provider).
    // Expected: Exactly 1 causal_scenario containing all incidents.

    #[tokio::test]
    #[cfg(feature = "integration-tests")]
    async fn test_causally_linked_incidents_are_grouped() {
        let config = GeminiConfig::default();
        let evaluator = GeminiCausalEvaluator::new(config).await
            .expect("Failed to create GeminiCausalEvaluator — is gcloud authenticated?");

        let incidents = vec![
            incident(0, "Region-A", "CRITICAL: auth-provider-01 process OOMKilled — RSS exceeded 4Gi cgroup limit", &["auth-provider-01"], 1700000000),
            incident(1, "Region-A", "ERROR: LDAP bind failed to auth-provider-01:636 — connection refused", &["api-gateway-01", "web-app-01"], 1700000030),
            incident(2, "Region-B", "ERROR: Cross-region auth call failed — auth-provider-01.region-a:636 connection timeout after 5s", &["api-gateway-02", "mobile-backend-01"], 1700000045),
            incident(3, "Region-B", "WARNING: 503 Service Unavailable on /api/user/profile — upstream auth dependency unhealthy", &["api-gateway-02"], 1700000060),
        ];

        let payload = eval_payload(incidents, 0.72, true);

        println!("\n{}", "=".repeat(80));
        println!("TEST: Causally Linked Incidents Must Be Grouped");
        println!("{}", "=".repeat(80));
        println!("Payload:\n{}", serde_json::to_string_pretty(
            &serde_json::from_str::<serde_json::Value>(&payload).unwrap()
        ).unwrap());

        let verdict = evaluator.evaluate_causal_chain(&payload).await
            .expect("Gemini evaluation failed");

        println!("\nVerdict: {} scenario(s)", verdict.causal_scenarios.len());
        for (i, s) in verdict.causal_scenarios.iter().enumerate() {
            println!("  Scenario {}: indices={:?}, confidence={:.2}, root_cause_region={}, reasoning={}",
                i, s.incident_indices, s.confidence_score, s.root_cause_region, s.reasoning);
        }

        // ASSERTION: must produce exactly 1 scenario (all linked to auth-provider-01)
        assert_eq!(
            verdict.causal_scenarios.len(), 1,
            "UNDER-CLUSTERING: {} scenario(s) returned — expected 1. \
             All incidents trace to auth-provider-01 OOMKill as root cause.",
            verdict.causal_scenarios.len()
        );

        // ASSERTION: the single scenario must contain all 4 incidents
        let scenario_indices: std::collections::HashSet<usize> = verdict.causal_scenarios[0]
            .incident_indices.iter().copied().collect();
        for expected in 0..4 {
            assert!(
                scenario_indices.contains(&expected),
                "MISSING INCIDENT: Scenario is missing incident {} from the auth cascade.",
                expected
            );
        }

        println!("✓ PASSED: Causally linked incidents correctly grouped.\n");
    }

    // ────────────────────────────────────────────────────────────────────────────
    // TEST 3: Mixed batch — two independent chains + isolated noise
    // ────────────────────────────────────────────────────────────────────────────
    //
    // Payload: 7 incidents with three distinct root causes:
    //   • Chain A (indices 0-2): Database replication lag cascade
    //   • Chain B (indices 3-4): DNS resolution failure cascade
    //   • Noise  (indices 5-6): Observability pipeline errors (unrelated)
    // Expected: At least 3 scenarios. Noise must not contaminate either chain.

    #[tokio::test]
    #[cfg(feature = "integration-tests")]
    async fn test_mixed_independent_and_linked() {
        let config = GeminiConfig::default();
        let evaluator = GeminiCausalEvaluator::new(config).await
            .expect("Failed to create GeminiCausalEvaluator — is gcloud authenticated?");

        let incidents = vec![
            // Chain A: Database replication lag
            incident(0, "Region-A", "CRITICAL: MySQL replication lag exceeded 120s — replica-02 behind primary by 847 GTID sets", &["db-replica-02"], 1700000000),
            incident(1, "Region-A", "ERROR: Read query routed to stale replica — data inconsistency detected on user_sessions table", &["app-server-03", "app-server-04"], 1700000040),
            incident(2, "Region-A", "WARNING: Circuit breaker OPEN on UserSessionService — 85% error rate in last 60s", &["api-gateway-01"], 1700000070),

            // Chain B: DNS resolution failure (completely independent)
            incident(3, "Region-B", "CRITICAL: CoreDNS pod crash-looping — OOMKilled after memory spike to 2Gi", &["coredns-node-05"], 1700000010),
            incident(4, "Region-B", "ERROR: DNS resolution failed for redis-cluster.svc.cluster.local — SERVFAIL after 3 retries", &["cache-proxy-01", "cache-proxy-02"], 1700000050),

            // Noise: Observability pipeline (isolated)
            incident(5, "Region-A", "WARNING: Prometheus remote_write queue full — dropping 2400 samples/s to Thanos endpoint", &["monitoring-agent-01"], 1700000015),
            incident(6, "Region-B", "WARNING: Fluentd output buffer overflow — retrying bulk insert to Elasticsearch", &["log-collector-03"], 1700000055),
        ];

        let payload = eval_payload(incidents, 0.15, false);

        println!("\n{}", "=".repeat(80));
        println!("TEST: Mixed Independent Chains + Noise Isolation");
        println!("{}", "=".repeat(80));
        println!("Payload:\n{}", serde_json::to_string_pretty(
            &serde_json::from_str::<serde_json::Value>(&payload).unwrap()
        ).unwrap());

        let verdict = evaluator.evaluate_causal_chain(&payload).await
            .expect("Gemini evaluation failed");

        println!("\nVerdict: {} scenario(s)", verdict.causal_scenarios.len());
        for (i, s) in verdict.causal_scenarios.iter().enumerate() {
            println!("  Scenario {}: indices={:?}, confidence={:.2}, root_cause_region={}, reasoning={}",
                i, s.incident_indices, s.confidence_score, s.root_cause_region, s.reasoning);
        }

        // ASSERTION: must produce at least 3 scenarios
        assert!(
            verdict.causal_scenarios.len() >= 3,
            "OVER-CLUSTERING: {} scenario(s) returned — expected >= 3. \
             DB replication, DNS failure, and observability noise are independent root causes.",
            verdict.causal_scenarios.len()
        );

        // ASSERTION: DB chain (0,1,2) and DNS chain (3,4) must not share a scenario
        let db_indices: std::collections::HashSet<usize> = [0, 1, 2].into();
        let dns_indices: std::collections::HashSet<usize> = [3, 4].into();
        let noise_indices: std::collections::HashSet<usize> = [5, 6].into();

        for scenario in &verdict.causal_scenarios {
            let s: std::collections::HashSet<usize> = scenario.incident_indices.iter().copied().collect();
            let has_db = s.intersection(&db_indices).count() > 0;
            let has_dns = s.intersection(&dns_indices).count() > 0;
            let has_noise = s.intersection(&noise_indices).count() > 0;

            assert!(
                !(has_db && has_dns),
                "CROSS-CONTAMINATION: Scenario {:?} mixes DB replication incidents with DNS failure incidents.",
                scenario.incident_indices
            );
            assert!(
                !(has_noise && (has_db || has_dns)),
                "NOISE LEAK: Scenario {:?} mixes observability noise with data-plane incidents.",
                scenario.incident_indices
            );
        }

        println!("✓ PASSED: Mixed batch correctly partitioned with noise isolation.\n");
    }
}
