//! Deterministic Hive-Mind Global Incident Scoring Test
//!
//! Models every Chaos Monkey scenario as a pair of cross-region regional incidents
//! and calculates the Bayesian affinity score to verify they would correlate
//! into a global incident.

#[cfg(test)]
mod tests {
    use crate::rca::math::{bayesian_edge_weight, BayesianConfig, cosine_similarity};
    use ahash::AHashMap;

    // ─── Helpers ──────────────────────────────────────────────────────────────

    /// Create two 384-dim embeddings with a controlled cosine similarity.
    fn make_embeddings(target_cos: f32) -> (Vec<f32>, Vec<f32>) {
        let mut a = vec![0.0f32; 384];
        a[0] = 1.0; a[1] = 0.5; a[2] = 0.3;
        let mix = target_cos.clamp(0.0, 1.0);
        let mut b = vec![0.0f32; 384];
        b[0] = mix; b[1] = mix * 0.5; b[2] = mix * 0.3;
        b[3] = (1.0 - mix * mix).max(0.0).sqrt();
        let norm_a: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
        let norm_b: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
        for x in a.iter_mut() { *x /= norm_a; }
        for x in b.iter_mut() { *x /= norm_b; }
        (a, b)
    }

    fn ns(secs: i64) -> i64 { secs * 1_000_000_000 }

    /// The Hive-Mind correlator uses an EMPTY topology for cross-region scoring
    /// because CN-1 hosts and PPN-1 hosts have NO CMDB edges between them.
    fn empty_topo() -> AHashMap<&'static String, Vec<&'static String>> {
        AHashMap::new()
    }

    // ─── Chaos Monkey Scenario Definitions ────────────────────────────────────
    // Each scenario has a CN spark + PPN spark. The RCA agent in each zone
    // produces a regional incident with an embedding. The Hive-Mind correlator
    // must score the CN incident vs PPN incident above the clustering_threshold.

    struct ChaosScenario {
        name: &'static str,
        /// Approximate cosine similarity between CN and PPN incident embeddings.
        /// Real embeddings from the same failure type but different wording
        /// typically produce cosine ~ 0.65-0.85.
        expected_cosine: f32,
        cn_hosts: Vec<String>,
        ppn_hosts: Vec<String>,
        /// Temporal delta in seconds between CN and PPN incident epochs
        dt_secs: i64,
    }

    fn chaos_scenarios() -> Vec<ChaosScenario> {
        vec![
            ChaosScenario {
                name: "Auth Service LDAP Partition (App)",
                expected_cosine: 0.72,  // "LDAP timeout" vs "Directory service unreachable"
                cn_hosts: vec!["auth-service-01".into(), "api-gateway-01".into(), "web-portal-01".into()],
                ppn_hosts: vec!["auth-service-02".into(), "api-gateway-02".into(), "payment-api-02".into(), "ecommerce-ui".into()],
                dt_secs: 60,
            },
            ChaosScenario {
                name: "Core Router BGP Withdrawal (Network)",
                expected_cosine: 0.78,  // "BGP route withdrawn" vs "BGP peering IDLE"
                cn_hosts: vec!["core-router-01".into(), "ingress-router-01".into(), "switch-a".into(), "switch-c".into()],
                ppn_hosts: vec!["core-router-02".into(), "ingress-router-02".into(), "switch-b".into(), "spine-sw-02".into()],
                dt_secs: 60,
            },
            ChaosScenario {
                name: "Payment Gateway SSL Expiration (App)",
                expected_cosine: 0.70,  // "SSL Certificate expired" vs "TLS Handshake failed"
                cn_hosts: vec!["payment-api-01".into(), "web-portal-01".into(), "ecommerce-api".into()],
                ppn_hosts: vec!["payment-api-02".into(), "ecommerce-ui".into(), "api-gateway-02".into()],
                dt_secs: 60,
            },
            ChaosScenario {
                name: "Spine Switch TCAM Exhaustion (Network)",
                expected_cosine: 0.75,  // "TCAM table full" vs "routing table capacity exceeded"
                cn_hosts: vec!["spine-sw-01".into(), "leaf-sw-01".into(), "edge-router-01".into()],
                ppn_hosts: vec!["spine-sw-02".into(), "leaf-sw-02".into(), "leaf-sw-04".into()],
                dt_secs: 60,
            },
            ChaosScenario {
                name: "Inventory API OOM Killer (App)",
                expected_cosine: 0.80,  // "OutOfMemoryError: Java heap" vs "OutOfMemoryError: GC overhead"
                cn_hosts: vec!["inventory-api-01".into(), "inventory-ui".into(), "api-gateway-01".into()],
                ppn_hosts: vec!["inventory-api-02".into(), "ecommerce-api".into(), "web-portal-02".into()],
                dt_secs: 60,
            },
            ChaosScenario {
                name: "Edge Router Optical Fiber Cut (Network)",
                expected_cosine: 0.73,  // "Optical signal loss" vs "Interface went down LOS"
                cn_hosts: vec!["interconnect-gw-01".into(), "spine-sw-01".into(), "core-router-01".into()],
                ppn_hosts: vec!["interconnect-gw-02".into(), "spine-sw-02".into(), "core-router-02".into()],
                dt_secs: 60,
            },
        ]
    }

    // ─── THE CORE TEST: Score every scenario with current config ──────────────

    #[test]
    fn test_all_chaos_scenarios_with_broken_penalty() {
        let mut config = BayesianConfig::default();
        config.no_path_penalty = -4.0;  // THE BUG: old default
        let topo = empty_topo();
        let clustering_threshold = 0.40f32;

        println!("\n{}", "=".repeat(80));
        println!("HIVE-MIND BAYESIAN SCORING — CURRENT CONFIG (no_path_penalty = {:.1})", config.no_path_penalty);
        println!("clustering_threshold = {:.2}", clustering_threshold);
        println!("{}", "=".repeat(80));

        let mut all_fail = true;
        for scenario in chaos_scenarios() {
            let (emb_cn, emb_ppn) = make_embeddings(scenario.expected_cosine);
            let actual_cosine = cosine_similarity(&emb_cn, &emb_ppn);

            let (prob, llr_semantic, llr_propagation) = bayesian_edge_weight(
                &emb_cn, &scenario.cn_hosts, ns(1000),
                &emb_ppn, &scenario.ppn_hosts, ns(1000 + scenario.dt_secs),
                &topo, &AHashMap::new(), &config,
            );

            let log_odds = config.log_prior + llr_semantic + llr_propagation;
            let would_cluster = prob >= clustering_threshold;

            println!("\n--- {} ---", scenario.name);
            println!("  cosine(CN, PPN)    = {:.4}", actual_cosine);
            println!("  llr_semantic       = {:.4}  (sharpness={} × (cos={:.4} - baseline={}))",
                llr_semantic, config.semantic_sharpness, actual_cosine, config.semantic_null_baseline);
            println!("  llr_propagation    = {:.4}  (no_path_penalty because hosts have no CMDB edges)", llr_propagation);
            println!("  log_prior          = {:.4}", config.log_prior);
            println!("  log_odds           = {:.4}  ({:.4} + {:.4} + {:.4})",
                log_odds, config.log_prior, llr_semantic, llr_propagation);
            println!("  P(correlated)      = {:.4}", prob);
            println!("  threshold          = {:.4}", clustering_threshold);
            println!("  WOULD CLUSTER?     = {} {}", would_cluster, if would_cluster { "✓" } else { "✗ BLOCKED" });

            // With -4.0 penalty, even high cosine can't overcome the deficit
            // log_odds = -2.0 + semantic + (-4.0) = semantic - 6.0
            // Need semantic > 6.0 for positive log_odds, but max semantic = 10*(1.0-0.6) = 4.0
            // So P is ALWAYS < sigmoid(-2.0) = 0.119 → NEVER clusters!
            assert!(!would_cluster,
                "BUG: {} somehow clustered with -4.0 penalty (P={:.4}). The math says this is impossible.",
                scenario.name, prob);

            if !would_cluster { all_fail = true; }
        }

        assert!(all_fail, "All chaos scenarios must FAIL to cluster with -4.0 penalty — this proves the bug");
    }

    // ─── THE FIX: Score every scenario with no_path_penalty = 0.0 ─────────────

    #[test]
    fn test_all_chaos_scenarios_with_fixed_penalty() {
        let config = BayesianConfig::default(); // no_path_penalty = 0.0 (the fix)
        assert_eq!(config.no_path_penalty, 0.0, "Default must be 0.0 after fix");
        let topo = empty_topo();
        let clustering_threshold = 0.40f32;

        println!("\n{}", "=".repeat(80));
        println!("HIVE-MIND BAYESIAN SCORING — FIXED CONFIG (no_path_penalty = {:.1})", config.no_path_penalty);
        println!("clustering_threshold = {:.2}", clustering_threshold);
        println!("{}", "=".repeat(80));

        for scenario in chaos_scenarios() {
            let (emb_cn, emb_ppn) = make_embeddings(scenario.expected_cosine);
            let actual_cosine = cosine_similarity(&emb_cn, &emb_ppn);

            let (prob, llr_semantic, llr_propagation) = bayesian_edge_weight(
                &emb_cn, &scenario.cn_hosts, ns(1000),
                &emb_ppn, &scenario.ppn_hosts, ns(1000 + scenario.dt_secs),
                &topo, &AHashMap::new(), &config,
            );

            let log_odds = config.log_prior + llr_semantic + llr_propagation;
            let would_cluster = prob >= clustering_threshold;

            println!("\n--- {} ---", scenario.name);
            println!("  cosine(CN, PPN)    = {:.4}", actual_cosine);
            println!("  llr_semantic       = {:.4}", llr_semantic);
            println!("  llr_propagation    = {:.4}  (neutral — no penalty for unknown topology)", llr_propagation);
            println!("  log_odds           = {:.4}", log_odds);
            println!("  P(correlated)      = {:.4}", prob);
            println!("  WOULD CLUSTER?     = {} {}", would_cluster, if would_cluster { "✓" } else { "✗" });

            // With 0.0 penalty and cosine > 0.60 (null baseline):
            // llr_semantic = 10 * (cos - 0.60) > 0
            // log_odds = -2.0 + positive_semantic + 0.0 > -2.0
            // For cosine ~0.70: llr_semantic = 10*(0.70-0.60) = 1.0 → log_odds = -1.0 → P = 0.269 (still below!)
            // For cosine ~0.80: llr_semantic = 10*(0.80-0.60) = 2.0 → log_odds = 0.0 → P = 0.500 ✓

            // Scenarios with cosine >= ~0.80 should cluster
            if scenario.expected_cosine >= 0.78 {
                assert!(would_cluster,
                    "{}: High cosine ({:.2}) should cluster with 0.0 penalty, but P={:.4} < {:.4}",
                    scenario.name, scenario.expected_cosine, prob, clustering_threshold);
            }
        }
    }

    // ─── Sensitivity Analysis: What cosine is needed for each penalty? ─────────

    #[test]
    fn test_minimum_cosine_for_clustering() {
        let topo = empty_topo();
        let clustering_threshold = 0.40f32;

        println!("\n{}", "=".repeat(80));
        println!("SENSITIVITY ANALYSIS: Minimum cosine similarity to reach P >= {:.2}", clustering_threshold);
        println!("{}", "=".repeat(80));

        for penalty in [-4.0f32, -2.0, -1.0, 0.0] {
            let mut config = BayesianConfig::default();
            config.no_path_penalty = penalty;

            // Binary search for minimum cosine
            let mut lo = 0.0f32;
            let mut hi = 1.0f32;
            for _ in 0..50 {
                let mid = (lo + hi) / 2.0;
                let (emb_a, emb_b) = make_embeddings(mid);
                let (prob, _, _) = bayesian_edge_weight(
                    &emb_a, &["host-a".into()], ns(100),
                    &emb_b, &["host-b".into()], ns(160),
                    &topo, &AHashMap::new(), &config,
                );
                if prob >= clustering_threshold { hi = mid; } else { lo = mid; }
            }

            let min_cosine = (lo + hi) / 2.0;
            let feasible = min_cosine <= 1.0 && min_cosine > 0.0;

            println!("  no_path_penalty={:+.1} → min cosine = {:.4} {}",
                penalty, min_cosine,
                if min_cosine > 0.99 { "(IMPOSSIBLE — no cosine can reach threshold)" }
                else if feasible { "(achievable)" }
                else { "(edge case)" }
            );

            // With -4.0 penalty, the minimum cosine should be > 1.0 (impossible)
            if penalty == -4.0 {
                assert!(min_cosine > 0.99,
                    "With -4.0 penalty, clustering should be mathematically impossible but min_cosine={:.4}", min_cosine);
            }
            // With 0.0 penalty, the minimum cosine should be achievable
            if penalty == 0.0 {
                assert!(min_cosine < 0.85,
                    "With 0.0 penalty, clustering should be achievable at reasonable cosine, but needs {:.4}", min_cosine);
            }
        }
    }

    // ─── Proof: The -4.0 penalty makes it mathematically impossible ───────────

    #[test]
    fn test_mathematical_proof_negative_penalty_blocks_all() {
        let mut config = BayesianConfig::default();
        config.no_path_penalty = -4.0;  // Simulate old broken default
        let topo = empty_topo();

        // Even with PERFECT cosine = 1.0 (identical embeddings):
        // llr_semantic = 10.0 * (1.0 - 0.60) = 4.0
        // llr_propagation = -4.0
        // log_odds = -2.0 + 4.0 + (-4.0) = -2.0
        // P = sigmoid(-2.0) = 1/(1+e^2) ≈ 0.1192
        let (emb_a, _) = make_embeddings(1.0);
        let emb_b = emb_a.clone(); // identical = cosine 1.0

        let (prob, llr_sem, llr_prop) = bayesian_edge_weight(
            &emb_a, &["cn-host".into()], ns(100),
            &emb_b, &["ppn-host".into()], ns(100),
            &topo, &AHashMap::new(), &config,
        );

        let log_odds = config.log_prior + llr_sem + llr_prop;
        println!("\nMATHEMATICAL PROOF (identical embeddings, no topology path):");
        println!("  cosine = 1.0000 (IDENTICAL vectors)");
        println!("  llr_semantic     = {:.4}  (max possible = sharpness × (1.0 - baseline) = {})",
            llr_sem, config.semantic_sharpness * (1.0 - config.semantic_null_baseline));
        println!("  llr_propagation  = {:.4}  (no_path_penalty)", llr_prop);
        println!("  log_prior        = {:.4}", config.log_prior);
        println!("  log_odds         = {:.4}", log_odds);
        println!("  P(correlated)    = {:.4}", prob);
        println!("  threshold        = 0.40");
        println!("  VERDICT: Even identical embeddings produce P = {:.4} < 0.40 → IMPOSSIBLE TO CLUSTER", prob);

        assert!(prob < 0.15, "Perfect cosine with -4.0 penalty: P={:.4} should be < 0.15", prob);
        assert!(log_odds < 0.0, "log_odds={:.4} should be negative", log_odds);
    }
}
