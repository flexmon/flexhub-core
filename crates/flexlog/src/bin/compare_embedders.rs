//! Side-by-side comparison of Jaccard vs BGE-small-en embedding behaviour
//! for the exact SMAC log signatures used in our Bayesian clustering test.

fn jaccard_embedding(text: &str) -> Vec<f32> {
    let mut vec = vec![0.0; 1000];
    let words: Vec<&str> = text.split_whitespace().collect();
    for word in words {
        let hash = word.bytes().fold(0u32, |acc, b| acc.wrapping_add(b as u32)) as usize;
        vec[hash % 1000] += 1.0;
    }
    let norm: f32 = vec.iter().map(|v| v * v).sum::<f32>().sqrt();
    if norm > 0.0 {
        for v in vec.iter_mut() { *v /= norm; }
    }
    vec
}

fn cosine_sim(a: &[f32], b: &[f32]) -> f32 {
    let mut dot: f32 = 0.0;
    let mut na: f32 = 0.0;
    let mut nb: f32 = 0.0;
    for i in 0..a.len() {
        dot += a[i] * b[i];
        na += a[i] * a[i];
        nb += b[i] * b[i];
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom < f32::EPSILON { 0.0 } else { dot / denom }
}

fn main() {
    let signatures: Vec<(&str, &str)> = vec![
        ("Heartbeat-RLMAP",   "SMAC: SMAC detected Heartbeat failure: NodeType=RLMAP PpnId=<NUM> NodeId=<NUM> IpAddr=<IP> TickSecs=<NUM>"),
        ("Heartbeat-FLMCS",   "SMAC: SMAC detected Heartbeat failure: NodeType=FLMCS PpnId=<NUM> NodeId=<NUM> IpAddr=<IP> TickSecs=<NUM>"),
        ("ConnErr-adapters",   "File \"/usr/lib/python2.7/site-packages/requests/adapters.py\", line <NUM>, in send#<NUM>    raise ConnectionError(err, request=request)"),
        ("ConnErr-gaierror",   "ConnectionError: ('Connection aborted.', gaierror(-<NUM>, 'Name or service not known'))"),
        ("Consul-SyncTLS",     "agent: failed to sync changes: rpc error getting client: failed to get conn: remote error: tls: bad certificate"),
        ("idb_stream",         "ERROR: idb_get_stream_url: Found no stream for the name/tag query: smac.stats.rlmac_scheduler_ut"),
        ("Consul-Register",    "consul: \"Catalog.Register\" RPC failed to server <IP>:<NUM>: rpc error getting client: failed to get conn: remote error: tls: bad certificate"),
        ("Consul-SyncShort",   "agent: failed to sync changes: remote error: tls: bad certificate"),
        ("idb_stream_retry",   "idb_get_stream_url: Found no stream for the name/tag query: smac.stats.rlmac_scheduler_ut"),
        ("Callpoint",          "- no registration found for callpoint smac-state/get_elem of type=external"),
        ("Kafka-Override",     "ERROR: idb_bind_rdkafka_override: Error finding url for name: smac.stats.flmac_fsm_ingress_traffic, tags: ANGeneration:<ID>,stripe:<ID>"),
        ("Kafka-Stream",       "ERROR: idb_get_stream_url: Found no stream for the name/tag query: smac.stats.flmac_fsm_ingress_traffic / ANGeneration:<ID>,stripe:<ID>"),
        ("HealthCheck-TLS",    "http: Request GET /<ID>/health/service/vasn-master?dc=<ID>&stale=&tag=stack-id_stack01&wait=60000ms, error: rpc error getting client: failed to get conn: remote error: tls: bad certificate from=<IP>:<NUM>"),
        ("PermissionErr",      "PermissionError: [Errno <NUM>] Permission denied: '/var/lib/collectd/write_metrics_rest.py'"),
        ("ImportErr",          "File \"<frozen importlib._bootstrap_external>\", line <NUM>, in get_data"),
    ];

    let n = signatures.len();

    // ─── Jaccard Embeddings ────────────────────────────────────
    let jaccard_embs: Vec<Vec<f32>> = signatures.iter()
        .map(|(_, text)| jaccard_embedding(text))
        .collect();

    // ─── BGE Embeddings ────────────────────────────────────────
    println!("Loading BGE-small-en-v1.5 ONNX model...");
    let embedder = flexlog::embed::LogEmbedder::new().expect("Failed to load BGE model");
    let texts: Vec<&str> = signatures.iter().map(|(_, t)| *t).collect();
    let bge_embs = embedder.embed_batch(&texts).expect("Failed to embed");

    // ─── Print Jaccard Matrix ──────────────────────────────────
    println!("\n================================================================================");
    println!("JACCARD BAG-OF-WORDS COSINE SIMILARITY MATRIX");
    println!("================================================================================\n");

    print!("{:<20}", "");
    for (name, _) in &signatures {
        print!("{:>8}", &name[..name.len().min(7)]);
    }
    println!();

    let mut jaccard_related = Vec::new();
    let mut jaccard_unrelated = Vec::new();

    for i in 0..n {
        print!("{:<20}", signatures[i].0);
        for j in 0..n {
            let sim = cosine_sim(&jaccard_embs[i], &jaccard_embs[j]);
            print!("{:>8.3}", sim);
            if i != j {
                if is_expected_same_cluster(i, j) {
                    jaccard_related.push(sim);
                } else {
                    jaccard_unrelated.push(sim);
                }
            }
        }
        println!();
    }

    // ─── Print BGE Matrix ──────────────────────────────────────
    println!("\n================================================================================");
    println!("BGE-SMALL-EN-V1.5 COSINE SIMILARITY MATRIX");
    println!("================================================================================\n");

    print!("{:<20}", "");
    for (name, _) in &signatures {
        print!("{:>8}", &name[..name.len().min(7)]);
    }
    println!();

    let mut bge_related = Vec::new();
    let mut bge_unrelated = Vec::new();

    for i in 0..n {
        print!("{:<20}", signatures[i].0);
        for j in 0..n {
            let sim = cosine_sim(&bge_embs[i], &bge_embs[j]);
            print!("{:>8.3}", sim);
            if i != j {
                if is_expected_same_cluster(i, j) {
                    bge_related.push(sim);
                } else {
                    bge_unrelated.push(sim);
                }
            }
        }
        println!();
    }

    // ─── Summary Statistics ────────────────────────────────────
    println!("\n\n================================================================================");
    println!("COMPARATIVE STATISTICS");
    println!("================================================================================\n");

    println!("Expected Clusters:");
    println!("  Cluster 1: Heartbeat         -> indices 0, 1");
    println!("  Cluster 2: ConnectionError   -> indices 2, 3, 14");
    println!("  Cluster 3: Consul TLS        -> indices 4, 6, 7, 12");
    println!("  Cluster 4: idb/Kafka Stream  -> indices 5, 8, 10, 11");
    println!("  Cluster 5: Callpoint         -> index 9 (singleton)");
    println!("  Cluster 6: Permission        -> index 13 (singleton)");

    println!("\n--- Jaccard Embedder ---");
    println!("  Related pairs   (should be HIGH):  min={:.3}, max={:.3}, mean={:.3}",
        min_f32(&jaccard_related), max_f32(&jaccard_related), mean_f32(&jaccard_related));
    println!("  Unrelated pairs (should be LOW):   min={:.3}, max={:.3}, mean={:.3}",
        min_f32(&jaccard_unrelated), max_f32(&jaccard_unrelated), mean_f32(&jaccard_unrelated));
    let jac_gap = mean_f32(&jaccard_related) - mean_f32(&jaccard_unrelated);
    println!("  SEPARATION GAP:  {:.3}  (related_mean - unrelated_mean)", jac_gap);
    println!("  Ideal baseline:  {:.3}  (midpoint of related_mean and unrelated_mean)",
        (mean_f32(&jaccard_related) + mean_f32(&jaccard_unrelated)) / 2.0);

    println!("\n--- BGE-small-en Embedder ---");
    println!("  Related pairs   (should be HIGH):  min={:.3}, max={:.3}, mean={:.3}",
        min_f32(&bge_related), max_f32(&bge_related), mean_f32(&bge_related));
    println!("  Unrelated pairs (should be LOW):   min={:.3}, max={:.3}, mean={:.3}",
        min_f32(&bge_unrelated), max_f32(&bge_unrelated), mean_f32(&bge_unrelated));
    let bge_gap = mean_f32(&bge_related) - mean_f32(&bge_unrelated);
    println!("  SEPARATION GAP:  {:.3}  (related_mean - unrelated_mean)", bge_gap);
    println!("  Ideal baseline:  {:.3}  (midpoint of related_mean and unrelated_mean)",
        (mean_f32(&bge_related) + mean_f32(&bge_unrelated)) / 2.0);

    println!("\n--- Verdict ---");
    if bge_gap > jac_gap {
        println!("  BGE has BETTER separation ({:.3} vs {:.3}). Use BGE with recalibrated baseline.", bge_gap, jac_gap);
    } else if jac_gap > bge_gap {
        println!("  Jaccard has BETTER separation ({:.3} vs {:.3}). BGE compresses the cosine range too much.", jac_gap, bge_gap);
    } else {
        println!("  Both embedders have identical separation.");
    }
}

fn is_expected_same_cluster(i: usize, j: usize) -> bool {
    let cluster = |idx: usize| -> usize {
        match idx {
            0 | 1 => 0,          // Heartbeat
            2 | 3 | 14 => 1,     // ConnectionError / ImportError
            4 | 6 | 7 | 12 => 2, // Consul TLS
            5 | 8 | 10 | 11 => 3,// idb/Kafka Stream
            9 => 4,              // Callpoint (singleton)
            13 => 5,             // Permission (singleton)
            _ => 99,
        }
    };
    cluster(i) == cluster(j)
}

fn min_f32(v: &[f32]) -> f32 { v.iter().cloned().fold(f32::INFINITY, f32::min) }
fn max_f32(v: &[f32]) -> f32 { v.iter().cloned().fold(f32::NEG_INFINITY, f32::max) }
fn mean_f32(v: &[f32]) -> f32 { if v.is_empty() { 0.0 } else { v.iter().sum::<f32>() / v.len() as f32 } }
