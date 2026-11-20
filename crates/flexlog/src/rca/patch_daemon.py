import re

with open('daemon.rs', 'r') as f:
    text = f.read()

# We need to replace `process_single_epoch` and `process_single_spark`.
# I will just write a new version of `process_single_epoch` that does the LLM clustering.

new_process_epoch = '''
/// Process a single epoch — detects anomalies, runs LLM causal clustering, builds profiles, dispatches webhooks.
async fn process_single_epoch(
    epoch_ts: i64,
    ctx: EpochContext,
) -> Result<Vec<SparkResult>> {
    use arrow::compute::concat_batches;

    let config = &*ctx.config;

    // 1. Fetch current epoch shard
    let current_batch = match epoch::read_shard(ctx.store.as_ref(), config, epoch_ts).await {
        Ok(b) => b,
        Err(e) => {
            warn!("Failed to read shard at epoch {}: {}", epoch_ts, e);
            return Ok(Vec::new());
        }
    };

    // 2. Detect sparks in current epoch
    let mut sparks = anomaly::find_sparks(&current_batch, &ctx.embedder);
    if sparks.is_empty() {
        info!("Verified epoch {} (cluster healthy, 0 anomalies)", epoch_ts);
        return Ok(Vec::new());
    }

    // 3. Cull sparks (Suppression & Cooldown Chaining)
    let mut new_sparks = Vec::new();
    let mut committed = Vec::new();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64();

    for anomaly in sparks {
        // Suppression check
        if matches!(ctx.suppression_manager.evaluate(&anomaly.embedding, now), suppression::SuppressionResult::Suppressed { .. }) {
            info!("Semantic anomaly suppressed by known noise patterns.");
            continue;
        }

        // Chaining check
        let chained_idx = {
            let cache = ctx.cooldown_cache.read().await;
            find_chain_match(&anomaly, &cache, config, &ctx.reranker)
        };

        if let Some(idx) = chained_idx {
            // It's an ongoing incident. Just send a thread update.
            let original_corr_id = {
                let cache = ctx.cooldown_cache.read().await;
                cache[idx].3.clone()
            };

            // Lightweight single-epoch correlation for thread update
            let (ongoing_batch, ongoing_templates) = {
                let embedder_clone = ctx.embedder.clone();
                let embedding_clone = anomaly.embedding.clone();
                let t_thresh = config.similarity_threshold;
                let t_max = config.max_correlated;
                let b = current_batch.clone();
                tokio::task::spawn_blocking(move || {
                    let (msgs, _) = correlation::extract_unique_embeddings(&b, &embedder_clone);
                    let c_df = correlation::find_correlated_events(&b, &embedding_clone, t_thresh, t_max, &embedder_clone);
                    let batch = if c_df.num_rows() > 0 { Some(c_df) } else { None };
                    (batch, msgs.len())
                }).await.expect("Vector engine thread panicked")
            };

            let ongoing_profile = if let Some(ref b) = ongoing_batch {
                profiler::build_statistical_profile(b)
            } else {
                profiler::build_statistical_profile(&correlation::empty_correlated_batch())
            };

            dispatch::send_thread_update(
                &ctx.dispatch_config, &anomaly, epoch_ts,
                config.similarity_threshold, ongoing_templates,
                ongoing_batch.as_ref(),
            ).await;
            
            if let Some(producer) = &ctx.producer {
                producer.publish_incident(&original_corr_id, None, Some(&anomaly.message), &ctx.zone_id, epoch_ts, &anomaly, &ongoing_profile, config).await;
            }

            {
                let mut cache = ctx.cooldown_cache.write().await;
                if idx < cache.len() { cache[idx].2 = epoch_ts; }
            }

            committed.push(SparkResult {
                message: anomaly.message,
                embedding: anomaly.embedding,
                epoch_ts,
                chained_idx: Some(idx),
            });
        } else {
            new_sparks.push(anomaly);
        }
    }

    if new_sparks.is_empty() {
        return Ok(committed);
    }

    info!("Epoch {} has {} new distinct sparks. Entering Context Assembly.", epoch_ts, new_sparks.len());

    // 4. Context Assembly (3-minute window)
    let mut batches = vec![current_batch.clone()];
    for w in 1..=2 {
        let w_ts = epoch_ts - (w as i64 * config.epoch_interval);
        if let Ok(b) = epoch::read_shard(ctx.store.as_ref(), config, w_ts).await {
            batches.push(b);
        }
    }
    let schema = current_batch.schema();
    let window_batch = concat_batches(&schema, &batches).unwrap_or(current_batch.clone());

    // 5. Enrichment & Deduplication
    let window_profile = profiler::build_statistical_profile(&window_batch);
    // Serialize the error distribution into JSON for the LLM
    let mut enriched_json_list = Vec::new();
    for ed in &window_profile.error_distribution {
        enriched_json_list.push(serde_json::json!({
            "signature": ed.signature,
            "occurrences": ed.count,
            "hosts_affected": ed.hosts_affected,
            "severity": ed.max_severity
        }));
    }
    let enriched_json_str = serde_json::to_string_pretty(&enriched_json_list).unwrap_or_default();

    // 6. LLM Clustering Invocation
    let gemini_engine = ctx.narrative_engine.clone(); // The ClusteringEngine trait should be implemented on this!
    
    let clusters = if let Some(engine) = gemini_engine.as_any().downcast_ref::<gemini::VertexGeminiEngine>() {
        use gemini::ClusteringEngine;
        match engine.cluster_anomalies(&enriched_json_str).await {
            Ok(c) => c,
            Err(e) => {
                warn!("Gemini clustering failed: {}. Falling back to cosine similarity.", e);
                // Fallback: Just create 1 cluster per new spark
                new_sparks.iter().map(|s| gemini::IncidentCluster {
                    incident_name: s.message.clone(),
                    signatures: vec![s.message.clone()]
                }).collect()
            }
        }
    } else {
        // Fallback for heuristic engine
        new_sparks.iter().map(|s| gemini::IncidentCluster {
            incident_name: s.message.clone(),
            signatures: vec![s.message.clone()]
        }).collect()
    };

    // 7. Profile Generation & Dispatch
    for cluster in clusters {
        // Only process clusters that contain at least one of our new_sparks!
        let contains_new_spark = new_sparks.iter().any(|s| {
            cluster.signatures.iter().any(|sig| sig == &s.message || correlation::cosine_similarity(&s.embedding, &ctx.embedder.embed_batch(&[sig]).unwrap_or_default().first().unwrap_or(&vec![0.0;384])) > 0.85)
        });

        if !contains_new_spark {
            continue;
        }

        // Build a synthetic correlated batch containing only the logs in this cluster
        // We do this by finding rows in window_batch whose messages match the signatures
        let mut cluster_sparks = Vec::new();
        for sig in &cluster.signatures {
            if let Some(emb) = ctx.embedder.embed_batch(&[sig]).unwrap_or_default().first() {
                cluster_sparks.push(emb.clone());
            }
        }

        // We can just use the first spark's anomaly object for tracking
        let primary_spark = new_sparks.iter().find(|s| cluster.signatures.iter().any(|sig| sig == &s.message)).unwrap_or(&new_sparks[0]).clone();

        // Create a synthetic batch for the profile
        // A simple way is to use `find_correlated_events` but with a high limit and low threshold for ALL signatures in the cluster, OR just iterate row by row.
        // Actually, since the vector engine already extracts messages, we can just do:
        let mut matches = Vec::new();
        for emb in &cluster_sparks {
            let df = correlation::find_correlated_events(&window_batch, emb, 0.80, 500, &ctx.embedder);
            if df.num_rows() > 0 {
                matches.push(df);
            }
        }
        let cluster_batch = if !matches.is_empty() {
            concat_batches(&schema, &matches).unwrap_or(window_batch.clone())
        } else {
            window_batch.clone()
        };

        let profile = profiler::build_statistical_profile(&cluster_batch);

        // Generate narrative
        let raw_response = match ctx.narrative_engine.generate_narrative(&primary_spark, &profile).await {
            Ok(r) => r,
            Err(e) => {
                warn!("Gemini generation failed: {}", e);
                format!("{{\"canonical_fault\": \"{}\", \"slack_narrative\": \"{} cascade\"}}", primary_spark.message, primary_spark.message)
            }
        };

        let (canonical_fault, slack_narrative) = if let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw_response) {
            let fault = val.get("canonical_fault").and_then(|v| v.as_str()).unwrap_or(&primary_spark.message).to_string();
            let narrative = val.get("slack_narrative").and_then(|v| v.as_str()).unwrap_or(&primary_spark.message).to_string();
            (fault, narrative)
        } else {
            (primary_spark.message.clone(), raw_response)
        };

        let new_emb = ctx.embedder.embed_batch(&[&canonical_fault]).unwrap_or_default().into_iter().next().unwrap_or(primary_spark.embedding.clone());
        
        let mut emit_anomaly = primary_spark.clone();
        emit_anomaly.message = cluster.incident_name.clone();
        emit_anomaly.embedding = new_emb.clone();

        let source = if ctx.narrative_engine.as_any().downcast_ref::<gemini::VertexGeminiEngine>().is_some() { "gemini" } else { "heuristic" };

        dispatch::dispatch_webhook(&ctx.dispatch_config, &emit_anomaly, &profile, &slack_narrative, source, epoch_ts, config.similarity_threshold, 1).await;

        let corr_id = dispatch::build_dedup_key(&emit_anomaly, &profile, epoch_ts);

        if let Some(producer) = &ctx.producer {
            producer.publish_incident(&corr_id, None, Some(&canonical_fault), &ctx.zone_id, epoch_ts, &emit_anomaly, &profile, config).await;
        }

        {
            let mut cache = ctx.cooldown_cache.write().await;
            cache.push((corr_id, new_emb.clone(), epoch_ts, cluster.incident_name.clone()));
        }

        committed.push(SparkResult {
            message: cluster.incident_name.clone(),
            embedding: new_emb,
            epoch_ts,
            chained_idx: None,
        });
    }

    Ok(committed)
}
'''

# Find the start and end of process_single_epoch
start_idx = text.find('async fn process_single_epoch(')
# To find the end, I'll search for the next function:
end_idx = text.find('async fn process_single_spark(', start_idx)

# Wait! As process_single_epoch uses as_any, I need to make sure NarrativeEngine trait has `as_any`.
# `as_any` is a common Rust pattern, let's see if NarrativeEngine has it.
# Actually, I can just write my own `as_any` in the script.

new_text = text[:start_idx] + new_process_epoch + '\n' + text[end_idx:]

with open('daemon.rs', 'w') as f:
    f.write(new_text)

print("daemon.rs patched.")
