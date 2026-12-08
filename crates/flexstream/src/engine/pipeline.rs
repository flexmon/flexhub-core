//! Pipeline orchestrator — the core engine loop.
//!
//! Coordinates the full lifecycle:
//! 1. Build Source (Kafka, BQ, etc)
//! 2. Build Stage Chain (Generic ETL)
//! 3. Build Sinks (BQ, GCS, Loopback)
//! 4. Executor Loop for 1..N multiplexing

use anyhow::{Context, Result};
use arrow::datatypes::{DataType, Field};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
// ===== 06/25/2025 L2 window flush fix — added `warn` =====
use tracing::{error, info, warn};

use crate::config::pipeline::{PipelineConfig, ResolvedAuth};
// ===== BEGIN 06/25/2025 L2 window flush fix — added StageConfig + collector imports =====
use crate::engine::stage::{StageContext, StageConfig};
// ===== END 06/25/2025 L2 window flush fix =====
use crate::engine::stage_factory::{ExecutorDependencies, build_executor, BuiltExecutor};
// ===== BEGIN 06/25/2025 L2 window flush fix — restore BQ/GCS collector wiring =====
use crate::engine::merge::{MergeCollector, MergeBatch, merge_writer_loop};
// ===== END 06/25/2025 L2 window flush fix =====
use crate::metrics::prometheus::{FlexStreamMetrics, start_health_server};
// ===== BEGIN 06/25/2025 L2 window flush fix — restore BQ/GCS collector wiring =====
use crate::sink::bq_writer::{BqWindowCollector, BqWindowBatch, BqWriterPool, bq_window_writer_loop};
// ===== END 06/25/2025 L2 window flush fix =====
use crate::sink::factory::SinkFactory;
// ===== BEGIN 06/25/2025 L2 window flush fix — restore BQ/GCS collector wiring =====
use crate::sink::gcs_writer::GcsWriter;
// ===== END 06/25/2025 L2 window flush fix =====
// ===== BEGIN 07/23/2026 windowed loopback fix — build ManagedProducers for the flush ticker =====
use crate::engine::stages::lag::CompiledFilter;
use crate::sink::kafka_producer::ManagedProducer;
use flexstream_kafka_client::kafka_auth_provider;
// ===== END 07/23/2026 windowed loopback fix =====
use crate::source::factory::SourceFactory;
use crate::state::{checkpoint::CheckpointWriter, recovery, recovery::normalize_watermark_to_secs};
use crate::transform::lag::LagEntry;
use dashmap::DashMap;

/// Sink dispatch decision — preserved for compatibility with older code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkDispatch {
    pub write_bq: bool,
    pub encode_flex: bool,
    pub write_gcs: bool,
}

impl SinkDispatch {
    pub fn resolve(has_gcs_writer: bool, has_bq_pool: bool, has_bq_collector: bool) -> Self {
        SinkDispatch {
            write_bq: has_bq_pool && !has_bq_collector,
            encode_flex: has_gcs_writer,
            write_gcs: has_gcs_writer,
        }
    }
}

pub async fn run(config: PipelineConfig, auth: ResolvedAuth) -> Result<()> {
    info!(pipeline = %config.name, "Starting FlexStream orchestrator");

    // 1. Setup Metrics & Health Server
    let metrics = Arc::new(FlexStreamMetrics::new(&config.name));
    tokio::spawn(start_health_server(9090, metrics.clone()));

    let partition_count = Arc::new(AtomicUsize::new(0));

    // 2. Checkpoint recovery — must run before source build so recovered Kafka offsets
    //    can be passed to the consumer for accurate seek-on-startup.
    let resolved_stages = config.resolve_stages();

    // Pre-build shared LAG DashMaps (one per unique key-column set) so that:
    //   a) build_executor wires LagStage to these maps instead of fresh ones
    //   b) recovered LAG entries can be inserted here before consuming starts
    let lag_maps: HashMap<String, Arc<DashMap<String, LagEntry>>> = resolved_stages.iter()
        .filter_map(|s| {
            if let crate::engine::stage::StageConfig::Lag { config: lag_cfg } = s {
                let key = lag_cfg.key.join("|");
                Some((key, Arc::new(DashMap::new())))
            } else { None }
        })
        .collect();

    // Hold a separate Arc<GcsWriter> so we can pass it to restore_window_state after
    // build_executor creates the SharedWindowStore.
    let mut ckpt_gcs_arc: Option<Arc<GcsWriter>> = None;

    let (mut checkpoint_writer, recovered_state): (Option<CheckpointWriter>, Option<recovery::RecoveredState>) =
        if let Some(ref ckpt_cfg) = config.checkpoint {
            let gcs_path = ckpt_cfg.resolved_gcs_path(&config.name);
            let ckpt_gcs = Arc::new(GcsWriter::new(&gcs_path).await
                .with_context(|| format!("Failed to init checkpoint GCS writer at {}", gcs_path))?);
            ckpt_gcs_arc = Some(ckpt_gcs.clone());

            let recovered = match recovery::try_recover(&ckpt_gcs, "", ckpt_cfg.max_age_hours, None).await {
                Ok(Some(r)) => {
                    info!(tier = %r.tier, offsets = r.kafka_offsets.len(), lag_keys = r.lag_snapshots.len(), "Checkpoint recovered");
                    metrics.checkpoint_recovery_total.with_label_values(&["recovered"]).inc();
                    metrics.checkpoint_lag_keys.set(r.lag_snapshots.values().map(|v| v.len()).sum::<usize>() as i64);
                    // Populate LAG maps from checkpoint — they're pre-wired into the
                    // LagStages that build_executor will create below.
                    for (lag_key, entries) in &r.lag_snapshots {
                        if let Some(map) = lag_maps.get(lag_key) {
                            for (entity_key, lag_entry) in entries {
                                map.insert(entity_key.clone(), lag_entry.clone());
                            }
                        }
                    }
                    Some(r)
                }
                Ok(None) => {
                    info!("No checkpoint found — cold start");
                    metrics.checkpoint_recovery_total.with_label_values(&["cold_start"]).inc();
                    None
                }
                Err(e) => {
                    warn!(error = %e, "Checkpoint recovery failed — cold start");
                    metrics.checkpoint_recovery_total.with_label_values(&["cold_start"]).inc();
                    None
                }
            };

            let mut writer = CheckpointWriter::new(&config.name, "", ckpt_gcs);
            writer.hydrate_and_prune().await;
            (Some(writer), recovered)
        } else {
            (None, None)
        };

    // ─── Kafka consumer startup decision tree ─────────────────────────────────────
    //
    // Decision is based on two things only:
    //   1. startup_mode — what does the operator want? (freshness vs completeness)
    //   2. event_time_lag — how far behind real-time are the checkpoint offsets?
    //
    // event_time_lag = now() - event_time_watermark. The watermark is the
    // min(per-partition max_event_time) recorded at checkpoint time.
    //   None (checkpoint predating the watermark field) → treated as stale (u64::MAX).
    //
    // | startup_mode    | event_time_lag       | Behavior                   | Guarantee     |
    // |-----------------|----------------------|----------------------------|---------------|
    // | latest-offset   | ≤ max_replay_seconds | seek to checkpoint offsets | at-least-once |
    // | latest-offset   | > max_replay_seconds | seek to End                | at-most-once  |
    // | earliest-offset | any                  | seek to checkpoint offsets | at-least-once |
    //
    // This is exit-type agnostic: OOMKill, SIGTERM, AutoTuner, consumer error — none
    // of it matters, only the actual offset freshness does. That is why it does not
    // key off shutdown_cause/shutdown_trigger, which the checkpoint also records.
    //
    // Kafka committed offsets are intentionally NOT used as a fallback for
    // latest-offset + stale watermark. Committed offsets reflect where the consumer
    // *was* at crash time — if the watermark is stale the consumer was already behind,
    // so they are equally stale. Seeking to End is the only way to honour the
    // freshness preference that latest-offset declares.
    //
    // WHY THIS EXISTS: without it a stale checkpoint replays without bound. A pod that
    // dies while behind recovers offsets from before it fell over, cannot catch up
    // before dying again, and therefore never writes a fresh checkpoint — so every
    // restart replays from the same frozen point and the backlog only grows. Observed
    // on level2-ipfix-hostname-metrics-apac-bq 2026-09-20/21: one OOM at the traffic
    // peak turned into an 8-hour silent outage, 86 restarts, zero rows, clean logs.
    // The guard converts that into a ~1 minute gap that self-heals.
    // ──────────────────────────────────────────────────────────────────────────────
    // Topic and startup mode of every active source, primary first — the same
    // order KafkaSource spawns its consumers in.
    use crate::config::pipeline::StartupMode;
    let union_active = config.union_enabled && !config.union_sources.is_empty();
    let mut source_modes: Vec<(&str, bool)> = vec![(
        config.source.topic_id.as_str(),
        config.source.startup_mode == StartupMode::LatestOffset,
    )];
    if union_active {
        source_modes.extend(config.union_sources.iter()
            .map(|u| (u.topic_id.as_str(), u.startup_mode == StartupMode::LatestOffset)));
    }
    // Latest-offset sources with their own max_replay_seconds, for the
    // per-source staleness check (CPENG-1372).
    let mut latest_sources: Vec<(&str, u64)> = Vec::new();
    if config.source.startup_mode == StartupMode::LatestOffset {
        latest_sources.push((config.source.topic_id.as_str(), config.source.max_replay_seconds));
    }
    if union_active {
        latest_sources.extend(config.union_sources.iter()
            .filter(|u| u.startup_mode == StartupMode::LatestOffset)
            .map(|u| (u.topic_id.as_str(), u.max_replay_seconds)));
    }
    // Per-topic seek lists. A topic left out of this map falls back to its
    // startup_mode (seek to End for latest-offset).
    let recovered_kafka_offsets: HashMap<String, Vec<(i32, i64)>> = match recovered_state.as_ref() {
        Some(r) if !r.kafka_offsets.is_empty() || !r.kafka_topic_offsets.is_empty() => {
            let topics: Vec<&str> = source_modes.iter().map(|(t, _)| *t).collect();
            let mut by_topic = recovery::offsets_by_topic(&r.kafka_topic_offsets, &r.kafka_offsets, &topics);
            if !latest_sources.is_empty() && !r.kafka_topic_watermarks.is_empty() {
                // Per-source staleness: only the stale partitions seek to End;
                // fresh sources replay from their checkpoint offsets.
                let now_secs = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                let dropped = recovery::drop_stale_partitions(
                    &mut by_topic, &r.kafka_topic_watermarks, &latest_sources, now_secs);
                if dropped.is_empty() {
                    info!(topics = by_topic.len(), "latest-offset — all sources fresh, replaying from checkpoint offsets");
                } else {
                    for (topic, partition, lag) in &dropped {
                        warn!(topic = %topic, partition, event_time_lag = lag,
                            "latest-offset — source checkpoint too stale, seeking this partition to End");
                    }
                    metrics.checkpoint_recovery_total.with_label_values(&["stale_seek_end_source"])
                        .inc_by(dropped.len() as u64);
                    info!(topics = by_topic.len(), stale_partitions = dropped.len(),
                        "latest-offset — fresh sources replaying from checkpoint offsets");
                }
            } else if source_modes.iter().any(|(_, latest)| *latest) {
                // Checkpoint written before per-source watermarks: job-wide decision.
                let event_time_lag: u64 = match r.event_time_watermark {
                    // NOTE the watermark is stored in whatever unit the source produced:
                    // seconds for L1 pipelines, milliseconds for L2 (kafka_source.rs sets
                    // the batch epoch from `timestamp_ms`). Normalise HERE rather than at
                    // the write site, because checkpoints already on disk are in the old
                    // unit and must keep working across the upgrade. Comparing a
                    // millisecond watermark against a second-based `now` yields a negative
                    // difference that clamps to 0 — i.e. "perfectly fresh" — which would
                    // make this whole guard a silent no-op.
                    Some(wm) => {
                        let wm_secs = normalize_watermark_to_secs(wm);
                        let now_secs = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs() as i64;
                        (now_secs - wm_secs).max(0) as u64
                    }
                    None => u64::MAX,
                };
                if event_time_lag <= config.source.max_replay_seconds {
                    info!(
                        topics = by_topic.len(),
                        event_time_lag,
                        max_replay_seconds = config.source.max_replay_seconds,
                        "latest-offset — watermark fresh, replaying from checkpoint offsets"
                    );
                } else {
                    // Too stale. Dropping a latest-offset topic here keeps
                    // seek_to_latest for it, so kafka_consumer.rs seeks it to End.
                    // earliest-offset topics keep their offsets: completeness first.
                    warn!(
                        event_time_lag,
                        max_replay_seconds = config.source.max_replay_seconds,
                        "latest-offset — checkpoint offsets too stale, seeking to End"
                    );
                    metrics.checkpoint_recovery_total.with_label_values(&["stale_seek_end"]).inc();
                    for (topic, latest) in &source_modes {
                        if *latest {
                            by_topic.remove(*topic);
                        }
                    }
                }
            } else {
                // earliest-offset: completeness first — replay however far behind we are.
                info!(
                    topics = by_topic.len(),
                    "earliest-offset — replaying from checkpoint offsets"
                );
            }
            by_topic
        }
        _ => HashMap::new(),
    };

    // 3. Build Source — consumer spawns with recovered offsets so it seeks to the
    //    exact Kafka positions from the checkpoint rather than earliest/latest.
    let mut source = SourceFactory::build(&config, &auth, partition_count.clone(), metrics.clone(), recovered_kafka_offsets).await
        .context("Failed to build SourceFactory")?;

    // ===== BEGIN 06/25/2025 L2 window flush fix =====
    // Detect windowed-aggregation (L2) pipelines. These collapse windowing into an
    // `AggregateStage` (see stage_factory.rs) whose output is delivered by a background
    // flush ticker through the BQ/GCS collectors below — NOT through the per-batch sink
    // multiplexing. `AggregateStage::process()` returns no batches, so the per-batch
    // BqSink/FlexFormatSink would never receive data and must be skipped (mirrors the
    // `SinkDispatch::write_bq = has_bq_pool && !has_bq_collector` intent).
    // `uses_window_agg` is the exact inverse of stage_factory's `is_raw`, so it is true
    // iff an AggregateStage is actually built — non-windowed (L1) and raw-window
    // (incident) pipelines evaluate to false and are completely unaffected.
    // resolved_stages already built above for LAG map pre-allocation; reuse here.
    let uses_window_agg = resolved_stages.iter().any(|s| matches!(
        s,
        StageConfig::WindowAssign { window, aggregations, .. }
            if !aggregations.is_empty() || !window.group_by.is_empty()
    ));
    // ===== END 06/25/2025 L2 window flush fix =====

    // 4. Build Sinks
    // 06/25/2025 L2 window flush fix — pass `uses_window_agg` (added trailing arg).
    let sinks = SinkFactory::build_sinks(&config, partition_count.clone(), metrics.clone(), &auth.username, &auth.password, uses_window_agg).await
        .context("Failed to build SinkFactory")?;

    // ===== Manifest guarantee: EVERY flex dataset gets a manifest at job start =====
    // A `<table>.manifest.json` is required for FlexDB (and pyFlex) to discover a
    // dataset. Write/verify it here — at startup, for BOTH windowed (L2) and
    // non-windowed (L1) pipelines, and for merged or per-partition output — so no
    // output path can produce shards without a manifest. `from_config` derives the
    // full column schema from the output config; `write_to_gcs` creates it if
    // missing (e.g. accidentally deleted), overwrites on schema drift, and skips if
    // identical — so it self-heals on every job start. This is the single source of
    // truth for manifest generation (merge.rs only does additive column backfill).
    if let Some(ref bucket) = config.output.gcs_bucket {
        if crate::config::pipeline::OutputConfig::FLEX_FORMATS.contains(&config.output.format.as_str()) {
            let manifest_gcs = crate::sink::gcs_writer::GcsWriter::new(bucket).await
                .context("Failed to open output location for manifest write")?;
            // Single-table pipelines resolve the table to the pipeline name — mirrors
            // aggregate.rs's `table_name.unwrap_or_else(|| pipeline_name)` and the
            // non-windowed sink's fallback, so the manifest's filePattern matches the
            // shard filenames both paths produce.
            let manifest_table = config.name.clone();
            let default_mcfg = crate::config::pipeline::ManifestConfig {
                live_ttl: "2h".to_string(),
                merged_interval: "1h".to_string(),
                merged_ttl: "48h".to_string(),
                base: None,
            };
            let mcfg = config.output.manifest.as_ref().unwrap_or(&default_mcfg);
            let manifest = crate::sink::manifest::StreamingManifest::from_config(
                &config.name,
                &manifest_table,
                &config.output,
                mcfg,
                None,
            );
            match manifest.write_to_gcs(&manifest_gcs, &manifest_table).await {
                Ok(()) => info!(
                    table = %manifest_table,
                    columns = manifest.columns.len(),
                    "Streaming manifest written/verified at startup"
                ),
                Err(e) => warn!(
                    error = %e, table = %manifest_table,
                    "Failed to write streaming manifest at startup — FlexDB may not discover this dataset"
                ),
            }
        }
    }

    // 5. Named state tables: declare them all, then fill the refresh-owned ones
    // (a failed first load is fatal, as for inline enrich). Stage factories
    // resolve table names from the registry when the stages are built.
    let state_tables = Arc::new(
        crate::state::table::StateTableRegistry::build(&config.state_tables).context("Invalid state_tables")?,
    );
    state_tables.start_refreshes().await?;

    // 5. Build Stages
    let mut deps = ExecutorDependencies {
        gcs_writer: None,
        bq_writer_pool: None,
        lookup_tables: HashMap::new(),
        temporal_lookup_tables: HashMap::new(),
        partition_count: partition_count.clone(),
        ff3_cipher: None,
        lag_maps: lag_maps.clone(),
        state_tables: state_tables.clone(),
    };
    
    // ===== BEGIN 06/24/2026 ff3 cipher =====
    // Resolve the FF3-1 cipher once at startup.
    // `ff3.key_secret` is a GCP Secret Manager resource name whose payload is
    // JSON `{"key":"<hex>","tweak":"<hex>"}` — resolved the same way auth
    // credentials are (see AuthConfig::resolve_credentials). Top-level `ff3:`
    // takes precedence over legacy `processing.ff3:`.
    let ff3_cfg = config.ff3.as_ref()
        .or_else(|| config.processing.as_ref().and_then(|p| p.ff3.as_ref()));
    if let Some(ff3) = ff3_cfg {
        let secret_json = flexstream_kafka_client::secret_resolver()
            .get_secret(&ff3.key_secret)
            .await
            .with_context(|| format!("Failed to fetch FF3 key secret '{}'", ff3.key_secret))?;
        let payload: serde_json::Value = serde_json::from_str(&secret_json)
            .context("FF3 key secret is not valid JSON (expected {\"key\":\"<hex>\",\"tweak\":\"<hex>\"})")?;
        let key = payload["key"].as_str()
            .context("FF3 key secret JSON missing string field 'key'")?;
        let tweak = payload["tweak"].as_str()
            .context("FF3 key secret JSON missing string field 'tweak'")?;
        let cipher = crate::transform::ff3_cipher::Ff3Cipher::new(key, tweak, &ff3.alphabet, ff3.min_length)
            .context("Failed to create FF3 cipher")?;
        info!(secret = %ff3.key_secret, "FF3 cipher initialized");
        deps.ff3_cipher = Some(Arc::new(cipher));
    }
    // ===== END 06/24/2026 ff3 cipher =====
    // 5. Load pre-enrichment dimension tables from BQ
    let lookup_tables = crate::engine::dimension_factory::DimensionFactory::build_lookup_tables(&config).await?;
    deps.lookup_tables = lookup_tables;

    // ===== BEGIN 06/25/2026 stream join =====
    // 5b. Stream-join bridge — register a lookup table for every *stream* join
    // (fed by a secondary `sources:` entry). Kept in a separate module so the
    // BQ-dimension path above is untouched. Non-clobbering: dimension tables
    // registered in step 5 always win on an alias collision.
    for (alias, lt) in crate::engine::stream_join::build_stream_join_tables(&resolved_stages, &config.output) {
        deps.lookup_tables.entry(alias).or_insert(lt);
    }
    // ===== END 06/25/2026 stream join =====

    // ===== BEGIN 08/03/2026 temporal join feed =====
    // 5b'. Temporal-join bridge — register an (empty) TemporalLookupTable for every
    // `temporal_join` stage BEFORE build_executor, which the stage factory looks up by
    // alias and hard-errors on if missing. Ingestion (5c') populates the same Arc at
    // runtime. No-op for pipelines without a temporal join.
    for (alias, tlt) in crate::engine::stream_join::build_temporal_join_tables(&resolved_stages, &config.output) {
        deps.temporal_lookup_tables.entry(alias).or_insert(tlt);
    }
    // ===== END 08/03/2026 temporal join feed =====

    let BuiltExecutor { executor: stage_chain, window_build_info, shared_slot_state, shared_direct_state } =
        build_executor(&resolved_stages, &config, &deps)
        .context("Failed to build StageChainExecutor")?;

    // Shared slot/direct state (slot_window_state_update / direct_state_update /
    // state_enrich): save it with every checkpoint and load it back on restart, so
    // state-enriched fields don't go NULL until each key reports again (CPENG-1261).
    // Jobs without those stages have empty maps, so no file is written or read.
    if let Some(ref mut writer) = checkpoint_writer {
        writer.attach_shared_state(Arc::clone(&shared_slot_state), Arc::clone(&shared_direct_state));
    }
    if let (Some(ref recovered), Some(ref gcs)) = (&recovered_state, &ckpt_gcs_arc) {
        if let Some(ref path) = recovered.shared_state_path {
            if let Err(e) = recovery::restore_shared_state(
                gcs, path, &shared_slot_state, &shared_direct_state, config.shared_state_ttl_secs,
            ).await {
                warn!(error = %e, "Shared state restore failed — state-enriched fields stay NULL until keys report again");
            }
        }
    }

    // Restore window state from checkpoint after build_executor has created the SharedWindowStore.
    // Only Tier 2 (SIGTERM) checkpoints include window state; Tier 1 (boundary) does not.
    if let (Some(ref wbi), Some(ref recovered), Some(ref gcs)) =
        (&window_build_info, &recovered_state, &ckpt_gcs_arc)
    {
        if let Some(ref win_path) = recovered.window_state_path {
            match recovery::restore_window_state(gcs, win_path, &wbi.store).await {
                Ok(groups) => {
                    metrics.checkpoint_window_groups.set(groups as i64);
                    info!(groups, "Window state restored from checkpoint");
                }
                Err(e) => warn!(error = %e, "Window state restore failed — starting fresh"),
            }
        }
        // Text Last/First (e.g. source_type), Mid and COUNT DISTINCT state the
        // window MFB can't hold (CPENG-1281). Must follow the window restore.
        if let Some(ref extras_path) = recovered.window_extras_path {
            if let Err(e) = recovery::restore_window_extras(gcs, extras_path, &wbi.store).await {
                warn!(error = %e, "Window extras restore failed — rows from restored windows will have NULL text columns and reset Mid / COUNT DISTINCT");
            }
        }
        // Deliberately gated on key_watermark: only per-key closing emits
        // groups early, so only those jobs write an emitted-key list.
        if let Some(ref emitted_path) = recovered.emitted_state_path {
            if let Err(e) = recovery::restore_emitted_state(gcs, emitted_path, &wbi.store).await {
                warn!(error = %e, "Emitted keys restore failed — groups emitted before the restart may be emitted again");
            }
        }
    }

    // ===== BEGIN 06/25/2026 stream join =====
    // 5c. Start secondary-source consumers that populate the stream-join lookup
    // tables at runtime. No-op for pipelines without additional `sources:`.
    crate::engine::stream_join::spawn_stream_join_ingestion(&config, &auth, &deps.lookup_tables, metrics.clone())
        .await
        .context("Failed to start stream-join ingestion")?;
    // ===== END 06/25/2026 stream join =====

    // ===== BEGIN 08/03/2026 temporal join feed =====
    // 5c'. Start secondary-source consumers (with replay-on-startup) that populate the
    // temporal lookup tables at runtime. No-op for pipelines without a temporal join.
    crate::engine::stream_join::spawn_temporal_join_ingestion(&config, &auth, &deps.temporal_lookup_tables, metrics.clone())
        .await
        .context("Failed to start temporal-join ingestion")?;
    // ===== END 08/03/2026 temporal join feed =====

    // ===== BEGIN 06/25/2025 L2 window flush fix =====
    // ── L2 windowed-aggregation output wiring ────────────────────────────────
    // The AggregateStage flush ticker (engine/stages/aggregate.rs) delivers each
    // closed window to BigQuery via `bq_window_collector` and to GCS via
    // `merge_collector`. These handles live in the StageContext the ticker captures
    // at `init()` time. Without them every flushed window is silently dropped — the
    // pod consumes forever, window state grows until it OOMs, and nothing reaches
    // BQ/GCS. (Both the collector wiring and the `init()` call were lost in the 2.0.x
    // engine refactor; restored here to match release-1.7.0 behavior.)
    let mut merge_collector: Option<MergeCollector> = None;
    let mut bq_window_collector: Option<BqWindowCollector> = None;
    // ===== BEGIN 07/23/2026 windowed loopback fix =====
    // Kafka loopback producers for the windowed path. The AggregateStage flush
    // ticker publishes each closed window to Kafka via `ctx.loopback_map`
    // (engine/stages/aggregate.rs step 4b). SinkFactory only builds loopback
    // KafkaSinks for the NON-windowed path (AggregateStage returns no batches, so
    // those per-batch sinks never fire). Without wiring the map here, windowed
    // pipelines silently publish nothing to their loopback topic. Keyed by
    // `loopback.table` (fan-out routing) or "__passthrough__" for the common
    // single-output case, matching the lookup in aggregate.rs.
    let mut loopback_entries: HashMap<String, Vec<(Arc<ManagedProducer>, Option<CompiledFilter>)>> = HashMap::new();
    // ===== END 07/23/2026 windowed loopback fix =====

    if uses_window_agg {
        // BigQuery: one writer task per `writer_parallelism`, round-robin routed.
        if let Some(ref bq_cfg) = config.output.bq_sink {
            if bq_cfg.enabled {
                let n_writers = bq_cfg.writer_parallelism.max(1);
                let per_writer_capacity = (bq_cfg.channel_capacity / n_writers).max(1);
                // Prefer an explicit bq_sink.partition_field (composable-windowing pipelines
                // where the window timestamp differs from the source watermark, e.g. bucket_ts);
                // otherwise fall back to the source event watermark.
                let watermark_field = bq_cfg.partition_field.clone()
                    .or_else(|| config.source.event_watermark.clone());
                let cluster_fields: Vec<String> = config.output.static_columns.iter()
                    .filter(|c| c.col_type.contains("dict") || c.col_type.contains("enum") || c.col_type.contains("string"))
                    .map(|c| c.name.clone())
                    .collect();

                let mut senders = Vec::with_capacity(n_writers);
                for writer_id in 0..n_writers {
                    match BqWriterPool::new(bq_cfg.clone(), watermark_field.clone(), cluster_fields.clone()).await {
                        Ok(pool) => {
                            let (tx, rx) = tokio::sync::mpsc::channel::<BqWindowBatch>(per_writer_capacity);
                            let metrics_bq = metrics.clone();
                            tokio::spawn(async move { bq_window_writer_loop(rx, pool, metrics_bq).await; });
                            senders.push(tx);
                        }
                        Err(e) => warn!(error = %e, writer_id, "Failed to initialize BQ window writer pool — skipping this writer"),
                    }
                }

                if senders.is_empty() {
                    warn!("All BQ window writer pools failed to initialize — BQ output disabled");
                } else {
                    info!(n_writers = senders.len(), per_writer_capacity, "BQ window writer tasks spawned");
                    bq_window_collector = Some(BqWindowCollector::new_parallel(senders));
                }
            }
        }

        // GCS: single-file shard merge writer (mirrors SinkFactory's per-batch path).
        if config.output.merge_partitions {
            if let Some(ref bucket) = config.output.gcs_bucket {
                let output_format = crate::sink::flex_encoder::ShardOutput::from_output_config(&config.output)?;
                let compress_str = config.output.compress.to_lowercase();
                let compress = compress_str == "true" || compress_str == "gzip";
                let declared_columns = config.output.declared_columns();

                let (merge_tx, merge_rx) = tokio::sync::mpsc::channel::<MergeBatch>(256);
                let merge_gcs = Arc::new(GcsWriter::new(bucket).await?);
                let merge_pipeline = config.name.clone();
                let merge_partition_count = partition_count.clone();
                let merge_shard_period = config.output.shard_period_secs();
                let merge_metrics = metrics.clone();
                let merge_late_records = config.output.late_records_enabled();
                // Per-key windows send data-only rows up to a whole window
                // (+ tolerance) before the completion signal; let the merge
                // wait that long instead of the 2× shard-period timeout.
                // Stays 0 unless a window has `key_watermark`, and 0 is what
                // keeps merge_writer_loop on its original behaviour for every
                // other job (see `per_key` in merge.rs). Keep it 0 for them.
                let merge_data_only_timeout = config.stages.iter()
                    .filter_map(|st| match st {
                        StageConfig::WindowAssign { window, .. }
                            if window.key_watermark.is_some() =>
                        {
                            Some(window.size_secs()
                                + window.watermark_tolerance_secs().max(0) as u64
                                + window.slide_secs()
                                + 2 * merge_shard_period)
                        }
                        _ => None,
                    })
                    .max()
                    .unwrap_or(0);
                // Several epochs per shard (GFB, MFB, H3F, DGF): assemble epochs into one file.
                let merge_multi_epoch = crate::engine::merge::MultiEpochShards::from_output_config(&config.output);

                // Manifest is written once, unconditionally, right after sinks are
                // built (see "Manifest guarantee" above) — covering this windowed
                // path too. merge.rs still does additive per-column backfill.

                tokio::spawn(async move {
                    merge_writer_loop(
                        merge_rx,
                        merge_gcs,
                        output_format,
                        compress,
                        merge_pipeline,
                        merge_partition_count,
                        merge_shard_period,
                        merge_metrics,
                        None,
                        declared_columns,
                        merge_late_records,
                        merge_data_only_timeout,
                        merge_multi_epoch,
                    )
                    .await;
                });

                merge_collector = Some(MergeCollector::new(merge_tx));
            }
        }

        // ===== BEGIN 07/23/2026 windowed loopback fix =====
        // Kafka loopbacks — build one ManagedProducer per `loopback:` entry so the
        // AggregateStage flush ticker can publish closed windows. Mirrors the
        // non-windowed loopback path in sink/factory.rs (skipped for windowed pipes).
        for loopback in &config.loopback {
            let mut lb_conn = kafka_auth_provider().resolve(&loopback.target(&auth)).await?;
            let lb_config = loopback.client_config(&lb_conn.connection_config);
            let lb_oauth = lb_conn.build_context();

            let producer = ManagedProducer::new(
                &lb_config,
                &loopback.topic_id,
                &loopback.topic_name,
                lb_oauth,
                loopback.avro_schema_path.as_deref(),
                lb_conn.schema_registry_url.as_deref(),
                loopback.timestamp_columns.clone(),
            ).await?;

            let filter = loopback.filter.as_ref().and_then(|f| CompiledFilter::parse(f));
            let key = loopback.table.clone().unwrap_or_else(|| "__passthrough__".to_string());
            info!(topic = %loopback.topic_name, key = %key, "Windowed loopback producer wired to aggregate flush ticker");
            loopback_entries.entry(key).or_default().push((Arc::new(producer), filter));
        }
        // ===== END 07/23/2026 windowed loopback fix =====
    }

    // ===== 07/23/2026 windowed loopback fix — shared map carried into every StageContext =====
    let loopback_map = Arc::new(loopback_entries);

    // Initialize the stage chain BEFORE consuming. This spawns the AggregateStage
    // flush ticker and runs any per-stage `init()` (dimension loads, etc.). The
    // ticker clones this context, so it MUST carry the collectors built above.
    let init_ctx = StageContext {
        metrics: metrics.clone(),
        avro_schema: None,
        arrow_schema: None,
        lag_states: vec![],
        lookup_tables: HashMap::new(),
        partition: 0,
        merge_collector: merge_collector.clone(),
        loopback_map: loopback_map.clone(),
        bq_window_collector: bq_window_collector.clone(),
    };
    // Seed stage state from snapshots first so each stage's init() sees it.
    if let Some(ref bootstrap) = config.state_bootstrap {
        crate::state::bootstrap::run_state_bootstrap(bootstrap, &stage_chain, &state_tables)
            .await
            .context("state_bootstrap failed")?;
    }
    stage_chain.init(&init_ctx).await.context("Stage chain init failed")?;
    // ===== END 06/25/2025 L2 window flush fix =====

    // ── Per-partition tracking for checkpoint writes ──
    // Populated on every batch; read at boundary checkpoint time and shutdown.
    // Offsets are keyed by (topic, partition): union jobs read several topics
    // that all have a partition 0, and keying by partition alone let them
    // overwrite each other, losing data on every restart (CPENG-1189).
    let shared_offsets: Arc<DashMap<(Arc<str>, i32), i64>> = Arc::new(DashMap::new());
    let primary_topic: Arc<str> = Arc::from(config.source.topic_id.as_str());
    // (primary-only legacy offsets, all topic offsets) for a checkpoint write.
    // The legacy list keeps an older image that's rolled back onto this
    // checkpoint seeking its primary consumer correctly.
    let snapshot_offsets = |offsets: &DashMap<(Arc<str>, i32), i64>| {
        let mut legacy: Vec<(i32, i64)> = Vec::new();
        let mut by_topic: Vec<crate::state::checkpoint::TopicOffset> = Vec::new();
        for e in offsets.iter() {
            let ((topic, partition), offset) = (e.key(), *e.value());
            if *topic == primary_topic {
                legacy.push((*partition, offset));
            }
            by_topic.push((topic.to_string(), *partition, offset));
        }
        (legacy, by_topic)
    };
    let shared_watermarks: Arc<DashMap<i32, i64>> = Arc::new(DashMap::new());
    // Event-time watermark per (topic, partition) for the per-source restart
    // staleness check (CPENG-1372). `shared_watermarks` above is keyed by
    // partition only, so in union jobs every source overwrites partition 0;
    // it is kept as is because `evict_state` reads it.
    let source_watermarks: Arc<DashMap<(Arc<str>, i32), i64>> = Arc::new(DashMap::new());
    let snapshot_watermarks = |wms: &DashMap<(Arc<str>, i32), i64>| -> Vec<crate::state::checkpoint::TopicOffset> {
        wms.iter().map(|e| (e.key().0.to_string(), e.key().1, *e.value())).collect()
    };

    // 6. Signal Handling — inline in executor loop so SIGTERM can set sigterm_received
    // before the checkpoint write. SIGINT is handled identically (no checkpoint distinction needed).
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut sigterm_received = false;

    // Boundary checkpoint every 60s when checkpointing is configured; otherwise tick
    // at a very long interval so the select arm compiles without branching complexity.
    let checkpoint_interval_secs = if checkpoint_writer.is_some() { 60u64 } else { u64::MAX / 2_000_000_000 };
    let mut checkpoint_interval = tokio::time::interval(
        tokio::time::Duration::from_secs(checkpoint_interval_secs)
    );
    checkpoint_interval.tick().await; // consume the immediate first tick

    // State eviction every 60s, independent of checkpointing.
    //
    // `Stage::evict_state` had no production caller: `StageChainExecutor::evict_state`
    // existed but nothing in the executor invoked it, so `table_join`, `lag`,
    // `array_collect`, `stateful_pivot` and `log_anomaly` all buffered per-key state
    // for the process lifetime and their `state_ttl` settings did nothing. A pipeline
    // with high key churn leaked until the pod was OOM-killed.
    //
    // The argument is the *event-time* watermark (the minimum across partitions, so a
    // lagging partition never has its state evicted early), not wall clock. Each stage
    // subtracts its own `state_ttl` from it.
    let mut evict_interval = tokio::time::interval(tokio::time::Duration::from_secs(60));
    evict_interval.tick().await; // consume the immediate first tick

    info!("Pipeline initialized, starting abstract orchestration loop");

    // 7. Executor Loop
    loop {
        tokio::select! {
            _ = sigterm.recv() => {
                info!("SIGTERM received — initiating graceful shutdown with checkpoint");
                sigterm_received = true;
                break;
            }
            _ = sigint.recv() => {
                info!("SIGINT received — initiating graceful shutdown");
                break;
            }
            _ = checkpoint_interval.tick(), if checkpoint_writer.is_some() => {
                if let Some(ref mut ckpt_writer) = checkpoint_writer {
                    let epoch = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs() as i64;
                    let (kafka_offsets, kafka_topic_offsets) = snapshot_offsets(&shared_offsets);
                    ckpt_writer.set_topic_watermarks(snapshot_watermarks(&source_watermarks));
                    let min_watermark: Option<i64> = shared_watermarks.iter()
                        .map(|e| *e.value())
                        .min();
                    let lag_snapshot: HashMap<String, Vec<(String, LagEntry)>> = lag_maps.iter()
                        .map(|(k, m)| (k.clone(), m.iter().map(|e| (e.key().clone(), e.value().clone())).collect()))
                        .collect();
                    match ckpt_writer.write_boundary_snapshot(
                        epoch,
                        &lag_snapshot,
                        &HashMap::new(),
                        &kafka_offsets,
                        &kafka_topic_offsets,
                        min_watermark,
                    ).await {
                        Ok(stats) => {
                            metrics.checkpoint_bytes.with_label_values(&["boundary"]).observe(stats.total_bytes as f64);
                            metrics.checkpoint_latency_ms.with_label_values(&["boundary"]).observe(stats.total_ms as f64);
                            metrics.checkpoint_total.with_label_values(&["boundary", "ok"]).inc();
                            info!(bytes = stats.total_bytes, "Periodic boundary checkpoint complete");
                        }
                        Err(e) => {
                            metrics.checkpoint_total.with_label_values(&["boundary", "error"]).inc();
                            warn!(error = %e, "Periodic boundary checkpoint failed");
                        }
                    }
                }
            }
            _ = evict_interval.tick() => {
                // No batch has ever arrived — there is no watermark to evict against,
                // and evicting against 0 would be evicting against the epoch.
                if let Some(min_watermark) = shared_watermarks.iter().map(|e| *e.value()).min() {
                    stage_chain.evict_state(min_watermark);
                    // shared_state_ttl_secs was documented but never applied, so the
                    // shared maps only grew; 0 keeps that (no eviction).
                    if config.shared_state_ttl_secs > 0 {
                        let cutoff = recovery::normalize_watermark_to_secs(min_watermark)
                            - config.shared_state_ttl_secs as i64;
                        let (slot_evicted, direct_evicted) = crate::state::shared_state::evict_shared_state(
                            &shared_slot_state, &shared_direct_state, cutoff,
                        );
                        if slot_evicted + direct_evicted > 0 {
                            info!(slot_evicted, direct_evicted, slot_keys = shared_slot_state.len(),
                                direct_keys = shared_direct_state.len(), "Shared state TTL eviction");
                        }
                    }
                }
                // State-table TTLs are wall clock (row write time), so they run
                // even before the first batch.
                state_tables.evict_stale();
            }
            res = source.next_batch() => {
                match res {
                    Ok(Some(batch)) => {
                        let partition = batch.partition;
                        let source_index = batch.source_index;
                        let num_rows = batch.batch.batch.num_rows();

                        // Track per-partition offset and event-time watermark for checkpoints
                        shared_offsets.insert((batch.topic.clone(), partition), batch.offset);
                        shared_watermarks.insert(partition, batch.batch.epoch);
                        source_watermarks.insert((batch.topic.clone(), partition), batch.batch.epoch);

                        let mut guard = crate::metrics::batch_guard::BatchMetricsGuard::new(metrics.clone(), partition);
                        guard.set_event_time(batch.batch.epoch);

                        metrics.records_consumed
                            .with_label_values(&[&partition.to_string(), &source_index.to_string()])
                            .inc_by(num_rows as u64);

                        let ctx = StageContext {
                            metrics: metrics.clone(),
                            avro_schema: None,
                            arrow_schema: None,
                            lag_states: vec![],
                            lookup_tables: HashMap::new(),
                            partition,
                            // ===== 06/25/2025 L2 window flush fix — was `None`; carry collectors =====
                            merge_collector: merge_collector.clone(),
                            // ===== 07/23/2026 windowed loopback fix — was empty; carry producers =====
                            loopback_map: loopback_map.clone(),
                            bq_window_collector: bq_window_collector.clone(),
                        };

                        let output_batches = match stage_chain.execute(batch.batch, &ctx).await {
                            Ok(b) => b,
                            Err(e) => {
                                error!(error = %e, "Pipeline execution failed");
                                guard.finish();
                                continue;
                            }
                        };

                        // 1..N Sink Multiplexing
                        for output_batch in output_batches {
                            for sink in &sinks {
                                if let Err(e) = sink.write(&output_batch, partition).await {
                                    error!(error = %e, "Sink write failed");
                                }
                            }
                        }

                        guard.finish();
                    }
                    Ok(None) => {
                        info!("Source stream ended");
                        break;
                    }
                    Err(e) => {
                        error!(error = %e, "Source next_batch failed");
                        break;
                    }
                }
            }
        }
    }
    
    // Write shutdown checkpoint before flushing sinks
    if let Some(ref mut ckpt_writer) = checkpoint_writer {
        let epoch = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let (kafka_offsets, kafka_topic_offsets) = snapshot_offsets(&shared_offsets);
        ckpt_writer.set_topic_watermarks(snapshot_watermarks(&source_watermarks));
        let min_watermark: Option<i64> = shared_watermarks.iter()
            .map(|e| *e.value())
            .min();

        let tier = if sigterm_received { "sigterm" } else { "boundary" };
        let lag_snapshot: HashMap<String, Vec<(String, LagEntry)>> = lag_maps.iter()
            .map(|(k, m)| (k.clone(), m.iter().map(|e| (e.key().clone(), e.value().clone())).collect()))
            .collect();
        let ckpt_result = if sigterm_received {
            if let Some(wbi) = window_build_info.as_ref() {
                wbi.store.stop_flushing().await;
            }
            let (window_snapshot, n_group_cols) = window_build_info.as_ref()
                .map(|wbi| (Some(wbi.store.snapshot_windows()), wbi.n_group_cols))
                .unwrap_or((None, 0));
            ckpt_writer.write_sigterm_snapshot(
                &lag_snapshot,
                &HashMap::new(),
                &kafka_offsets,
                &kafka_topic_offsets,
                window_snapshot.as_ref().map(|v| v as _),
                n_group_cols,
                "sigterm",
                "rollout_restart",
                min_watermark,
            ).await
        } else {
            ckpt_writer.write_boundary_snapshot(
                epoch,
                &lag_snapshot,
                &HashMap::new(),
                &kafka_offsets,
                &kafka_topic_offsets,
                min_watermark,
            ).await
        };

        match ckpt_result {
            Ok(stats) => {
                metrics.checkpoint_bytes.with_label_values(&[tier]).observe(stats.total_bytes as f64);
                metrics.checkpoint_latency_ms.with_label_values(&[tier]).observe(stats.total_ms as f64);
                metrics.checkpoint_total.with_label_values(&[tier, "ok"]).inc();
                info!(tier, bytes = stats.total_bytes, ms = stats.total_ms, "Shutdown checkpoint written");
            }
            Err(e) => {
                metrics.checkpoint_total.with_label_values(&[tier, "error"]).inc();
                warn!(error = %e, tier, "Shutdown checkpoint failed");
            }
        }
    }

    // Flush sinks on shutdown
    for sink in &sinks {
        if let Err(e) = sink.flush().await {
            error!(error = %e, "Sink flush failed during shutdown");
        }
    }

    info!("Pipeline orchestrator shutdown cleanly");
    Ok(())
}

pub fn shard_file_prefix(pipeline: &str, table: &str) -> String {
    if pipeline == table {
        pipeline.to_string()
    } else {
        format!("{}-{}", pipeline, table)
    }
}

pub fn col_type_str_to_arrow(col_type: &str) -> DataType {
    match col_type {
        "int32"  | "i32"                          => DataType::Int32,
        "int64"  | "i64"                          => DataType::Int64,
        "float32"| "f32"                          => DataType::Float32,
        "float64"| "f64"                          => DataType::Float64,
        "list_string" | "string_list" | "string[]"
            => DataType::List(Arc::new(Field::new("item", DataType::Utf8,    true))),
        "list_int32"  | "int32_list"  | "i32[]"
            => DataType::List(Arc::new(Field::new("item", DataType::Int32,   true))),
        "list_int64"  | "int64_list"  | "i64[]"
            => DataType::List(Arc::new(Field::new("item", DataType::Int64,   true))),
        "list_float64"| "float64_list"| "f64[]"
            => DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
        _   => DataType::Utf8,
    }
}
