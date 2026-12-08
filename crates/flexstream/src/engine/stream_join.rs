// ===== 06/25/2026 stream join — entire file added (rollback: delete this file
// and its `pub mod stream_join;` line in src/engine/mod.rs) =====
//
//! Stream-join (secondary Kafka source) support.
//!
//! This module restores the multi-source *stream* JOIN capability that the
//! "refactor to the original flexstream design" left out. It is intentionally
//! kept separate from the refactored pipeline/dimension code so that:
//!
//!   * BQ *dimension* enrichment (`Enrich` stages, `DimensionFactory`) is
//!     completely untouched, and
//!   * pipelines without a secondary `sources:` entry hit none of this logic.
//!
//! Two responsibilities, mirroring the old `pipeline.rs` flow:
//!
//!   1. [`build_stream_join_tables`] — create an (initially empty) `LookupTable`
//!      for every `StageConfig::Join` whose join is a *stream* join, so the
//!      stage factory can wire the `JoinStage` to it at build time. Without this
//!      the executor fails with `Lookup table not found for join alias '<x>'`.
//!
//!   2. [`spawn_stream_join_ingestion`] — for each `config.sources` entry,
//!      connect a secondary Kafka consumer and spawn a background task that
//!      decodes records and `upsert`s them into the matching lookup table
//!      (latest-wins by `record_ts`), with periodic TTL eviction.
//!
//! Ported from the pre-refactor `workfs170` `pipeline.rs` (Phase 2b consumer
//! setup + the "NDR lookup ingestion task"), adapted to the new source/decoder
//! APIs (`ManagedConsumer`, `avro_decoder::decode_batch`).
//!
//! # Schema resolution
//!
//! Secondary sources are consumers and follow the same rules as the primary one — the
//! startup schema comes from `{topic_id}-value` via
//! `kafka_source::resolve_value_schema`, an absent subject is fatal,
//! and every message is decoded by its own wire schema id with the startup schema as a
//! *counted* fallback. Read the module docs on [`crate::source::kafka_source`] before
//! changing any of that here.
//!
//! Both ingestion tasks below must keep doing two things:
//!
//! 1. Fetch every schema id seen on the wire that is not yet cached, before decoding
//!    the batch. A permanently empty cache is not a slow path — it silently routes
//!    100% of messages through the fallback, where a source schema whose fields are
//!    ordered differently from the startup schema decodes without error into the wrong
//!    columns. The symptom is a healthy pod with 0% enrichment, and nothing logs it.
//! 2. Feed [`avro_decoder::FallbackReporter`], which is what makes that state visible.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use anyhow::{Context, Result};
use arrow::array::{Array, Float64Array, Int32Array, Int64Array, ListArray, StringArray};
use tracing::{debug, info, warn};

use crate::config::pipeline::{
    JoinConfig, OutputConfig, PipelineConfig, ResolvedAuth, SourceConfig, StartupMode,
    TemporalJoinConfig,
};
use crate::engine::join::{LookupTable, LookupValue};
use crate::engine::temporal_join::TemporalLookupTable;
use crate::engine::pipeline::col_type_str_to_arrow;
use crate::engine::stage::StageConfig;
use crate::metrics::prometheus::FlexStreamMetrics;
use crate::source::kafka_consumer::{KafkaBatch, ManagedConsumer};
use crate::source::kafka_source::{registry_client, resolve_value_schema, source_target};
use crate::source::schema_registry::SchemaRegistryClient;
use crate::transform::avro_decoder;

use flexstream_kafka_client::kafka_auth_provider;

/// TTL for stream-join lookup entries (seconds). Matches the pre-refactor default.
const STREAM_JOIN_TTL_SECS: u64 = 600;

/// Build an (empty) `LookupTable` for every *stream* join declared in the resolved
/// stages, keyed by join alias.
///
/// Column types are resolved from the pipeline's declared output columns
/// (`static_columns` + `temporal_columns`) via [`col_type_str_to_arrow`], falling
/// back to `Utf8`. This mirrors the old code and avoids the type-poisoning race
/// where a primary window flushes (calling `enrich()`) before the first secondary
/// batch sets the actual column types — see the regression tests in
/// `crate::engine::join`.
///
/// Returns an empty map for pipelines without any stream join, so callers can
/// merge unconditionally.
pub fn build_stream_join_tables(
    stages: &[StageConfig],
    output: &OutputConfig,
) -> HashMap<String, Arc<LookupTable>> {
    let mut tables: HashMap<String, Arc<LookupTable>> = HashMap::new();

    // Declared output column → Arrow type, indexed by BOTH output name and source name.
    // Join select lists use the secondary source column name (e.g. "fl_reb_ids"), which
    // may be aliased in the output as a different name (e.g. "srm_fl_reb_ids") via the
    // `source:` field. Without the source-name index the default lookup falls back to
    // Utf8, poisoning the LookupTable default type for list columns before the first
    // secondary batch arrives and calls set_column_types().
    let mut declared_col_types: HashMap<String, arrow::datatypes::DataType> = HashMap::new();
    for c in output.static_columns.iter().chain(output.temporal_columns.iter()) {
        let dt = col_type_str_to_arrow(&c.col_type);
        declared_col_types.insert(c.name.clone(), dt.clone());
        if let Some(ref src) = c.source {
            declared_col_types.entry(src.clone()).or_insert(dt);
        }
    }

    for stage in stages {
        let StageConfig::Join { joins } = stage else { continue };
        for join in joins {
            if !join.is_stream() {
                continue; // dimension (BQ) joins are handled by DimensionFactory
            }
            let alias = join.alias.clone().unwrap_or_else(|| "default".to_string());
            let col_types: Vec<arrow::datatypes::DataType> = join
                .select
                .iter()
                .map(|col| {
                    declared_col_types
                        .get(col.as_str())
                        .cloned()
                        .unwrap_or(arrow::datatypes::DataType::Utf8)
                })
                .collect();
            let lt = Arc::new(LookupTable::new(
                join.select.clone(),
                col_types,
                STREAM_JOIN_TTL_SECS,
            ));
            info!(
                alias = %alias,
                select_cols = join.select.len(),
                ttl_secs = STREAM_JOIN_TTL_SECS,
                "Stream join: LookupTable created"
            );
            tables.insert(alias, lt);
        }
    }

    tables
}

/// Build an (empty) [`TemporalLookupTable`] for every `StageConfig::TemporalJoin`
/// join declared in the resolved stages, keyed by join alias.
///
/// Mirrors [`build_stream_join_tables`] for the point-in-time (temporal) join path.
/// The stage factory looks the table up by alias at build time
/// (`deps.temporal_lookup_tables.get(&alias)`) and errors out if it is missing, so
/// this MUST run before `build_executor` for any pipeline with a temporal join.
/// Column types are resolved from the declared output columns (same anti-poisoning
/// rationale as the stream-join path), falling back to `Utf8`.
///
/// Returns an empty map for pipelines without any temporal join.
pub fn build_temporal_join_tables(
    stages: &[StageConfig],
    output: &OutputConfig,
) -> HashMap<String, Arc<TemporalLookupTable>> {
    let mut tables: HashMap<String, Arc<TemporalLookupTable>> = HashMap::new();

    let declared_col_types: HashMap<String, arrow::datatypes::DataType> = output
        .static_columns
        .iter()
        .chain(output.temporal_columns.iter())
        .map(|c| (c.name.clone(), col_type_str_to_arrow(&c.col_type)))
        .collect();

    for stage in stages {
        let StageConfig::TemporalJoin { joins } = stage else { continue };
        for join in joins {
            let alias = join.alias.clone().unwrap_or_else(|| join.source.clone());
            let col_types: Vec<arrow::datatypes::DataType> = join
                .select
                .iter()
                .map(|col| {
                    declared_col_types
                        .get(col.as_str())
                        .cloned()
                        .unwrap_or(arrow::datatypes::DataType::Utf8)
                })
                .collect();
            let lt = Arc::new(TemporalLookupTable::new(
                join.select.clone(),
                col_types,
                join.max_history_secs,
                join.ttl_secs,
            ));
            info!(
                alias = %alias,
                select_cols = join.select.len(),
                max_history_secs = join.max_history_secs,
                ttl_secs = join.ttl_secs,
                max_lag_secs = join.max_lag_secs,
                right_ts_field = %join.right_ts_field,
                "Temporal join: TemporalLookupTable created"
            );
            tables.insert(alias, lt);
        }
    }

    tables
}

/// For each additional `config.sources` entry, connect a secondary Kafka consumer
/// and spawn a background ingestion task that populates the matching stream-join
/// lookup table.
///
/// A source with no matching stream join / lookup table is skipped with a warning
/// (never an error, never opens a connection). Returns `Ok(())` immediately when
/// there are no additional sources.
pub async fn spawn_stream_join_ingestion(
    config: &PipelineConfig,
    auth: &ResolvedAuth,
    lookup_tables: &HashMap<String, Arc<LookupTable>>,
    metrics: Arc<FlexStreamMetrics>,
) -> Result<()> {
    if config.sources.is_empty() {
        return Ok(());
    }

    let resolved_stages = config.resolve_stages();

    for extra_source in &config.sources {
        let alias = extra_source
            .alias
            .clone()
            .unwrap_or_else(|| extra_source.topic_name.clone());

        // Resolve the stream join config this source feeds (match by source/alias).
        let join_cfg: Option<JoinConfig> = resolved_stages.iter().find_map(|sc| {
            let StageConfig::Join { joins } = sc else { return None };
            joins
                .iter()
                .find(|j| {
                    j.is_stream()
                        && (j.source.as_deref() == Some(alias.as_str())
                            || j.alias.as_deref() == Some(alias.as_str()))
                })
                .cloned()
        });

        let Some(join_cfg) = join_cfg else {
            warn!(alias = %alias, "Additional source has no matching stream join — skipping ingestion");
            continue;
        };
        let Some(lt) = lookup_tables.get(&alias).cloned() else {
            warn!(alias = %alias, "No lookup table found for additional source alias — skipping ingestion");
            continue;
        };

        // Registry client (returned from resolve) also feeds the ingestion task's
        // per-message schema_id decoding (caches schemas by Confluent schema_id).
        let (rx, avro_schema, arrow_schema, schema_registry_client) =
            connect_secondary_consumer(extra_source, auth, &alias, "stream_join", None, &metrics).await?;

        spawn_ingestion_task(
            alias,
            join_cfg,
            lt,
            rx,
            avro_schema,
            arrow_schema,
            schema_registry_client,
            metrics.clone(),
        );
        info!(topic = %extra_source.topic_name, "Stream join: additional source connected");
    }

    Ok(())
}

/// For each additional `config.sources` entry that feeds a temporal join, connect a
/// secondary Kafka consumer (with replay-on-startup) and spawn a background task
/// that populates the matching [`TemporalLookupTable`].
///
/// Mirrors [`spawn_stream_join_ingestion`]. A source with no matching temporal join
/// is skipped silently (it is handled by the stream-join path, or feeds nothing).
/// Multiple `sources:` entries sharing an alias (e.g. US + EU regional topics) each
/// get their own consumer feeding the SAME shared lookup table. Returns `Ok(())`
/// immediately when there are no additional sources or no temporal tables.
pub async fn spawn_temporal_join_ingestion(
    config: &PipelineConfig,
    auth: &ResolvedAuth,
    temporal_tables: &HashMap<String, Arc<TemporalLookupTable>>,
    metrics: Arc<FlexStreamMetrics>,
) -> Result<()> {
    if config.sources.is_empty() || temporal_tables.is_empty() {
        return Ok(());
    }

    let resolved_stages = config.resolve_stages();

    for extra_source in &config.sources {
        let alias = extra_source
            .alias
            .clone()
            .unwrap_or_else(|| extra_source.topic_name.clone());

        // Resolve the temporal join config this source feeds (match by alias/source).
        let tcfg: Option<TemporalJoinConfig> = resolved_stages.iter().find_map(|sc| {
            let StageConfig::TemporalJoin { joins } = sc else { return None };
            joins
                .iter()
                .find(|j| j.alias.clone().unwrap_or_else(|| j.source.clone()) == alias)
                .cloned()
        });

        // Not a temporal source — the stream-join path (or nothing) owns it.
        let Some(tcfg) = tcfg else { continue };
        let Some(tlt) = temporal_tables.get(&alias).cloned() else {
            warn!(alias = %alias, "No temporal lookup table found for additional source alias — skipping ingestion");
            continue;
        };

        // Replay history on startup so the per-key table isn't empty after a restart.
        let replay_secs = Some(tcfg.max_history_secs.max(0) as u64);
        let (rx, avro_schema, arrow_schema, schema_registry_client) =
            connect_secondary_consumer(extra_source, auth, &alias, "temporal_join", replay_secs, &metrics).await?;
        right_ts_column_index(&alias, &tcfg.right_ts_field, &arrow_schema)?;

        spawn_temporal_ingestion_task(
            alias,
            tcfg,
            tlt,
            rx,
            avro_schema,
            arrow_schema,
            schema_registry_client,
            metrics.clone(),
        );
        info!(topic = %extra_source.topic_name, "Temporal join: additional source connected");
    }

    Ok(())
}

/// Connect a secondary Kafka consumer for an additional `sources:` entry, spawn its
/// run loop, and return the batch receiver + decoded Avro/Arrow schemas. Shared by
/// the stream-join and temporal-join ingestion paths (extracted from
/// [`spawn_stream_join_ingestion`], mirrors `KafkaSource::build`).
///
/// `metric_prefix` namespaces this consumer's partition-count gauge so it never
/// collides with the primary source's `flexstream_partition_count`. `replay_seconds`,
/// when `Some`, rebuilds that many seconds of history on startup via
/// `offsets_for_times` (temporal join); `None` keeps the normal cold-start seek
/// behavior (stream join).
async fn connect_secondary_consumer(
    extra_source: &SourceConfig,
    auth: &ResolvedAuth,
    alias: &str,
    metric_prefix: &str,
    replay_seconds: Option<u64>,
    metrics: &FlexStreamMetrics,
) -> Result<(
    tokio::sync::mpsc::Receiver<KafkaBatch>,
    apache_avro::Schema,
    arrow::datatypes::Schema,
    SchemaRegistryClient,
)> {
    // Resolve the connection (bootstrap, auth, registry URL, optional value
    // schema) via the registered Kafka auth provider.
    let mut conn = kafka_auth_provider()
        .resolve(&source_target(extra_source, auth))
        .await
        .with_context(|| format!("secondary source '{}': resolve failed", alias))?;

    let schema_registry_client = registry_client(&conn)?;
    let schema_json = resolve_value_schema(
        &extra_source.topic_id,
        &extra_source.topic_name,
        &schema_registry_client,
    )
    .await
    .with_context(|| format!("secondary source '{}': value schema resolve failed", alias))?;
    let avro_schema = apache_avro::Schema::parse_str(&schema_json)
        .with_context(|| format!("secondary source '{}': failed to parse Avro schema", alias))?;
    let arrow_schema = avro_decoder::avro_to_arrow_schema(&avro_schema)?;
    info!(
        alias = %alias,
        arrow_cols = arrow_schema.fields().len(),
        "Secondary source Avro schema parsed"
    );

    // Kafka OAuth + client config.
    let oauth_ctx = conn.build_context();
    let consumer_config =
        extra_source.client_config(&conn.connection_config);

    // Secondary consumer gets its own partition-count atomic + gauge so it
    // never overwrites the primary source's `flexstream_partition_count`.
    let extra_partition_count = Arc::new(AtomicUsize::new(0));
    let extra_partition_gauge = prometheus::IntGauge::new(
        format!("flexstream_{}_{}_partition_count", metric_prefix, sanitize_metric(alias)),
        "Kafka partitions assigned to this secondary consumer",
    )
    .context("failed to create secondary partition gauge")?;
    let seek_to_latest = extra_source.startup_mode == StartupMode::LatestOffset;

    let consumer = ManagedConsumer::new(
        &consumer_config,
        &extra_source.topic_id,
        oauth_ctx,
        extra_source.batch_size,
        extra_source.batch_timeout_ms,
        seek_to_latest,
        extra_partition_count,
        extra_partition_gauge,
    )?;
    let consumer = match replay_seconds {
        Some(secs) => {
            info!(alias = %alias, replay_secs = secs, "Secondary consumer: replay-on-startup enabled");
            consumer.with_replay_seconds(secs)
        }
        None => consumer,
    };
    let consumer = consumer.with_health(
        metrics.source_health.register(format!("join:{alias}"), extra_source.topic_name.clone()),
    );

    let (tx, rx) = tokio::sync::mpsc::channel::<KafkaBatch>(64);
    let consumer_arc = Arc::new(consumer);
    let alias_run = alias.to_string();
    tokio::spawn(async move {
        if let Err(e) = consumer_arc.run(tx, None).await {
            warn!(alias = %alias_run, error = %e, "Secondary consumer failed");
        }
    });

    Ok((rx, avro_schema, arrow_schema, schema_registry_client))
}

/// Background task: decode secondary batches and upsert into the lookup table.
/// Ported from the old "NDR lookup ingestion task".
fn spawn_ingestion_task(
    alias: String,
    join_cfg: JoinConfig,
    lt: Arc<LookupTable>,
    mut rx: tokio::sync::mpsc::Receiver<KafkaBatch>,
    avro_schema: apache_avro::Schema,
    arrow_schema: arrow::datatypes::Schema,
    schema_registry: SchemaRegistryClient,
    metrics: Arc<FlexStreamMetrics>,
) {
    // Per-message schema cache, mirroring the primary path (kafka_source.rs).
    // Confluent-framed messages carry their own schema_id; decoding every message
    // against a single "latest" schema misaligns fields (producing all-null joins),
    // so we fetch and cache the schema for each id we see. `avro_schema` remains the
    // fallback for messages with no valid Confluent prefix.
    let mut schema_cache: HashMap<i32, Arc<apache_avro::Schema>> = HashMap::new();
    let mut fallback_reporter = avro_decoder::FallbackReporter::new(alias.clone());

    tokio::spawn(async move {
        info!(alias = %alias, "Stream-join lookup ingestion task started");
        let mut ingested: u64 = 0;
        let mut eviction_interval = tokio::time::interval(std::time::Duration::from_secs(60));

        loop {
            tokio::select! {
                batch_opt = rx.recv() => {
                    let Some(batch) = batch_opt else {
                        info!(alias = %alias, total_ingested = ingested, "Stream-join consumer ended");
                        break;
                    };
                    let payloads: Vec<&[u8]> = batch.messages.iter().map(|m| m.payload.as_slice()).collect();

                    // Fetch any schema_ids in this batch not yet cached (mirror kafka_source.rs).
                    let unknown: HashSet<i32> = payloads.iter()
                        .filter_map(|p| SchemaRegistryClient::extract_schema_id(p))
                        .filter(|id| !schema_cache.contains_key(id))
                        .collect();
                    for id in unknown {
                        match schema_registry.get_schema_by_id(id).await {
                            Ok(cached) => {
                                info!(alias = %alias, schema_id = id, "Stream-join: fetched schema for per-message decode");
                                schema_cache.insert(id, Arc::new(cached.avro_schema));
                            }
                            Err(e) => warn!(alias = %alias, schema_id = id, error = %e,
                                "Stream-join: schema fetch failed — using fallback schema"),
                        }
                    }

                    let decoded = match avro_decoder::decode_batch_with_stats(&payloads, &schema_cache, &avro_schema, &arrow_schema) {
                        Ok((b, stats)) => {
                            fallback_reporter.record(stats, &metrics);
                            b
                        }
                        Err(e) => {
                            warn!(error = %e, alias = %alias, "Stream-join Avro decode failed");
                            metrics.warnings_total.with_label_values(&["stream_join_decode"]).inc();
                            continue;
                        }
                    };

                    ingested += ingest_batch(&decoded, &join_cfg, &lt);

                    if ingested % 10000 == 0 && ingested > 0 {
                        debug!(alias = %alias, ingested, lookup_size = lt.len(), "Stream-join lookup progress");
                    }
                }
                _ = eviction_interval.tick() => {
                    let evicted = lt.evict_stale();
                    if evicted > 0 {
                        debug!(alias = %alias, evicted, remaining = lt.len(), "Stream-join lookup eviction");
                    }
                }
            }
        }
    });
}

/// Resolved per-column accessor — avoids per-row downcasts in the ingest loop.
enum ResolvedLookupCol<'a> {
    Str(&'a StringArray),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    F64(&'a Float64Array),
    /// Arrow `List<Int32>` — holds the list array plus its downcast inner values.
    ListI32(&'a ListArray, &'a Int32Array),
    /// Arrow `List<Int64>` — holds the list array plus its downcast inner values.
    ListI64(&'a ListArray, &'a Int64Array),
    /// Arrow `List<Float64>` — holds the list array plus its downcast inner values.
    ListF64(&'a ListArray, &'a Float64Array),
    /// Arrow `List<Utf8>` — holds the list array plus its downcast inner values.
    ListStr(&'a ListArray, &'a StringArray),
    Missing,
}

/// Extract join key + select columns from one decoded batch and upsert into `lt`.
/// Returns the number of rows ingested.
fn ingest_batch(
    decoded: &arrow::record_batch::RecordBatch,
    join_cfg: &JoinConfig,
    lt: &LookupTable,
) -> u64 {
    let Some(on) = join_cfg.on.first() else { return 0 };

    let schema = decoded.schema();
    let key_idx = schema.index_of(&on.right).ok();
    let ts_idx = schema.index_of("record_ts").ok();
    let select_indices: Vec<Option<usize>> = join_cfg
        .select
        .iter()
        .map(|col| schema.index_of(col).ok())
        .collect();

    // ─── Resolve join key column (Utf8, or Dictionary cast to Utf8) ───
    let key_col = key_idx.and_then(|idx| decoded.column(idx).as_any().downcast_ref::<StringArray>());
    let key_dict_col = if key_col.is_none() {
        key_idx.and_then(|idx| {
            arrow::compute::cast(decoded.column(idx), &arrow::datatypes::DataType::Utf8).ok()
        })
    } else {
        None
    };
    let key_str_ref = key_dict_col
        .as_ref()
        .and_then(|a| a.as_any().downcast_ref::<StringArray>());
    let effective_key_col = key_col.or(key_str_ref);

    let ts_col = ts_idx.and_then(|idx| decoded.column(idx).as_any().downcast_ref::<Int64Array>());

    // Pre-cast Dictionary select columns to Utf8 once.
    let casted_select: Vec<Option<Arc<dyn Array>>> = select_indices
        .iter()
        .map(|opt_idx| {
            opt_idx.and_then(|idx| {
                let col = decoded.column(idx);
                if matches!(col.data_type(), arrow::datatypes::DataType::Dictionary(_, _)) {
                    arrow::compute::cast(col, &arrow::datatypes::DataType::Utf8).ok()
                } else {
                    None
                }
            })
        })
        .collect();

    let resolved_select_cols: Vec<ResolvedLookupCol> = select_indices
        .iter()
        .enumerate()
        .map(|(i, opt_idx)| {
            let Some(idx) = opt_idx else { return ResolvedLookupCol::Missing };
            if let Some(casted) = &casted_select[i] {
                if let Some(a) = casted.as_any().downcast_ref::<StringArray>() {
                    return ResolvedLookupCol::Str(a);
                }
            }
            let col = decoded.column(*idx);
            if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                ResolvedLookupCol::Str(a)
            } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                ResolvedLookupCol::I64(a)
            } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
                ResolvedLookupCol::I32(a)
            } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                ResolvedLookupCol::F64(a)
            } else if let Some(list) = col.as_any().downcast_ref::<ListArray>() {
                // List<…> select columns propagate through the join (e.g. parallel
                // *_reb_* arrays feeding array_enrich). Inspect the inner item type.
                let inner = list.values();
                if let Some(a) = inner.as_any().downcast_ref::<Int32Array>() {
                    ResolvedLookupCol::ListI32(list, a)
                } else if let Some(a) = inner.as_any().downcast_ref::<Int64Array>() {
                    ResolvedLookupCol::ListI64(list, a)
                } else if let Some(a) = inner.as_any().downcast_ref::<Float64Array>() {
                    ResolvedLookupCol::ListF64(list, a)
                } else if let Some(a) = inner.as_any().downcast_ref::<StringArray>() {
                    ResolvedLookupCol::ListStr(list, a)
                } else {
                    // A List with an unsupported inner type would otherwise be
                    // silently coerced to Utf8/Null — log it instead of dropping data.
                    warn!(
                        column = %join_cfg.select.get(i).map(|s| s.as_str()).unwrap_or("<?>"),
                        arrow_type = ?col.data_type(),
                        "Stream join: List column has unsupported inner type — dropping (Null)"
                    );
                    ResolvedLookupCol::Missing
                }
            } else {
                ResolvedLookupCol::Missing
            }
        })
        .collect();

    // Infer actual Arrow types and set them on the lookup table (idempotent OnceLock).
    let inferred_types: Vec<arrow::datatypes::DataType> = resolved_select_cols
        .iter()
        .map(|r| {
            use arrow::datatypes::{DataType, Field};
            match r {
                ResolvedLookupCol::I32(_) => DataType::Int32,
                ResolvedLookupCol::I64(_) => DataType::Int64,
                ResolvedLookupCol::F64(_) => DataType::Float64,
                ResolvedLookupCol::ListI32(_, _) => DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                ResolvedLookupCol::ListI64(_, _) => DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                ResolvedLookupCol::ListF64(_, _) => DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
                ResolvedLookupCol::ListStr(_, _) => DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                _ => DataType::Utf8,
            }
        })
        .collect();
    lt.set_column_types(inferred_types);

    let mut ingested = 0_u64;
    for row in 0..decoded.num_rows() {
        let key = match effective_key_col {
            Some(a) if !a.is_null(row) => Some(a.value(row).to_string()),
            _ => None,
        };
        let Some(key_val) = key else { continue };

        let ts = match ts_col {
            Some(a) if !a.is_null(row) => a.value(row),
            _ => 0,
        };

        let values: Vec<LookupValue> = resolved_select_cols
            .iter()
            .map(|resolved| match resolved {
                ResolvedLookupCol::Str(a) if !a.is_null(row) => LookupValue::Utf8(a.value(row).to_string()),
                ResolvedLookupCol::I64(a) if !a.is_null(row) => LookupValue::Int64(a.value(row)),
                ResolvedLookupCol::I32(a) if !a.is_null(row) => LookupValue::Int32(a.value(row)),
                ResolvedLookupCol::F64(a) if !a.is_null(row) => LookupValue::Float64(a.value(row)),
                ResolvedLookupCol::ListI32(list, inner) if !list.is_null(row) => {
                    let start = list.offsets()[row] as usize;
                    let end = list.offsets()[row + 1] as usize;
                    let items: Vec<Option<i32>> = (start..end)
                        .map(|i| if inner.is_null(i) { None } else { Some(inner.value(i)) })
                        .collect();
                    LookupValue::ListInt32(items)
                }
                ResolvedLookupCol::ListI64(list, inner) if !list.is_null(row) => {
                    let start = list.offsets()[row] as usize;
                    let end = list.offsets()[row + 1] as usize;
                    let items: Vec<Option<i64>> = (start..end)
                        .map(|i| if inner.is_null(i) { None } else { Some(inner.value(i)) })
                        .collect();
                    LookupValue::ListInt64(items)
                }
                ResolvedLookupCol::ListF64(list, inner) if !list.is_null(row) => {
                    let start = list.offsets()[row] as usize;
                    let end = list.offsets()[row + 1] as usize;
                    let items: Vec<Option<f64>> = (start..end)
                        .map(|i| if inner.is_null(i) { None } else { Some(inner.value(i)) })
                        .collect();
                    LookupValue::ListFloat64(items)
                }
                ResolvedLookupCol::ListStr(list, inner) if !list.is_null(row) => {
                    let start = list.offsets()[row] as usize;
                    let end = list.offsets()[row + 1] as usize;
                    let items: Vec<Option<String>> = (start..end)
                        .map(|i| if inner.is_null(i) { None } else { Some(inner.value(i).to_string()) })
                        .collect();
                    LookupValue::ListUtf8(items)
                }
                _ => LookupValue::Null,
            })
            .collect();

        lt.upsert(key_val, values, ts);
        ingested += 1;
    }

    ingested
}

/// Background task: decode secondary batches and upsert into the temporal lookup
/// table. Mirrors [`spawn_ingestion_task`] for the point-in-time join path.
fn spawn_temporal_ingestion_task(
    alias: String,
    tcfg: TemporalJoinConfig,
    tlt: Arc<TemporalLookupTable>,
    mut rx: tokio::sync::mpsc::Receiver<KafkaBatch>,
    avro_schema: apache_avro::Schema,
    arrow_schema: arrow::datatypes::Schema,
    schema_registry: SchemaRegistryClient,
    metrics: Arc<FlexStreamMetrics>,
) {
    // Per-message schema cache, mirroring the stream-join path above.
    // Previously this passed a permanently-empty cache, so every message decoded
    // against the startup schema regardless of the schema_id it carried. When the
    // producer's field order differs from the startup schema's — and the shuffled
    // fields share a type — Avro decoding succeeds and silently writes values into
    // the wrong columns, which reads downstream as 0% enrichment with no error.
    // Observed on the EU nav topic 2026-09-17.
    let mut schema_cache: HashMap<i32, Arc<apache_avro::Schema>> = HashMap::new();
    let mut fallback_reporter = avro_decoder::FallbackReporter::new(alias.clone());

    tokio::spawn(async move {
        info!(alias = %alias, "Temporal-join lookup ingestion task started");
        let mut ingested: u64 = 0;
        let mut eviction_interval = tokio::time::interval(std::time::Duration::from_secs(60));

        loop {
            tokio::select! {
                batch_opt = rx.recv() => {
                    let Some(batch) = batch_opt else {
                        info!(alias = %alias, total_ingested = ingested, "Temporal-join consumer ended");
                        break;
                    };
                    let payloads: Vec<&[u8]> = batch.messages.iter().map(|m| m.payload.as_slice()).collect();

                    // Fetch any schema_ids in this batch not yet cached (mirror kafka_source.rs).
                    let unknown: HashSet<i32> = payloads.iter()
                        .filter_map(|p| SchemaRegistryClient::extract_schema_id(p))
                        .filter(|id| !schema_cache.contains_key(id))
                        .collect();
                    for id in unknown {
                        match schema_registry.get_schema_by_id(id).await {
                            Ok(cached) => {
                                info!(alias = %alias, schema_id = id, "Temporal-join: fetched schema for per-message decode");
                                schema_cache.insert(id, Arc::new(cached.avro_schema));
                            }
                            Err(e) => warn!(alias = %alias, schema_id = id, error = %e,
                                "Temporal-join: schema fetch failed — using fallback schema"),
                        }
                    }

                    let decoded = match avro_decoder::decode_batch_with_stats(&payloads, &schema_cache, &avro_schema, &arrow_schema) {
                        Ok((b, stats)) => {
                            fallback_reporter.record(stats, &metrics);
                            b
                        }
                        Err(e) => {
                            warn!(error = %e, alias = %alias, "Temporal-join Avro decode failed");
                            metrics.warnings_total.with_label_values(&["temporal_join_decode"]).inc();
                            continue;
                        }
                    };

                    match ingest_batch_temporal(&decoded, &tcfg, &tlt) {
                        Ok(n) => ingested += n,
                        Err(e) => {
                            warn!(error = %e, alias = %alias, "Temporal-join batch skipped");
                            metrics.warnings_total.with_label_values(&["temporal_join_right_ts"]).inc();
                            continue;
                        }
                    }

                    if ingested % 10000 == 0 && ingested > 0 {
                        debug!(alias = %alias, ingested, keys = tlt.key_count(), entries = tlt.total_entries(), "Temporal-join lookup progress");
                    }
                }
                _ = eviction_interval.tick() => {
                    let evicted = tlt.evict_stale();
                    if evicted > 0 {
                        debug!(alias = %alias, evicted, remaining_keys = tlt.key_count(), "Temporal-join lookup eviction");
                    }
                }
            }
        }
    });
}

/// Index of the temporal join's `right_ts_field` in a secondary-source schema.
/// Errors when the column is absent or not Int64, naming the join and listing the
/// schema's columns. Checked once against the startup schema before ingestion
/// starts, and again per decoded batch.
fn right_ts_column_index(
    alias: &str,
    right_ts_field: &str,
    schema: &arrow::datatypes::Schema,
) -> Result<usize> {
    let available = || {
        schema
            .fields()
            .iter()
            .map(|f| format!("{} ({})", f.name(), f.data_type()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let idx = schema.index_of(right_ts_field).map_err(|_| {
        anyhow::anyhow!(
            "temporal_join '{}': right_ts_field '{}' not found in the secondary source schema (available columns: {})",
            alias, right_ts_field, available()
        )
    })?;
    let dt = schema.field(idx).data_type();
    if dt != &arrow::datatypes::DataType::Int64 {
        anyhow::bail!(
            "temporal_join '{}': right_ts_field '{}' must be Int64, got {} (available columns: {})",
            alias, right_ts_field, dt, available()
        );
    }
    Ok(idx)
}

/// Extract right-join key + `right_ts_field` + select columns from one decoded batch
/// and upsert into the temporal lookup table. Returns rows ingested.
///
/// The timestamp is normalized to seconds (÷1000 when > 10B) to match the same
/// heuristic in [`TemporalLookupTable::enrich`], which normalizes the main-row
/// `target_ts` — both sides MUST be stored in the same time scale or every probe
/// falls outside `max_lag_secs`.
///
/// Errors, ingesting nothing, if the batch has no Int64 `right_ts_field` column.
/// Rows with a null timestamp are skipped like rows with a null key.
fn ingest_batch_temporal(
    decoded: &arrow::record_batch::RecordBatch,
    tcfg: &TemporalJoinConfig,
    tlt: &TemporalLookupTable,
) -> Result<u64> {
    let Some(on) = tcfg.on.first() else { return Ok(0) };

    let schema = decoded.schema();
    let alias = tcfg.alias.as_deref().unwrap_or(&tcfg.source);
    let ts_idx = right_ts_column_index(alias, &tcfg.right_ts_field, &schema)?;
    let key_idx = schema.index_of(&on.right).ok();
    let select_indices: Vec<Option<usize>> = tcfg
        .select
        .iter()
        .map(|col| schema.index_of(col).ok())
        .collect();

    // ─── Resolve join key column (Utf8, or Dictionary cast to Utf8) ───
    let key_col = key_idx.and_then(|idx| decoded.column(idx).as_any().downcast_ref::<StringArray>());
    let key_dict_col = if key_col.is_none() {
        key_idx.and_then(|idx| {
            arrow::compute::cast(decoded.column(idx), &arrow::datatypes::DataType::Utf8).ok()
        })
    } else {
        None
    };
    let key_str_ref = key_dict_col
        .as_ref()
        .and_then(|a| a.as_any().downcast_ref::<StringArray>());
    let effective_key_col = key_col.or(key_str_ref);

    let ts_col = decoded
        .column(ts_idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("right_ts_column_index only accepts Int64 columns");

    // Pre-cast Dictionary select columns to Utf8 once.
    let casted_select: Vec<Option<Arc<dyn Array>>> = select_indices
        .iter()
        .map(|opt_idx| {
            opt_idx.and_then(|idx| {
                let col = decoded.column(idx);
                if matches!(col.data_type(), arrow::datatypes::DataType::Dictionary(_, _)) {
                    arrow::compute::cast(col, &arrow::datatypes::DataType::Utf8).ok()
                } else {
                    None
                }
            })
        })
        .collect();

    let resolved_select_cols: Vec<ResolvedLookupCol> = select_indices
        .iter()
        .enumerate()
        .map(|(i, opt_idx)| {
            let Some(idx) = opt_idx else { return ResolvedLookupCol::Missing };
            if let Some(casted) = &casted_select[i] {
                if let Some(a) = casted.as_any().downcast_ref::<StringArray>() {
                    return ResolvedLookupCol::Str(a);
                }
            }
            let col = decoded.column(*idx);
            if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                ResolvedLookupCol::Str(a)
            } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                ResolvedLookupCol::I64(a)
            } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
                ResolvedLookupCol::I32(a)
            } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                ResolvedLookupCol::F64(a)
            } else {
                ResolvedLookupCol::Missing
            }
        })
        .collect();

    // Infer actual Arrow types and set them on the lookup table (idempotent OnceLock).
    let inferred_types: Vec<arrow::datatypes::DataType> = resolved_select_cols
        .iter()
        .map(|r| match r {
            ResolvedLookupCol::I32(_) => arrow::datatypes::DataType::Int32,
            ResolvedLookupCol::I64(_) => arrow::datatypes::DataType::Int64,
            ResolvedLookupCol::F64(_) => arrow::datatypes::DataType::Float64,
            _ => arrow::datatypes::DataType::Utf8,
        })
        .collect();
    tlt.set_column_types(inferred_types);

    // Normalize the timestamp to the same scale enrich() uses for the main-row target_ts.
    let ts_divisor: i64 = (0..ts_col.len())
        .find(|&i| !ts_col.is_null(i))
        .map(|i| if ts_col.value(i) > 10_000_000_000 { 1000 } else { 1 })
        .unwrap_or(1);

    let mut ingested = 0_u64;
    for row in 0..decoded.num_rows() {
        let key = match effective_key_col {
            Some(a) if !a.is_null(row) => Some(a.value(row).to_string()),
            _ => None,
        };
        let Some(key_val) = key else { continue };

        if ts_col.is_null(row) {
            continue;
        }
        let ts = ts_col.value(row) / ts_divisor;

        let values: Vec<LookupValue> = resolved_select_cols
            .iter()
            .map(|resolved| match resolved {
                ResolvedLookupCol::Str(a) if !a.is_null(row) => LookupValue::Utf8(a.value(row).to_string()),
                ResolvedLookupCol::I64(a) if !a.is_null(row) => LookupValue::Int64(a.value(row)),
                ResolvedLookupCol::I32(a) if !a.is_null(row) => LookupValue::Int32(a.value(row)),
                ResolvedLookupCol::F64(a) if !a.is_null(row) => LookupValue::Float64(a.value(row)),
                _ => LookupValue::Null,
            })
            .collect();

        tlt.upsert(key_val, values, ts);
        ingested += 1;
    }

    Ok(ingested)
}

/// Sanitize an alias for use in a Prometheus metric name (alphanumerics + `_`).
fn sanitize_metric(alias: &str) -> String {
    alias
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::pipeline::PipelineConfig;

    fn pipeline_from_yaml(yaml: &str) -> PipelineConfig {
        serde_yaml::from_str(yaml).expect("valid pipeline yaml")
    }

    /// A pipeline with a stream join must get a lookup table keyed by the join alias,
    /// with select-column types resolved from the declared output columns.
    #[test]
    fn build_tables_creates_entry_for_stream_join() {
        let cfg = pipeline_from_yaml(
            r#"
name: t
version: 1
source: { type: kafka, env: DEV, topic_id: a, topic_name: a, consumer_group: g }
sources:
  - { type: kafka, env: DEV, topic_id: b, topic_name: b, consumer_group: g2, alias: ndr }
auth: { username_env: U, password_secret: S }
stages:
  - type: join
    joins:
      - alias: ndr
        type: stream
        source: ndr
        on: [{ left: mt_mac, right: macaddress }]
        select: [realm, beamid]
output:
  format: flex
  static_columns:
    - { name: realm, type: enum32 }
    - { name: beamid, type: int32 }
"#,
        );
        let stages = cfg.resolve_stages();
        let tables = build_stream_join_tables(&stages, &cfg.output);
        let lt = tables.get("ndr").expect("ndr lookup table created");
        assert_eq!(lt.columns, vec!["realm".to_string(), "beamid".to_string()]);
        // beamid declared int32 → default column type must be Int32 (not Utf8),
        // guarding against the enrich() type-poisoning race.
        assert_eq!(
            lt.get_column_types(),
            vec![arrow::datatypes::DataType::Utf8, arrow::datatypes::DataType::Int32]
        );
    }

    /// Regression guard for BUG-stream-join-drops-list-columns: ingest_batch must
    /// resolve an Arrow `List<Int32>` select column and upsert it as
    /// `LookupValue::ListInt32`, and set the inferred column type to List<Int32>
    /// (NOT Utf8). Previously a List column fell to `Missing` → Utf8 → Null.
    #[test]
    fn ingest_batch_propagates_list_int32() {
        use arrow::array::{Int32Builder, Int64Array, ListBuilder, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        // JoinConfig: join on modem_mac, select the list column fl_reb_ids.
        let join_cfg: JoinConfig = serde_yaml::from_str(
            r#"
alias: srm_fl
type: stream
source: srm_fl
on: [{ left: modem_mac, right: modem_mac }]
select: [fl_reb_ids]
"#,
        )
        .expect("valid join config");

        // Build decoded secondary batch: modem_mac | record_ts | fl_reb_ids(List<Int32>)
        let mac = StringArray::from(vec!["mac1", "mac2"]);
        let ts = Int64Array::from(vec![100_i64, 100]);

        let mut lb = ListBuilder::new(Int32Builder::new());
        // mac1 → [7, 8, 9]
        lb.values().append_value(7);
        lb.values().append_value(8);
        lb.values().append_value(9);
        lb.append(true);
        // mac2 → [] empty
        lb.append(true);
        let fl_reb_ids = lb.finish();

        let schema = Arc::new(Schema::new(vec![
            Field::new("modem_mac", DataType::Utf8, false),
            Field::new("record_ts", DataType::Int64, false),
            Field::new("fl_reb_ids", DataType::List(Arc::new(Field::new("item", DataType::Int32, true))), true),
        ]));
        let decoded = arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(mac), Arc::new(ts), Arc::new(fl_reb_ids)],
        )
        .unwrap();

        let lt = LookupTable::new(
            vec!["fl_reb_ids".into()],
            vec![DataType::Utf8], // default; ingest must override via set_column_types
            600,
        );

        let ingested = ingest_batch(&decoded, &join_cfg, &lt);
        assert_eq!(ingested, 2, "both rows should ingest");

        // Inferred type must be List<Int32>, not the Utf8 default.
        assert_eq!(
            lt.get_column_types(),
            vec![DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))],
            "ingest must infer List<Int32>, not coerce to Utf8"
        );

        // mac1 must hold ListInt32([7,8,9]).
        let row = lt.probe("mac1").expect("mac1 present");
        match &row.values[0] {
            LookupValue::ListInt32(items) => {
                assert_eq!(items, &vec![Some(7), Some(8), Some(9)]);
            }
            other => panic!("expected ListInt32, got {:?}", other),
        }

        // mac2 must hold an empty ListInt32([]).
        let row2 = lt.probe("mac2").expect("mac2 present");
        match &row2.values[0] {
            LookupValue::ListInt32(items) => assert!(items.is_empty(), "empty list preserved"),
            other => panic!("expected empty ListInt32, got {:?}", other),
        }
    }

    /// A pipeline with no stream join (here: no join at all) must yield an empty map,
    /// so the merge in pipeline.rs is a no-op for existing jobs.
    #[test]
    fn build_tables_empty_without_stream_join() {
        let cfg = pipeline_from_yaml(
            r#"
name: t
version: 1
source: { type: kafka, env: DEV, topic_id: a, topic_name: a, consumer_group: g }
auth: { username_env: U, password_secret: S }
stages:
  - type: avro_decode
output:
  format: flex
"#,
        );
        let stages = cfg.resolve_stages();
        let tables = build_stream_join_tables(&stages, &cfg.output);
        assert!(tables.is_empty());
    }

    fn temporal_cfg(extra: &str) -> TemporalJoinConfig {
        serde_yaml::from_str(&format!(
            "alias: mmcms\nsource: mmcms\non: [{{ left: mt_mac, right: macaddr }}]\n\
             select: [carrier_id]\nleft_ts_field: win_end\n{extra}"
        ))
        .expect("valid temporal join config")
    }

    /// Secondary batch: macaddr | <ts_name>: <ts_type> | carrier_id.
    fn temporal_batch(ts_name: &str, ts: arrow::array::ArrayRef) -> arrow::record_batch::RecordBatch {
        use arrow::datatypes::{DataType, Field, Schema};
        let n = ts.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, true),
            Field::new(ts_name, ts.data_type().clone(), true),
            Field::new("carrier_id", DataType::Utf8, true),
        ]));
        let macs: Vec<String> = (0..n).map(|i| format!("mac{i}")).collect();
        let carriers: Vec<String> = (0..n).map(|i| format!("c{i}")).collect();
        arrow::record_batch::RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(macs)), ts, Arc::new(StringArray::from(carriers))],
        )
        .unwrap()
    }

    fn temporal_table() -> TemporalLookupTable {
        TemporalLookupTable::new(
            vec!["carrier_id".into()],
            vec![arrow::datatypes::DataType::Utf8],
            900,
            3600,
        )
    }

    /// Entries are stored under `right_ts_field`, not a hard-coded `record_ts`: an
    /// exact-time probe (lag 0) hits only at the configured column's value.
    #[test]
    fn ingest_batch_temporal_uses_right_ts_field() {
        let tcfg = temporal_cfg("right_ts_field: nav_ts\n");
        let tlt = temporal_table();
        let ts = Arc::new(Int64Array::from(vec![1_700_000_100_i64, 1_700_000_200]));
        assert_eq!(ingest_batch_temporal(&temporal_batch("nav_ts", ts), &tcfg, &tlt).unwrap(), 2);
        assert_eq!(tlt.probe_at("mac0", 1_700_000_100, 0).unwrap().record_ts, 1_700_000_100);
        assert_eq!(tlt.probe_at("mac1", 1_700_000_200, 0).unwrap().record_ts, 1_700_000_200);
    }

    #[test]
    fn ingest_batch_temporal_defaults_to_record_ts() {
        let tcfg = temporal_cfg("");
        let tlt = temporal_table();
        let ts = Arc::new(Int64Array::from(vec![1_700_000_100_i64]));
        assert_eq!(ingest_batch_temporal(&temporal_batch("record_ts", ts), &tcfg, &tlt).unwrap(), 1);
        assert_eq!(tlt.probe_at("mac0", 1_700_000_100, 0).unwrap().record_ts, 1_700_000_100);
    }

    #[test]
    fn ingest_batch_temporal_normalises_ms_to_seconds() {
        let tcfg = temporal_cfg("right_ts_field: nav_ts\n");
        let tlt = temporal_table();
        let ts = Arc::new(Int64Array::from(vec![1_700_000_100_123_i64]));
        ingest_batch_temporal(&temporal_batch("nav_ts", ts), &tcfg, &tlt).unwrap();
        assert_eq!(tlt.probe_at("mac0", 1_700_000_100, 0).unwrap().record_ts, 1_700_000_100);
    }

    /// A batch without a usable timestamp column is rejected whole instead of storing
    /// every row at ts=0; rows with a null timestamp are skipped.
    #[test]
    fn ingest_batch_temporal_rejects_missing_ts_and_skips_null_rows() {
        let tcfg = temporal_cfg("right_ts_field: nav_ts\n");
        let tlt = temporal_table();
        let ts = Arc::new(Int64Array::from(vec![1_700_000_100_i64]));
        let err = ingest_batch_temporal(&temporal_batch("record_ts", ts), &tcfg, &tlt).unwrap_err();
        assert!(err.to_string().contains("right_ts_field 'nav_ts' not found"), "{err}");
        assert_eq!(tlt.key_count(), 0);

        let ts = Arc::new(Int64Array::from(vec![None, Some(1_700_000_100_i64)]));
        assert_eq!(ingest_batch_temporal(&temporal_batch("nav_ts", ts), &tcfg, &tlt).unwrap(), 1);
        assert!(tlt.probe_at("mac0", 0, i64::MAX).is_none());
        assert!(tlt.probe_at("mac1", 1_700_000_100, 0).is_some());
    }

    /// The startup check against the secondary source's schema names the join, the
    /// column and what the schema does have.
    #[test]
    fn right_ts_column_index_reports_missing_and_non_int64() {
        let ts = Arc::new(Int64Array::from(vec![1_i64]));
        let schema = temporal_batch("record_ts", ts).schema();
        assert_eq!(right_ts_column_index("mmcms", "record_ts", &schema).unwrap(), 1);

        let err = right_ts_column_index("mmcms", "nav_ts", &schema).unwrap_err().to_string();
        assert_eq!(
            err,
            "temporal_join 'mmcms': right_ts_field 'nav_ts' not found in the secondary source schema \
             (available columns: macaddr (Utf8), record_ts (Int64), carrier_id (Utf8))"
        );

        let ts = Arc::new(StringArray::from(vec!["2026-11-02T00:00:00Z"]));
        let schema = temporal_batch("nav_ts", ts).schema();
        let err = right_ts_column_index("mmcms", "nav_ts", &schema).unwrap_err().to_string();
        assert_eq!(
            err,
            "temporal_join 'mmcms': right_ts_field 'nav_ts' must be Int64, got Utf8 \
             (available columns: macaddr (Utf8), nav_ts (Utf8), carrier_id (Utf8))"
        );
    }
}
