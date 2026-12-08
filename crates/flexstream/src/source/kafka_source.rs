//! Kafka source — consume a topic and decode Confluent-framed Avro into Arrow.
//!
//! # How the schema is chosen (read this before changing anything here)
//!
//! This is the consumer half of the contract whose producer half lives in
//! [`crate::sink::kafka_producer`]. Both sides must resolve from **one** store, keyed
//! the same way. Two stores drift, and a consumer reading the stale one produces a
//! healthy pipeline full of wrong values.
//!
//! **At startup** — `resolve_value_schema`, the single choke point for all four
//! consumer types (primary source, union sources, stream-join and temporal-join
//! secondary sources):
//!
//! ```text
//! read the {topic_id}-value subject
//!   ├─ absent or registry unreachable -> FAIL. Do not start.
//!   └─ present -> this body IS the pipeline's column set
//! ```
//!
//! **Per message** — [`crate::transform::avro_decoder::decode_batch_with_stats`]:
//!
//! ```text
//! id on the wire -> fetch that exact schema (cached), decode, map fields BY NAME
//! no id, or the id cannot be fetched
//!   -> decode with the startup schema, COUNT it, warn once per source
//! ```
//!
//! # Mandatory, and why
//!
//! - **`{topic_id}-value` must exist, or the pipeline does not start.** The topic id is
//!   the real Kafka topic name, so this is the subject written by a platform that
//!   registers a schema when it provisions the topic, and the one any standard Confluent
//!   client uses. Do not add a second tier here. A fallback store is not resilience: it
//!   is two sources of truth that nothing keeps in step, and nothing reports which one a
//!   given pod resolved.
//! - **Do not consult `KafkaConnection::value_schema_json`** (the topic metadata some
//!   auth providers attach to a resolved connection). It is a second copy of this
//!   schema. See `resolve_value_schema`.
//! - **Do not derive a column set from the first batch, or null-fill your way past a
//!   missing schema.** The startup schema decides which columns exist all the way to
//!   the sink, and that is not recoverable per message: no later decode, however
//!   correct, can add back a column the startup schema never declared.
//! - **Field mapping is by name, never by position** — except on the fallback path,
//!   which is why that path is counted. Two schemas of the same shape with two
//!   same-typed fields transposed both decode without error, so the count is the only
//!   signal that anything is wrong. Keep `flexstream_avro_fallback_decodes_total` wired
//!   up in any new decode path you add.
//!
//! # What fails, deliberately
//!
//! | condition | behaviour |
//! |---|---|
//! | `{topic_id}-value` absent | startup error, pipeline does not run |
//! | registry unreachable at startup | startup error (never mistaken for "absent") |
//! | message id not fetchable | startup schema, counted + warned once — not fatal |
//! | producer sends unframed messages | startup schema for every message, counted |

use anyhow::{Context, Result};
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::config::pipeline::{PipelineConfig, SourceConfig};
use crate::engine::stage::StageBatch;
use crate::source::factory::{Source, SourceBatch};
use crate::source::kafka_consumer::{ManagedConsumer, KafkaBatch};
use crate::source::schema_registry::{self, SchemaRegistryClient};
use flexstream_kafka_client::{
    kafka_auth_provider, KafkaConnection, KafkaRole,
    KafkaTarget,
};

/// Build a [`KafkaTarget`] for a source, carrying the resolved credentials so a
/// token-minting [`flexstream_kafka_client::KafkaAuthProvider`] can authenticate.
/// A liveness restart only replays without a gap when the stuck threshold is
/// below `max_replay_seconds`; otherwise the restart seeks to End (CPENG-1372).
fn warn_if_threshold_above_replay(topic: &str, max_replay_seconds: u64) {
    let threshold = crate::source::source_health::stuck_threshold_secs();
    if crate::source::source_health::liveness_enabled() && threshold >= max_replay_seconds as i64 {
        warn!(topic, stuck_threshold_secs = threshold, max_replay_seconds,
            "STUCK_THRESHOLD_SECS >= max_replay_seconds: a liveness restart will seek to End and leave a gap");
    }
}

pub(crate) fn source_target(src: &SourceConfig, auth: &crate::config::pipeline::ResolvedAuth) -> KafkaTarget {
    KafkaTarget {
        role: Some(KafkaRole::Source),
        env: src.env.clone(),
        stream_id: Some(src.topic_id.clone()),
        topic: Some(src.topic_name.clone()),
        username: Some(auth.username.clone()),
        password: Some(auth.password.clone()),
    }
}

/// Resolve a source's **startup schema** from the Schema Registry `{topic_id}-value`
/// subject. An absent subject is a hard error.
///
/// This schema does two jobs, and the second is why an absent subject cannot be
/// papered over:
///
/// - it is the fallback used to decode any message that carries no Confluent schema id
///   (or whose id cannot be fetched), and
/// - it defines the pipeline's Arrow column set, from here all the way to the sink.
///
/// The column set is not recoverable per message: however well a later message decodes,
/// nothing can add back a column the startup schema never declared. A guessed column
/// set — taken from a second store, or from whichever batch happens to arrive first —
/// therefore corrupts every row downstream and reports nothing. Hence one store, and no
/// schema means no start.
///
/// `KafkaConnection::value_schema_json` — the topic metadata an auth provider may attach
/// to a resolved connection — is deliberately **not** consulted, which is why no
/// connection is passed in. It is a second copy of the same schema with nothing keeping
/// it in step with the registry; reading it here while the producer reads the registry
/// is how the two sides come to disagree. Ignoring it costs nothing: a provider that
/// supplies it reads it from the same topic-metadata call that yields the bootstrap
/// servers, so no request is saved by using it.
pub(crate) async fn resolve_value_schema(
    topic_id: &str,
    topic_name: &str,
    registry: &SchemaRegistryClient,
) -> Result<String> {
    let subject = schema_registry::value_subject(topic_id);
    let cached = registry
        .get_latest_schema_opt(&subject)
        .await
        .with_context(|| format!(
            "topic '{}': could not reach the Schema Registry to resolve subject '{}'",
            topic_name, subject
        ))?
        .ok_or_else(|| anyhow::anyhow!(
            "topic '{}': Schema Registry subject '{}' does not exist. A consumer's column set \
             comes from this subject alone — refusing to start rather than invent one. Either \
             the topic was created without a schema, or its producer has never registered one.",
            topic_name, subject
        ))?;

    info!(
        topic = %topic_name,
        subject = %subject,
        schema_id = cached.schema_id,
        fields = schema_registry::record_field_count(&cached.avro_schema).unwrap_or(0),
        "Startup schema resolved"
    );
    Ok(cached.schema_json)
}

/// Build a [`SchemaRegistryClient`] from the resolved connection's registry URL.
pub(crate) fn registry_client(conn: &KafkaConnection) -> Result<SchemaRegistryClient> {
    let url = conn.schema_registry_url.as_deref().ok_or_else(|| {
        anyhow::anyhow!(
            "no schema-registry URL available for Avro decode; set KAFKA_SCHEMA_REGISTRY_URL \
             or register a KafkaAuthProvider that supplies one"
        )
    })?;
    SchemaRegistryClient::new(url)
}

pub struct KafkaSource {
    rx: mpsc::Receiver<KafkaBatch>,
    avro_schema: Arc<apache_avro::Schema>,
    arrow_schema: Arc<arrow::datatypes::Schema>,
    unified_arrow_schema: Arc<arrow::datatypes::Schema>,
    union_avro_schemas: Vec<apache_avro::Schema>,
    union_arrow_schemas: Vec<arrow::datatypes::Schema>,
    union_active: bool,
    _event_watermark_field: Option<String>,
    _token_refresh_handles: Vec<std::thread::JoinHandle<()>>,
    /// Per-source Schema Registry clients.
    /// Index 0 = primary source, index N = union_sources[N-1].
    /// Each source uses its own registry so AU schema_ids don't collide with US schema_ids.
    source_registry_clients: Vec<SchemaRegistryClient>,
    /// Per-source schema caches: schema_id → parsed AvroSchema.
    /// Indexed same as source_registry_clients. Isolated to prevent cross-registry
    /// schema_id collisions (GCPPROD and GCPAUPROD can have same int IDs, different schemas).
    source_schema_caches: Vec<HashMap<i32, Arc<apache_avro::Schema>>>,
    /// Kafka topic per source, indexed like source_registry_clients. Stamped
    /// on every SourceBatch so checkpoint offsets are keyed by topic.
    source_topics: Vec<Arc<str>>,
    /// Counts messages that had to be decoded with the startup schema.
    fallback_reporter: crate::transform::avro_decoder::FallbackReporter,
    metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>,
}

impl KafkaSource {
    /// Encapsulates connection resolution, Schema Registry access, and Consumer init.
    pub async fn build(config: &PipelineConfig, auth: &crate::config::pipeline::ResolvedAuth, partition_count: Arc<AtomicUsize>, metrics: Arc<crate::metrics::prometheus::FlexStreamMetrics>, checkpoint_offsets: HashMap<String, Vec<(i32, i64)>>) -> Result<Self> {
        // 1-2. Resolve the connection (bootstrap, auth, registry URL) via the
        // registered Kafka auth provider.
        debug!("Resolving Kafka source connection...");
        let mut conn = kafka_auth_provider()
            .resolve(&source_target(&config.source, auth))
            .await?;
        info!(servers = %conn.bootstrap_servers, "Kafka source connection resolved");

        // Schema Registry client — created upfront so it can also be used later for
        // per-message schema_id lookups (producers encoding with an older schema).
        let primary_registry_client = registry_client(&conn)?;

        // The startup schema: {topic_id}-value, or the pipeline does not start.
        let schema_json = resolve_value_schema(
            &config.source.topic_id,
            &config.source.topic_name,
            &primary_registry_client,
        )
        .await?;
        let avro_schema = apache_avro::Schema::parse_str(&schema_json).context("Failed to parse Avro schema")?;
        let mut arrow_schema = crate::transform::avro_decoder::avro_to_arrow_schema(&avro_schema)?;

        // Apply explicit type mappings if configured
        if let Some(ref transform) = config.transform {
            let mut fields = arrow_schema.fields().to_vec();
            for mapping in &transform.avro_fields {
                if let Ok(idx) = arrow_schema.index_of(&mapping.source) {
                    let target_type = match mapping.field_type.as_str() {
                        "timestamp_s" => arrow::datatypes::DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None),
                        "timestamp_ms" => arrow::datatypes::DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, None),
                        "i32" => arrow::datatypes::DataType::Int32,
                        "i64" => arrow::datatypes::DataType::Int64,
                        "f32" | "float32" => arrow::datatypes::DataType::Float32,
                        "f64" | "float64" => arrow::datatypes::DataType::Float64,
                        "string" => arrow::datatypes::DataType::Utf8,
                        "enum16" | "dict16" => arrow::datatypes::DataType::Dictionary(
                            Box::new(arrow::datatypes::DataType::UInt16),
                            Box::new(arrow::datatypes::DataType::Utf8)
                        ),
                        _ => fields[idx].data_type().clone(),
                    };
                    let f = &fields[idx];
                    fields[idx] = std::sync::Arc::new(arrow::datatypes::Field::new(f.name(), target_type, f.is_nullable()));
                }
            }
            arrow_schema = arrow::datatypes::Schema::new(fields);
        }

        // ─── Per-source registry clients (one per source, including primary) ─────
        // Index 0 = primary, index 1..N = union sources.
        // Each source gets its own client so schema_id lookups go to the correct
        // registry (GCPPROD IDs must not be looked up in the GCPAUPROD registry
        // and vice-versa — same integer IDs map to different schemas per region).
        let mut source_registry_clients: Vec<SchemaRegistryClient> = vec![primary_registry_client];

        // ─── UNION sources: fetch schemas ───────────────────────────────────────
        let union_active = config.union_enabled && !config.union_sources.is_empty();
        let mut union_avro_schemas: Vec<apache_avro::Schema> = vec![avro_schema.clone()];
        let mut union_arrow_schemas: Vec<arrow::datatypes::Schema> = vec![arrow_schema.clone()];

        if !union_active && !config.union_sources.is_empty() {
            warn!("union_sources configured but union_enabled is false — UNION is disabled");
        }

        for (i, union_src) in config.union_sources.iter().enumerate() {
            if !union_active { break; }
            let u_conn = kafka_auth_provider().resolve(&source_target(union_src, auth)).await?;
            let u_registry = registry_client(&u_conn)?;
            let u_schema_json = resolve_value_schema(
                &union_src.topic_id,
                &union_src.topic_name,
                &u_registry,
            )
            .await?;
            let u_avro = apache_avro::Schema::parse_str(&u_schema_json)
                .context(format!("Failed to parse UNION source {} Avro schema", i + 1))?;
            let u_arrow = crate::transform::avro_decoder::avro_to_arrow_schema(&u_avro)?;
            info!(
                source_index = i + 1,
                topic = %union_src.topic_name,
                arrow_cols = u_arrow.fields().len(),
                "UNION source schema parsed"
            );
            union_avro_schemas.push(u_avro);
            union_arrow_schemas.push(u_arrow);
            source_registry_clients.push(u_registry);
        }

        let source_schema_caches: Vec<HashMap<i32, Arc<apache_avro::Schema>>> =
            (0..source_registry_clients.len()).map(|_| HashMap::new()).collect();

        let unified_arrow_schema = Arc::new(if union_active {
            let schema_refs: Vec<&arrow::datatypes::Schema> = union_arrow_schemas.iter().collect();
            let unified = crate::transform::avro_decoder::merge_arrow_schemas(&schema_refs);
            info!(
                union_sources = config.union_sources.len(),
                unified_cols = unified.fields().len(),
                "Unified UNION schema computed"
            );
            unified
        } else {
            arrow_schema.clone()
        });

        // 3. OAuth context — the provider wired the token + auto-refresh into the
        // connection; `build_context` spawns the refresh task (detached).
        let oauth_ctx = conn.build_context();
        // Refresh tasks run detached; nothing to own here (kept for struct shape).
        let token_refresh_handles: Vec<std::thread::JoinHandle<()>> = Vec::new();

        // 4. Kafka Client Config
        let seek_to_latest = config.source.startup_mode == crate::config::pipeline::StartupMode::LatestOffset;
        let consumer_config =
            config.source.client_config(&conn.connection_config);

        // 5. Consumer Creation
        let kafka_topic = &config.source.topic_id;
        let consumer = ManagedConsumer::new(
            &consumer_config,
            kafka_topic,
            oauth_ctx,
            config.source.batch_size,
            config.source.batch_timeout_ms,
            seek_to_latest,
            partition_count.clone(),
            metrics.partition_count.clone(),
        )?;
        let consumer = match config.source.startup_replay_seconds {
            Some(secs) => consumer.with_replay_seconds(secs),
            None => consumer,
        };
        let consumer = consumer.with_health(
            metrics.source_health.register("0", config.source.topic_name.clone()),
        );
        warn_if_threshold_above_replay(&config.source.topic_name, config.source.max_replay_seconds);

        let (tx, rx) = mpsc::channel(512);
        // Clone before primary spawn so union consumers can share the same channel.
        let union_tx = tx.clone();
        let consumer_arc = Arc::new(consumer);

        // Each consumer gets only its own topic's offsets. A topic with no
        // entry falls back to its startup_mode (seek to End for latest-offset).
        let primary_offsets = checkpoint_offsets.get(kafka_topic.as_str()).cloned();
        tokio::spawn(async move {
            if let Err(e) = consumer_arc.run(tx, primary_offsets).await {
                warn!(error = %e, "Kafka consumer background task failed");
            }
        });

        // ─── UNION consumers: one per union_source, same channel as primary ────
        if union_active {
            for (i, union_src) in config.union_sources.iter().enumerate() {
                let source_index = i + 1;
                let mut u_conn = kafka_auth_provider()
                    .resolve(&source_target(union_src, auth))
                    .await?;
                let u_oauth = u_conn.build_context();
                let u_consumer_config =
                    union_src.client_config(&u_conn.connection_config);
                let u_seek_latest = union_src.startup_mode == crate::config::pipeline::StartupMode::LatestOffset;
                let u_consumer = ManagedConsumer::with_source_index(
                    &u_consumer_config,
                    &union_src.topic_id,
                    u_oauth,
                    union_src.batch_size,
                    union_src.batch_timeout_ms,
                    u_seek_latest,
                    source_index,
                    partition_count.clone(),
                    metrics.partition_count.clone(),
                )?;
                let u_consumer = match union_src.startup_replay_seconds {
                    Some(secs) => u_consumer.with_replay_seconds(secs),
                    None => u_consumer,
                };
                let u_consumer = u_consumer.with_health(
                    metrics.source_health.register(source_index.to_string(), union_src.topic_name.clone()),
                );
                warn_if_threshold_above_replay(&union_src.topic_name, union_src.max_replay_seconds);
                let u_tx = union_tx.clone();
                let u_topic = union_src.topic_name.clone();
                let u_offsets = checkpoint_offsets.get(union_src.topic_id.as_str()).cloned();
                info!(source_index, topic = %u_topic, checkpoint_offsets = u_offsets.is_some(), "Spawning UNION consumer");
                tokio::spawn(async move {
                    if let Err(e) = u_consumer.run(u_tx, u_offsets).await {
                        error!(source_index, topic = %u_topic, error = %e, "UNION consumer failed");
                    }
                });
            }
        }
        let mut source_topics: Vec<Arc<str>> = vec![Arc::from(config.source.topic_id.as_str())];
        if union_active {
            source_topics.extend(config.union_sources.iter().map(|u| Arc::from(u.topic_id.as_str())));
        }

        // Drop the union sender — channel closes when all active consumers finish.
        drop(union_tx);

        Ok(Self {
            rx,
            avro_schema: Arc::new(avro_schema),
            arrow_schema: Arc::new(arrow_schema),
            unified_arrow_schema,
            union_avro_schemas,
            union_arrow_schemas,
            union_active,
            _event_watermark_field: config.source.event_watermark.clone(),
            _token_refresh_handles: token_refresh_handles,
            source_registry_clients,
            source_schema_caches,
            source_topics,
            fallback_reporter: crate::transform::avro_decoder::FallbackReporter::new(
                config.source.topic_name.clone(),
            ),
            metrics,
        })
    }
}

#[async_trait]
impl Source for KafkaSource {
    async fn next_batch(&mut self) -> Result<Option<SourceBatch>> {
        if let Some(batch) = self.rx.recv().await {
            let payloads: Vec<&[u8]> = batch.messages.iter().map(|m| m.payload.as_slice()).collect();

            // Route schema_id lookups to the registry for this batch's source.
            // src_idx=0 → primary registry; src_idx=N → union source N's registry.
            // This prevents GCPAUPROD schema_ids from being looked up in the GCPPROD
            // registry (same integer IDs, completely different schemas).
            let src_idx = batch.source_index;
            let cache_idx = src_idx.min(self.source_schema_caches.len().saturating_sub(1));

            {
                use std::collections::HashSet;
                let unknown: HashSet<i32> = payloads.iter()
                    .filter_map(|p| SchemaRegistryClient::extract_schema_id(p))
                    .filter(|id| !self.source_schema_caches[cache_idx].contains_key(id))
                    .collect();
                for id in unknown {
                    match self.source_registry_clients[cache_idx].get_schema_by_id(id).await {
                        Ok(cached) => {
                            info!(schema_id = id, source_index = src_idx, "Fetched schema from registry for per-message decode");
                            self.source_schema_caches[cache_idx].insert(id, Arc::new(cached.avro_schema));
                        }
                        Err(e) => {
                            warn!(schema_id = id, source_index = src_idx, error = %e,
                                "Failed to fetch schema by ID — will use fallback schema for these messages");
                        }
                    }
                }
            }

            // Decode Avro using the per-source schema and per-source schema cache.
            let (decode_avro, decode_arrow) = if self.union_active && src_idx > 0 && src_idx < self.union_avro_schemas.len() {
                (&self.union_avro_schemas[src_idx], &self.union_arrow_schemas[src_idx])
            } else {
                (self.avro_schema.as_ref(), self.arrow_schema.as_ref())
            };

            let decoded_batch = match crate::transform::avro_decoder::decode_batch_with_stats(&payloads, &self.source_schema_caches[cache_idx], decode_avro, decode_arrow) {
                Ok((b, stats)) => {
                    self.fallback_reporter.record(stats, &self.metrics);
                    b
                }
                Err(e) => return Err(e),
            };

            // Project union batches onto the unified schema and inject __source_index__.
            // The "Refactor pipeline orchestration" change moved Avro decode here but dropped
            // this step (it used to live in pipeline.rs). route_by_field, table_merge and the
            // windowed aggregation path all depend on both a consistent cross-source schema and
            // the __source_index__ tag; without it union pipelines silently mis-route.
            let decoded_batch = if self.union_active {
                use arrow::array::{ArrayRef, Int64Array};
                use arrow::datatypes::{DataType, Field, Schema};
                use arrow::record_batch::RecordBatch;

                let projected = crate::transform::avro_decoder::project_batch_to_unified(
                    &decoded_batch,
                    Arc::clone(&self.unified_arrow_schema),
                )
                .unwrap_or_else(|e| {
                    warn!(error = %e, source_index = src_idx, "Union projection failed — using raw batch");
                    decoded_batch.clone()
                });

                let num_rows = projected.num_rows();
                let source_index_array = Int64Array::from(vec![src_idx as i64; num_rows]);
                let mut columns: Vec<ArrayRef> = projected.columns().to_vec();
                let mut fields: Vec<Arc<Field>> = projected.schema().fields().iter().cloned().collect();
                // Drop any pre-existing __source_index__ (e.g. from unified-schema null fill).
                if let Some(pos) = fields.iter().position(|f| f.name() == "__source_index__") {
                    fields.remove(pos);
                    columns.remove(pos);
                }
                fields.push(Arc::new(Field::new("__source_index__", DataType::Int64, false)));
                columns.push(Arc::new(source_index_array) as ArrayRef);
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap_or_else(|e| {
                    warn!(error = %e, "Failed to add __source_index__ column");
                    projected
                })
            } else {
                decoded_batch
            };

            // Synthesize __kafka_timestamp__ (ms) from Kafka message metadata so state-TTL
            // stages (direct_state_update) have an event-time clock instead of wall-clock.
            // Also dropped by the decode refactor; mirrors the original pipeline.rs behavior.
            // payloads is a 1:1 map of batch.messages, so row counts line up.
            let decoded_batch = {
                use arrow::array::{Array, Int64Array};
                use arrow::datatypes::{DataType, Field, Schema};
                use arrow::record_batch::RecordBatch;

                let ts_values: Vec<i64> = batch.messages.iter().map(|m| m.timestamp_ms).collect();
                if ts_values.len() == decoded_batch.num_rows() {
                    let ts_array = Arc::new(Int64Array::from(ts_values)) as Arc<dyn Array>;
                    let mut fields: Vec<Field> =
                        decoded_batch.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
                    let mut columns: Vec<Arc<dyn Array>> = decoded_batch.columns().to_vec();
                    fields.push(Field::new("__kafka_timestamp__", DataType::Int64, false));
                    columns.push(ts_array);
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap_or(decoded_batch)
                } else {
                    decoded_batch
                }
            };

            // Calculate max event time from watermark field (or use max timestamp_ms)
            let max_event_time = batch.messages.iter().map(|m| m.timestamp_ms).max().unwrap_or(0);
            
            let stage_batch = StageBatch::new(decoded_batch, max_event_time);
            
            Ok(Some(SourceBatch {
                batch: stage_batch,
                partition: batch.partition,
                offset: batch.high_watermark_offset,
                topic: self.source_topics.get(src_idx).cloned()
                    .unwrap_or_else(|| self.source_topics[0].clone()),
                source_index: src_idx,
            }))
        } else {
            Ok(None)
        }
    }

    fn get_cursors(&self) -> HashMap<i32, String> {
        HashMap::new()
    }

    fn seek(&mut self, _cursors: HashMap<i32, String>) -> Result<()> {
        Ok(())
    }
}
