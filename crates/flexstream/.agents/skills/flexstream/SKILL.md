---
name: flexstream
description: FlexStream — Rust Kafka-to-*Flex streaming engine. Zero-copy Arrow columnar pipeline with Avro decode, JSON unnest, MAP extract, LAG deltas, predicate routing (route_by_predicate / route_by_field), tumbling/hop windows, GROUP BY aggregation, multi-topic JOINs, pre/post-aggregation expressions, BQ dimension enrichment, inline valid/invalid split, in-process partition merge for compaction, and MFB/GFB/H3F/DGF output to GCS with streaming manifests.
---

# FlexStream — Kafka-to-*Flex Streaming Engine

Purpose-built Rust engine replacing Apache Flink. Consumes Kafka topics (Avro), applies zero-copy columnar transforms and windowed aggregation, writes MFB/GFB binary shards to GCS. **46K lines of Rust, zero hardcoded pipeline logic, zero-copy from Avro decode to *Flex encode.**

> [!IMPORTANT]
> FlexStream is **fully declarative** — all pipeline behavior is defined in YAML. No code changes needed for new pipelines. Use `/flex-create-streaming-job` to scaffold, `/flex-deploy-stream` to deploy.

## When to Use This Skill

- Creating or modifying pipeline YAML configs
- Adding new Kafka source topics or multi-topic JOINs
- Modifying transform stages (flatten, LAG, window, derive, expressions)
- Debugging Avro decode, schema resolution, or enrichment JOINs
- Adjusting shard timing, flush modes, or GCS output
- Enabling or tuning in-process partition merge / compaction (`merge_partitions`)
- Working on streaming manifests (columns, time grains, compaction grain)
- Setting up monitoring dashboards
- Deploying pipelines to GKE

## Architecture

```
Kafka
  │
  ├── Primary source (Avro)      ─── Schema Registry ───┐
  ├── Additional sources (NDR)   ─── Per-source schema ──┤
  │                                                      │
  ▼                                                      ▼
┌───────────────────────────────────────────────────────────┐
│                   FlexStream Engine                       │
│                                                           │
│  AutoTuner: 5-tier classify → derive all internal params  │
│                                                           │
│  ┌─────────────────────────────────────────────────────┐  │
│  │          StageChainExecutor (composable)            │  │
│  │                                                     │  │
│  │  StageBatch → [Stage₁] → [Stage₂] → ... → [Stageₙ] │  │
│  │                                                     │  │
│  │  Any combination of 33 stage types in any order:    │  │
│  │    avro_decode, map_extract, json_unnest, lag,      │  │
│  │    route_by_field, row_filter, fan_out,             │  │
│  │    column_transform, expression, enrich, join,      │  │
│  │    derive, window_assign, window_flush, aggregate,  │  │
│  │    stateful_pivot, h3_enrich, avro_translate,       │  │
│  │    log_bloom, log_embed, log_anomaly, log_alert,    │  │
│  │    webhook_dispatch, regional_incident_flatten,     │  │
│  │    kv_array_extract, column_select, melt,           │  │
│  │    vstat_unnest, conditional_column, array_project, │  │
│  │    array_enrich, array_collect, ai_causal_clustering│  │
│  └─────────────────────────────────────────────────────┘  │
│                                                           │
│  Pipeline config: YAML (gs:// or local path)              │
│  State: DashMap (~5 MB / 100K keys, lock-free)            │
│  Concurrency: per-partition tokio task lanes               │
│  Hot reload: ConfigWatcher polls YAML for stage changes    │
│  Error handling: per-stage ErrorPolicy (skip|retry|halt)   │
│  Endpoints: /healthz  /readyz  /metrics                   │
└───────────────────────────────────────────────────────────┘
  │                              │
  ▼                              ▼
GCS (MFB/GFB shards + manifest)   Kafka (loopback)   BigQuery (streaming inserts)
```

> [!IMPORTANT]
> FlexStream uses a **composable stage chain** architecture. The old L1/L2 branching has been replaced by a `StageChainExecutor` that runs an ordered array of `Stage` trait objects. Existing YAML configs using `transform:` and `processing:` keys are auto-desugared to stage arrays for full backward compatibility.

---

## Factory Pattern Architecture — MANDATORY COMPLIANCE

> [!CAUTION]
> **ALL changes to the core pipeline MUST follow the factory pattern below. This is a non-negotiable architectural invariant. Any modification that bypasses these factories, introduces hardcoded pipeline logic, or violates zero-copy is REJECTED.**

FlexStream is a **stateful streaming pipeline** built on three factories that compose the entire runtime from declarative YAML. No pipeline logic exists outside these factories. New features are added by extending the factories — never by modifying the orchestrator (`pipeline.rs`) or inserting logic between factory boundaries.

### The Three Factories

```
┌──────────────────────────────────────────────────────────────────────────┐
│                          pipeline.rs (Orchestrator)                      │
│                                                                          │
│   1. SOURCE FACTORY                                                      │
│      kafka_source.rs → ManagedConsumer::new(config)                      │
│      ↓ yields KafkaBatch (raw Avro bytes)                                │
│                                                                          │
│   2. STAGE FACTORY                                                       │
│      stage_factory.rs → build_executor(&[StageConfig], config, deps)     │
│      ↓ maps StageConfig variants → Box<dyn Stage> trait objects          │
│      ↓ returns StageChainExecutor { stages: Vec<InstrumentedStage> }     │
│      ↓ processes StageBatch → Vec<StageBatch> (Arrow RecordBatch)        │
│                                                                          │
│   3. SINK FACTORY                                                        │
│      sink/factory.rs → SinkFactory::build_sinks(config)                  │
│      ↓ maps output config → Vec<Box<dyn Sink>>                           │
│      ↓ GCS (*Flex encode), BigQuery (Storage Write API), Kafka (loopback)│
│                                                                          │
│   Orchestrator loop (per-partition tokio task):                           │
│     source.recv() → executor.run(batch) → for sink in sinks { write() }  │
└──────────────────────────────────────────────────────────────────────────┘
```

### Source Factory (`src/source/`)

| Component | File | Responsibility |
|-----------|------|----------------|
| `ManagedConsumer` | `kafka_consumer.rs` | Kafka consumer with batch yielding, offset tracking, throughput metrics |
| `KafkaSource` | `kafka_source.rs` | Wraps `ManagedConsumer`, handles partition assignment, yields `KafkaBatch` |

**Extension point:** To add a new source type (e.g., Pub/Sub, Kinesis), implement a new source module that yields the same `KafkaBatch` contract and wire it via `config.source.type` in `kafka_source.rs`. Never modify the orchestrator loop.

### Stage Factory (`src/engine/stage_factory.rs`)

The **single entry point** for constructing the composable runtime:

```rust
pub fn build_executor(
    stage_configs: &[StageConfig],   // From YAML → resolve_stages()
    config: &PipelineConfig,
    deps: &ExecutorDependencies,     // GCS writer, BQ pool, lookup tables, partition count
) -> Result<StageChainExecutor>
```

**How to add a new stage type:**

1. **Define the variant** in `StageConfig` enum (`src/engine/stage.rs`)
2. **Implement the stage** as `impl Stage` in `src/engine/stages/{name}.rs`
3. **Wire the factory** — add a `StageConfig::YourStage { .. } =>` arm in `build_executor()` that constructs `Box<dyn YourStage>`
4. **Add YAML parsing** in `src/config/pipeline.rs` → `resolve_stages()`

> [!CAUTION]
> **NEVER** add pipeline logic directly to `pipeline.rs`. The orchestrator is a generic `source → executor.run() → sinks` loop. All data transformation, routing, enrichment, windowing, and stateful logic MUST live inside a `Stage` implementation wired through the factory.

### Sink Factory (`src/sink/factory.rs`)

```rust
impl SinkFactory {
    pub async fn build_sinks(config, partition_count, metrics, auth) -> Result<Vec<Box<dyn Sink>>>
}
```

The `Sink` trait:
```rust
#[async_trait]
pub trait Sink: Send + Sync {
    async fn write(&self, batch: &StageBatch, partition: i32) -> Result<()>;
    async fn flush(&self) -> Result<()>;
}
```

| Sink | Implementation | Output |
|------|---------------|--------|
| `FlexFormatSink` | `flex_format_sink.rs` | GCS *Flex shards (MFB/GFB/H3F/DGF) via zero-copy encode |
| `BqSink` | `bq_sink.rs` | BigQuery Storage Write API (Avro proto) |
| `KafkaSink` | `kafka_sink.rs` | Kafka loopback (re-publish with optional filter) |

**Extension point:** To add a new sink type, implement `Sink` trait and add construction logic in `SinkFactory::build_sinks()`. The sink receives the **same Arrow `StageBatch`** — it borrows, never clones.

### Stateful Stage Contracts

Stateful stages use **lock-free concurrent data structures** shared across all partition tasks:

| Pattern | Rust Type | Used By |
|---------|-----------|---------|
| Per-entity state | `Arc<DashMap<K, V>>` | LAG, StatefulPivot, LogAnomaly |
| Dedup sets | `Arc<DashSet<String>>` | StatefulPivot, WindowFlush |
| Lookup tables | `Arc<LookupTable>` | Enrich, Join |
| Named state tables | `Arc<StateTable>` from `StateTableRegistry` (`src/state/table.rs`); rows live in a `LookupTable` or, with `storage: arrow`, an `ArrowStore` | DirectStateUpdate, Enrich (`state_table:`), `state_bootstrap` |
| Window stores | `Arc<SharedWindowStore>` | WindowAssign, WindowFlush |

**Rules for stateful stages:**
1. State is constructed in `build_executor()` and passed via `Arc<>` to the stage struct
2. State is shared across partitions (all 30 Kafka partitions process through the same `Stage` instance via `&self`)
3. State eviction MUST have TTL-based cleanup to prevent unbounded growth
4. Cross-map lookups MUST be avoided to prevent AB-BA deadlocks (use single-map atomic operations)
5. New stateful stages MUST be checkpoint-aware: integrate with `CheckpointWriter::write_boundary_snapshot()` and `recovery::restore()`
6. A stage whose state can be preloaded implements the `Stage` trait's `check_state_seed(role)` and `seed_state(role, table, batch)` (`src/engine/stage.rs`). `check_state_seed` runs for every `state_bootstrap` load before anything is fetched; the default rejects, so a `target:` that names a stateless stage fails startup. `seed_state` runs once per snapshot table, in YAML order, before `init()` and the first batch, and must not emit anything — the rows are history, not new events.
7. A named state table has exactly one owner: its `refresh:` block, or its writers (stages and `state_bootstrap`). Declaring a writer on a refresh-owned table fails startup.

### Zero-Copy Enforcement — STRICT RULES

> [!CAUTION]
> The following rules are **absolute**. Violations cause catastrophic memory and performance regressions at production scale (30 partitions × 40K msgs/sec). Every code review MUST verify compliance.

**PERMITTED on the hot path:**
- `arrow::array::Array::value(row)` — pointer deref into contiguous buffer
- `RecordBatch::column(idx)` — Arc pointer, no copy
- `downcast_ref::<T>()` — type-erased pointer cast, no copy
- `arrow::compute::concat_batches()` — metadata merge, buffers are Arc-shared
- `from_raw_parts()` + `extend_from_slice()` — bulk memcpy for encoding
- `DashMap::get()` / `entry()` — lock-free concurrent access

**FORBIDDEN on the hot path:**
- ❌ `RecordBatch::clone()` or `Array::clone()` for data copies (Arc clone of metadata is OK)
- ❌ Per-row `String` allocations (use `&str` borrows from Arrow buffers)
- ❌ Per-row `Vec` allocations (pre-allocate with `with_capacity()`)
- ❌ `arrow::compute::take_record_batch()` for individual rows (use batch-level operations)
- ❌ `serde_json::to_string()` per row (use pre-built byte buffers)
- ❌ `.collect::<Vec<String>>()` on Arrow string columns (iterate with `value(i)`)
- ❌ Any `Box<dyn Any>` or type-erased heap allocations per row
- ❌ Cloning `DashMap` entries (borrow via `.get()` ref guard)

**The single-copy lifecycle:**
```
Kafka bytes → ① DECODE (Avro → Arrow) → stages operate on Arrow buffers → ② ENCODE (Arrow → *Flex) → GCS
                  ↑ ONLY COPY                                                    ↑ memcpy (not serialization)
```

### Compliance Checklist for Core Pipeline Changes

Before merging ANY change to the core pipeline (`engine/`, `source/`, `sink/`), verify:

- [ ] **Factory compliance:** New behavior is wired through `StageConfig` → `build_executor()`, `SinkFactory::build_sinks()`, or source config — NOT hardcoded in `pipeline.rs`
- [ ] **Zero-copy:** No per-row heap allocations on the hot path. `cargo test` + manual review of inner loops
- [ ] **State bounded:** Any new `DashMap`/`DashSet` has TTL-based eviction. State size logged in batch summaries
- [ ] **Deadlock-free:** No cross-map lookups. Single-map operations only within a `DashMap` entry guard
- [ ] **Checkpoint-aware:** New state integrated with checkpoint writer and recovery
- [ ] **YAML-driven:** All configuration is declarative. No environment-variable-driven branching for pipeline logic
- [ ] **Trait-compliant:** New stages implement `Stage` trait. New sinks implement `Sink` trait. No ad-hoc interfaces

| Module | Key Files | Purpose |
|--------|-----------|---------|
| `engine/` | `stage.rs` (799 lines) | **Core**: `Stage` trait, `StageBatch`, `StageChainExecutor`, `StageConfig`, `ErrorPolicy`, `ConfigWatcher` |
| `engine/` | `stage_factory.rs` (870 lines) | `build_executor()`: maps `StageConfig` → concrete `Stage` impls |
| `engine/` | `pipeline.rs` (2,474 lines) | Orchestrator: consume → executor.run() → flush → GCS |
| `engine/stages/` | `avro_decode.rs` | Avro → Arrow RecordBatch (the only copy) |
| `engine/stages/` | `map_extract.rs` | MAP\<STRING,STRING\> → typed columns (simd_json) |
| `engine/stages/` | `json_unnest.rs` | JSON array fan-out → named sub-tables |
| `engine/stages/` | `route_by_field.rs` | String-value fan-out → named sub-tables |
| `engine/stages/` | `lag.rs` | Per-key stateful LAG deltas (CompiledFilter, DashMap) |
| `engine/stages/` | `column_transform.rs` | String ops: lowercase, strip_colons, starts_with, contains |
| `engine/stages/` | `expression.rs` | IF/ELSE + arithmetic (composable: pre-agg AND post-agg) |
| `engine/stages/` | `enrich.rs` | BQ dimension lookup JOINs (pre-aggregation) |
| `engine/stages/` | `window_assign.rs` | Tumbling/hop window accumulation (GROUP BY) |
| `engine/stages/` | `window_flush.rs` | Timer-driven window flush → RecordBatch |
| `engine/stages/` | `join.rs` | Stream + dimension JOINs (post-aggregation) |
| `engine/stages/` | `derive.rs` | Output-level derived columns |
| `engine/` | `aggregator.rs` (1,300 lines) | Zero-alloc batch accumulation, AHash group keys |
| `engine/` | `auto_tuner.rs` (1,192 lines) | Self-tuning: 5-tier classify, EWMA drift, GCS profiles |
| `engine/` | `post_agg.rs` (466 lines) | ColumnResolver with HashMap O(1) lookup |
| `engine/` | `dimension.rs` (380 lines) | BQ dimension loader with pagination |
| `config/` | `pipeline.rs` (796 lines) | YAML config schema with `resolve_stages()` desugaring |
| `transform/` | `avro_decoder.rs` | Schema Registry Avro → Arrow RecordBatch |
| `transform/` | `json_flattener.rs` | JSON blob extraction + array unnest (BroadcastColumn pre-resolve) |
| `transform/` | `map_extractor.rs` | MAP\<STRING,STRING\> → typed columns |
| `transform/` | `lag.rs` | Per-key stateful LAG delta (shared DashMap) |
| `sink/` | `flex_encoder.rs` | Arrow → MFB/H3F binary (zero-copy memcpy) |
| `sink/` | `gfb_encoder.rs` | Arrow → GFB v2 binary (entity-grouped) |
| `sink/` | `gcs_writer.rs` | GCS upload with retry, `shard_filename`, `merged_filename`, `late_filename` helpers |
| `sink/` | `bq_writer.rs` | BigQuery Storage Write API (Avro proto) |
| `sink/` | `manifest.rs` | Streaming manifest writer + shard tracker |
| `sink/` | `kafka_producer.rs` | Kafka loopback re-publish |
| `sink/` | `factory.rs` | **Sink Factory**: `SinkFactory::build_sinks()` — maps output config → `Vec<Box<dyn Sink>>` |
| `source/` | `kafka_consumer.rs` | Managed Kafka consumer with batch yielding |
| `source/` | `kafka_source.rs` | **Source Factory**: `KafkaSource` — wraps `ManagedConsumer`, handles partition assignment |
| `engine/stages/` | `stateful_pivot.rs` | Per-entity EAV→wide row combining with completeness-based emit (DashMap + DashSet state) |
| `engine/stages/` | `melt.rs` | Wide→EAV unpivot for BQ key-value sinks |
| `engine/stages/` | `kv_array_extract.rs` | JSON `{field_name,field_value}` array → typed columns |
| `state/` | `checkpoint.rs` | LAG + GFB state serialization to GCS |
| `state/` | `recovery.rs` | Checkpoint restore on startup |
| `engine/` | `merge.rs` (406 lines) | **In-process partition merge**: `MergeCollector`, `MergeBatch`, `merge_writer_loop` — fan-in per-partition Arrow batches → single merged *Flex file per window |
| `metrics/` | `prometheus.rs` | Counters, gauges, histograms |

---

## Composable Stage Chain Architecture

FlexStream replaces hardcoded L1/L2 branching with a generic **stage chain**. Each stage implements the `Stage` trait, taking `StageBatch` in and producing `Vec<StageBatch>` out.

### Stage Trait

```rust
#[async_trait]
pub trait Stage: Send + Sync {
    async fn process(&self, input: StageBatch, ctx: &StageContext) -> Result<Vec<StageBatch>>;
    fn name(&self) -> &str;
    async fn init(&self, _ctx: &StageContext) -> Result<()> { Ok(()) }
}
```

### StageBatch — Data Flowing Through the Chain

```rust
pub struct StageBatch {
    pub table_name: Option<String>,  // None = default, Some = named sub-table
    pub batch: RecordBatch,          // Arrow columnar payload
    pub epoch: i64,                  // Event timestamp
}
```

Fan-out stages (`json_unnest`) produce multiple named batches. Downstream stages filter by `table_name`.

### StageConfig — 48 Composable Stage Types

One row per variant of the `StageConfig` enum in `src/engine/stage.rs`, which is the authoritative list. Update this count and table whenever a variant is added or removed.

| Stage Type | Purpose | Stateful? | Pipeline Family |
|-----------|---------|:---------:|:---------------:|
| `avro_decode` | Kafka Avro → Arrow RecordBatch | No | All |
| `map_extract` | MAP\<STRING,STRING\> key → typed columns (optional `table:` guard) | No | L1 |
| `json_unnest` | JSON array → named sub-tables (fan-out) | No | L1 |
| `route_by_field` | String-value fan-out → named sub-tables | No | L1 |
| `lag` | Per-key stateful delta (counter → rate); `CompiledFilter` predicate for optional row filtering | Yes (DashMap) | L1 |
| `column_transform` | String ops: lowercase, strip_colons, starts_with | No | L2 |
| `expression` | IF/ELSE + arithmetic (replaces pre_agg AND post_agg) | No | L2 |
| `enrich` | BQ dimension lookup JOIN; with `state_table: <name>` it reads a named state table instead of loading from BigQuery | Yes (LookupTable) | L2 |
| `direct_state_update` | Per-record state updates routed by `source_tag`, no output rows; with `state_table: <name>` it writes a named state table instead of the shared untyped map | Yes (shared map or StateTable) | — |
| `window_assign` | Tumbling/hop/sliding window accumulation | Yes (WindowStore) | L2 / Correlator |
| `window_flush` | Timer-driven window yield with ring-buffer dedup | Yes | L2 / Correlator |
| `join` | Stream + dimension JOINs (post-agg) | Yes (LookupTable) | L2 |
| `derive` | Computed output columns | No | All |
| `h3_enrich` | Lat/lon → H3 cell ID columns (hex enum32 by default; `format: uint64` per level gives the H3F key `h3_cell_id` / a group key) | No | L1 |
| `avro_translate` | JSON → pre-serialized Avro bytes for downstream schema translation | No | L1 |
| `log_bloom` | Tokenize message → Bloom filter binary column | No | **Log** |
| `log_embed` | Vertex AI text embedding → FixedSizeList\<Float32\> column | No | **Log** |
| `log_anomaly` | EWMA anomaly detection → `is_anomaly` + `z_score` columns | Yes (DashMap) | **Log** |
| `log_alert` | Configurable alert rules → webhook notifications with cooldown | Yes (DashMap) | **Log** |
| `webhook_dispatch` | Dual-channel Slack + PagerDuty alert dispatch | Yes (DashMap cooldown) | **Correlator** |
| `kv_array_extract` | JSON `{field_name,field_value}` array → typed columns; optional `target_table` | No | L1 |
| `column_select` | Project batch to a named column subset; optional `target_table` | No | All |
| `stateful_pivot` | Per-entity EAV→wide row combining: accumulates metric values by key, emits complete row when all pivot columns received. Supports `emit_mode: window` (timing-based) and `emit_mode: complete` (completeness-based with flag detection + dedup) | Yes (DashMap + DashSet) | L1 |
| `melt` | Wide→EAV unpivot: converts columnar metrics into `{metric, value, tags}` key-value rows for BQ sinks | No | L1 |
| `vstat_unnest` | Unnest VSTAT nested structures into flat columns | No | L1 |
| `row_filter` | Filter rows by compiled predicate; optional `target_table` guard; supports `CmpOp::In` for set membership | No | All |
| `fan_out` | Parallel predicate-based multi-table fan-out | No | All |
| `regional_incident_flatten` | Flatten regional incident nested structures | No | L1 |
| `conditional_column` | Appends bool/string columns based on if/else equality rules | No | L1 |
| `array_project` | Project JSON struct fields from List<Utf8> into parallel List<scalar> columns | No | L1 |
| `array_enrich` | Enrich List<Int32> elements via BQ-loaded DashMap lookup | Yes (DashMap) | L1 |
| `array_collect` | Build List<T> columns by collecting scalars across records sharing a composite key; modes `trigger`/`tumbling`/`sliding`; types string/i32/i64/f64/struct; `shape: struct` produces `List<Struct<..>>` written as shredded shard columns (plus `struct_groups`) AND encoded as Avro `array<record>` on loopback; optional `max_items` + `state_ttl` | Yes (DashMap) | L1 |
| `thermal_triangulate` | Fuse heat peaks (line of sight + apparent contrast) from many moving thermal sensors into 3D fixes per slot of event time; classify (person/vehicle/train/fire/rooftop/unknown), score anomalies (GeoJSON zones, stationary, growing fire, crowd, unclassified), emit `fixes` and/or one row per H3 cell (`h3_cell_id` UInt64) | Yes (open slots + per-place spots) | L2 |
| `anomaly_score` | Per-key baselines (EWMA z, CUSUM drift, peer-group z) on numeric columns; appends `<m>_z`/`_cusum`/`_peer_z`, `anomaly_score`, `anomaly_reason`; `skip_when`/`settle_when`; `emit: anomalous` filters | Yes (per key + per peer group, TTL) | L2 |
| `acoustic_locate` | Locate and track sound sources from many fixed acoustic sensors' detections (arrival time on a shared clock, level, frequency, classifier): TDOA fixes in 3D, Doppler velocity, Kalman tracks (followed tracks claim their own events first), class drone/decoy/missile, predicted target and ETA; emit `tracks`, `contacts` (sensor → track) and/or `fixes` | Yes (open slots, known sensors, tracks) | L2 |
| `track_behaviour` | Rules over moving entities → alert rows: dark periods (learned coverage + receiver zones), loiter, encounters, zone rules, lane departure (charted lanes + learned transits), position jumps (glitch vs displaced track), identity changes | Yes (per entity, cells, pairs, TTL) | L2 |
| `array_pad` | Extend a List array to a minimum length by appending pad values | No | — |
| `array_enrich_lookup` | Look up each element of a List\<Utf8\> array against a BQ dimension table | Yes (LookupTable) | — |
| `array_aggregate` | avg / sum / min / max / count (and `count_non_null`) over a List array | No | — |
| `array_extract_field` | Extract one field from List\<Struct\> into List\<primitive\>; handles Avro `ARRAY<RECORD>` | No | — |
| `array_filter` | Filter elements of JSON array columns by field conditions | No | — |
| `array_transform` | Apply a math expression to each element of a List\<numeric\> → List\<Float64\> | No | — |
| `map_to_array` | JSON object (Avro MAP) values → List\<Utf8\> | No | — |
| `table_merge` | Merge several named tables into one output table (vertical relabel-and-union; does not combine columns) | No | — |
| `table_join` | Horizontal join across named sub-tables from `json_unnest`; one row per composite key once every source has contributed; sources must be 1:1 (collapse 1:N with `array_collect` first) | Yes | — |
| `temporal_join` | Point-in-time join against a Kafka reference source: each row gets the reference record nearest its timestamp (`match_mode: nearest`, default) or the latest one at or before it (`at_or_before`), within `max_lag_secs` | Yes (TemporalLookupTable) | — |
| `linear_interpolate` | Distribute bytes/counts across time buckets | No | — |
| `slot_window_state_update` | Mini-window aggregation with timeout, writing shared state | Yes | — |
| `state_enrich` | Enrich records with fields from in-memory state | Yes (reads state) | — |
| `value_map` | Inline key-value mapping of string values to typed outputs | No | — |
| `type_cast` | Convert columns between Arrow types (e.g. String `group_by` columns back to Int32/Int64 after aggregation) | No | — |
| `custom` | A stage registered at runtime with `register_stage_factory`; never parsed by the derived deserializer — `deserialize_stages` builds it when a `type:` matches a registered factory | Depends | — |

Two things appear in older docs as stages but are not `StageConfig` types, so they are not counted above:
- **`aggregate`** (`AggregateStage`, GROUP BY with windows) is built by the stage factory from a `processing:` window config, not from a `type:` entry.
- **`ai_causal_clustering`** is commented out in the open-core build (its `StageConfig` variant and module are disabled), so it cannot be used from this repo.

### StageChainExecutor

Runs stages sequentially, fanning out on multi-output stages:

```rust
pub struct StageChainExecutor { stages: Vec<InstrumentedStage> }

impl StageChainExecutor {
    pub async fn run(&self, input: StageBatch, ctx: &StageContext) -> Result<Vec<StageBatch>> {
        let mut batches = vec![input];
        for stage in &self.stages {
            let mut next = Vec::new();
            for batch in batches {
                next.extend(stage.process(batch, ctx).await?);
            }
            batches = next;
        }
        Ok(batches)
    }
}
```

### ErrorPolicy — Per-Stage Error Handling

```yaml
stages:
  - type: enrich
    on_error: retry        # retry (default 3×), skip, or halt
```

| Policy | Behavior |
|--------|----------|
| `skip` | Drop batch, log warning, continue (default) |
| `retry` | Retry N× with backoff, then skip |
| `halt` | Stop pipeline on failure |

### ConfigWatcher — Hot Reload

`ConfigWatcher` polls the pipeline YAML for changes and rebuilds the `StageChainExecutor` without restarting the Kafka consumer. Stage chain swaps are atomic — in-flight batches complete on the old chain.

### Backward Compatibility

Existing YAML configs using `transform:` and `processing:` are **auto-desugared** to `stages:` arrays:

| Legacy Config | Desugars To |
|--------------|-------------|
| `transform: { avro_fields, map_extract, json_unnest, lag, derive }` | `[avro_decode, map_extract, json_unnest, lag×N, derive]` |
| `processing: { column_transforms, pre_enrichment, pre_aggregation, window, post_aggregation }` | `[avro_decode, column_transform, enrich×N, expression, window_assign, window_flush, expression, join, derive]` |

> [!TIP]
> **New pipelines** can use the composable `stages:` array directly for maximum flexibility (e.g., LAG + windowed aggregation in one pipeline). **Existing pipelines** continue to work unchanged.

---

## Zero-Copy Columnar Architecture

FlexStream's extreme efficiency (L1 passthrough on 91 MB, L2 windowed aggregation on 3 GB — vs Flink's 16–30 GB for the same workloads) comes from a **single-copy data lifecycle** — Kafka bytes are decoded once into Arrow columnar memory, and every subsequent operation reads from those same buffers with zero intermediate copies or serialization.

### The Core Insight: Arrow IS *Flex

Arrow and *Flex share the same memory layout — **typed, contiguous, column-major byte arrays**. An Arrow `Float64Array` is a contiguous little-endian f64 buffer. A *Flex Float64 column is the same thing. Encoding is a `memcpy`, not serialization.

```
Kafka Avro bytes
  │
  ① DECODE (avro_decoder.rs) — the ONLY copy
  │  Pre-allocated ArrayBuilder per column (with_capacity(num_rows))
  │  Positional fast-path: fields by index when Avro order matches
  │  No intermediate objects — values go directly to builder's Vec<T>
  ▼
Arrow RecordBatch (contiguous typed columns in memory)
  │  All transforms, aggregation, hashing operate ON these buffers
  │
  ② ENCODE (flex-format, re-exported by flex_encoder.rs) — pointer cast + memcpy
  │  Primitive cols: from_raw_parts(arrow_ptr as *const u8) → extend_from_slice
  │  Nulls: Arrow's validity bitmap stored as-is
  │  Strings: cast to Arrow Dictionary (keys + values buffers)
  ▼
SHD4 shard: 64-byte aligned Arrow buffers, each raw/LZ4/ZSTD → GCS
```

### Per-Stage Performance Patterns

**Avro Decode (`avro_decoder.rs`):**
- Pre-sized `ArrayBuilder` per column — one allocation per column per batch, not per row
- Positional fast-path: when field count matches schema, index-based access (no HashMap)
- Confluent wire-format stripping (`strip_confluent_prefix`) — 5-byte header skip

**Transforms (`column_transforms.rs`, `post_agg.rs`):**
- String ops run on Arrow `StringArray` buffers; `starts_with`/`contains` produce `Float64Array` (1.0/0.0 flags)
- Expression engine accesses `Float64Array::value(row)` — direct pointer deref into contiguous buffer

**Aggregation (`aggregator.rs`):**
- **Zero-allocation GROUP BY:** `AHasher` hashes directly on Arrow byte slices — no `String` per row. Compact key allocated once per unique group, amortized over millions of records
- **Stack accumulators:** `SmallVec<[ColumnAccumulator; 8]>` — 48 bytes each (fits cache line). ≤8 agg columns stay on stack (zero heap)
- **Pre-downcast accessors:** Arrow `downcast_ref` resolved once per batch, not per row — inner loop is raw `value(row)` pointer deref
- **WeightAccessor:** Pre-resolves weight column type once per batch for `weighted_avg`

**Encoding (flex-format `shard_v4.rs`; `flex_encoder.rs` re-exports `encode_record_batch` / `ShardVersion` from `flex_format::encode`):**
```rust
// 1. Cast each column to its flex type's Arrow type, keeping nulls
//    (e.g. Utf8 → Dictionary(UInt32, Utf8) for dict_string32).
let (flex_type, arr) = canonical(col)?;

// 2. Write the ArrayData tree: validity bitmap (only if the node has nulls),
//    then each buffer, then children. Each buffer lands on a 64-byte boundary,
//    stored raw or LZ4/ZSTD — a Float64 column's values are one slice of
//    Arrow's contiguous buffer, copied (or compressed) once.
let node = writer.node(column_start, &arr.to_data())?;
```

**GFB Encoding (`flex_format::encode_transposer`):**
- Multi-epoch GFB shards are ordinary SHD4 shards (`flex_format::shard::encode_multi_epoch_shard`), with positions as `longitude` / `latitude` / `altitude` float32 columns
- Position arrays: contiguous `f32` slices, single `from_raw_parts` memcpy per column
- Last-known position cache (`TransposerCache`) for entities missing from an epoch

### Performance Comparison Summary

| Per column | Flink (JVM) | FlexStream |
|------------|-------------|------------|
| Null bitmap | Rebuild from Java boolean[] | Arrow validity buffer stored as-is |
| Float64 | Iterate + box + write one-by-one | `from_raw_parts` + single memcpy |
| String | Iterate + UTF-8 encode + length-prefix | Arrow dictionary: u32 keys + one `Utf8` values buffer (`dict_string32`) |
| GROUP BY hash | `Vec<String>` per row (N allocs) | `AHasher` on Arrow bytes (0 allocs) |
| Accumulators | Java objects with GC overhead | 48-byte `Copy` structs on stack |
| Total copies | 3-4 (decode, state, re-serialize, encode) | 1 (decode only) |

> [!IMPORTANT]
> **Critical invariant:** When modifying FlexStream, preserve the zero-copy pipeline. Never introduce per-row `String` allocations on the hot path. Never clone Arrow arrays unnecessarily. All column processing should operate on Arrow typed arrays directly. The `from_raw_parts` encoding pattern in flex-format's shard encoder (`shard_v4.rs`) assumes Arrow's contiguous LE buffer layout — do not change Arrow column types without updating encoders.

---

## Complete Pipeline YAML Reference

Every section below is a composable block. Include only what your pipeline needs — all are optional except `name`, `source`, `auth`, and `output`.

### Top-Level Structure

```yaml
name: my-pipeline              # Pipeline name (used in manifest, filenames, metrics)
version: 1                     # Config version
tuning_bucket: "gs://my-bucket/tuning"   # Where auto-tuning profiles are persisted

source: { ... }                # Primary Kafka source (required)
sources: [ ... ]               # Additional sources for JOINs (optional)
auth: { ... }                  # Credentials (required)
transform: { ... }             # Transform stages: avro_fields, map_extract, json_unnest, lag, derive
processing: { ... }            # Processing stages: column_transforms, pre_enrichment, pre_aggregation, window, post_aggregation
output: { ... }                # Output format, GCS, manifest (required)
state_tables: [ ... ]          # Named in-memory tables stages read and write (optional)
state_bootstrap: { ... }       # Seed stages / state tables from FlexDB snapshots at startup (optional)
loopback: [ ... ]              # Kafka re-publish (optional)
checkpoint: { ... }            # State checkpointing (optional)
monitoring: { ... }            # Prometheus metrics (optional)
```

### Checkpoint Configuration

```yaml
checkpoint:
  enabled: true
  gcs_path: "gs://my-bucket/checkpoints/{pipeline}"  # {pipeline} is replaced at runtime
  max_age_hours: 24              # Ignore checkpoints older than this
  boundary_snapshots: true       # Tier 1: LAG + GFB on window boundary
  window_state: true             # Tier 2: MFB window state on SIGTERM
```

**Two-tier checkpoint system:**

| Tier | Trigger | GCS Path | Retention |
|------|---------|----------|:---------:|
| **Boundary** | `tokio::time::interval` (60s) in coordinator `select!` loop | `boundary/lag-{epoch}.json` | Rolling 5 (oldest auto-deleted) |
| **SIGTERM** | Kubernetes SIGTERM (restart, drain, rolling update) | `sigterm/lag-latest.json` | Overwrites on each shutdown |

**Recovery priority** (on startup, `state/recovery.rs`):
1. `FORCE_LATEST_OFFSET=true` env var → discard checkpoint, seek to Kafka tail (ops escape hatch)
2. SIGTERM tier → if valid + Kafka offsets within `max_replay_seconds` → seek to checkpoint offsets + restore LAG → done
3. Boundary tier → newest valid checkpoint → seek + restore → done
4. No checkpoint → consumer group committed offsets (if `restart_strategy: resume`) or latest (cold start)

**What is checkpointed:** LAG entity map (`DashMap<EntityKey, LagEntry>`), GFB position cache, **Kafka per-partition offsets** (`Vec<(i32, i64)>`), shutdown cause/trigger, metadata (pod name, node, entity counts). Window store is short-lived (replay is cheaper). Auto-tuner profiles are persisted separately.

**Checkpoint-aware restart (`restart_strategy: resume`):**
- Kafka offsets are tracked per-partition via `shared_offsets: Arc<DashMap<i32, i64>>` and included in every checkpoint
- On restart, consumer seeks to checkpoint offsets instead of partition tail — LAG deltas remain accurate
- `max_replay_seconds` (default: 300) guards against extended outages — if checkpoint offsets are too far behind, skip to latest and discard stale LAG state
- `FORCE_LATEST_OFFSET=true` env var forces latest on next restart (for manual intervention)

> [!IMPORTANT]
> When adding new stateful operators, ensure their state is included in `CheckpointWriter::write_boundary_snapshot()` and `recovery::restore()`. The rolling cleanup in `CheckpointWriter` uses a `VecDeque` to track recent epochs — `GcsWriter::delete()` removes old files.

---

## Source Configuration

### Primary Source

```yaml
source:
  type: kafka
  env: PROD                      # PROD, DEV, PREPROD, GCPPROD, EUPROD, MACH3PREPROD, MACH3PROD
  topic_id: "<hex-hash>"
  topic_name: "my.kafka.topic"
  format: avro                   # Default: avro
  consumer_group: "flexstream-my-pipeline"
  startup_mode: latest-offset    # latest-offset | earliest-offset
  restart_strategy: resume       # resume = checkpoint offsets → committed offsets → latest (recommended)
                                 # latest = always seek to partition tail (real-time only, LAG inaccurate after restart)
  max_replay_seconds: 300        # Max seconds of Kafka lag to replay before skipping to latest (default: 300)
  startup_replay_seconds: 3600   # Optional: start N seconds back (offsets_for_times) instead of the tail; overrides startup_mode
  batch_size: 2000               # Messages per batch (default: 2000)
  batch_timeout_ms: 1000         # Max wait for partial batch (default: 1000)
  # These are typically auto-tuned — only set if you need explicit control:
  fetch_min_bytes: 65536         # Default: 64KB
  fetch_max_bytes: 52428800      # Default: 50MB
  max_partition_fetch_bytes: 10485760  # Default: 10MB
  fetch_wait_max_ms: 100         # Default: 100ms
  queued_min_messages: 10000     # Default: 10000
  queued_max_messages_kbytes: 65536  # Default: 64MB
  kafka:                         # Optional: native Kafka property passthrough (see below)
    consumer: { session.timeout.ms: 45000 }
```

#### `kafka:` — Kafka property passthrough and TLS

Optional on any source (`source`, `sources`, `union_sources`) and any `loopback` entry. Keys are native librdkafka property names, passed straight to the client (`src/config/kafka.rs`), so a new Kafka setting needs no code change. Values may be unquoted numbers or booleans. Passthrough is for **tuning**; settings the pipeline already decides cannot be overridden (see "Rejected at load").

```yaml
kafka:
  tls_verify: true                    # Optional. Absent = keep the auth provider's setting
  connection:                         # Level 1: every client this source/loopback builds
    socket.keepalive.enable: true
  consumer:                           # Level 2: sources only
    session.timeout.ms: 45000
    max.poll.interval.ms: 600000
  producer:                           # Level 2: loopbacks only
    message.timeout.ms: 5000
```

- **Absent or empty = no change.** A pipeline without `kafka:` — or with `kafka:`, `connection:`, `consumer:` or `producer:` left empty — builds exactly the client config it built before.
- **Merge order:** auth provider → `connection` → role settings (group, offsets, fetch tuning / acks, compression, batching) → `consumer` / `producer`. Later wins.
- **TLS:** `tls_verify` sets `enable.ssl.certificate.verification`. Turning it on needs the broker's CA available to the pod. The CA (and every other `ssl.*` setting) comes from the auth provider or the system trust store, not from pipeline YAML.
- **Rejected at load**, with a message naming what to use instead (`reserved()` in `src/config/kafka.rs`):
  - Auth provider: `bootstrap.servers` and its alias `metadata.broker.list`, and every `sasl.*`, `ssl.*`, `enable.ssl.*` and `security.*` key.
  - Dedicated fields: `group.id` (`consumer_group`), `auto.offset.reset` (`startup_mode`), the fetch keys (`fetch_min_bytes`, `fetch_max_bytes`, `max_partition_fetch_bytes`, `fetch_wait_max_ms`, `queued_min_messages`, `queued_max_messages_kbytes`), and the loopback producer keys `acks`, `compression.type`, `batch.size`, `linger.ms`, `max.in.flight.requests.per.connection`, `queue.buffering.max.kbytes`, `queue.buffering.max.messages`, including their aliases (`request.required.acks`, `compression.codec`, `queue.buffering.max.ms`, `max.in.flight`).
  - Engine-managed: `enable.auto.commit`, `auto.commit.interval.ms`, `enable.auto.offset.store`.
  - `group.instance.id`: set per pod from `KAFKA_GROUP_INSTANCE_ID` or `HOSTNAME`. A value in shared YAML would give every replica the same static-membership ID and make the group rebalance continuously.
  - These are rejected under `connection:` too, where the role settings would otherwise silently overwrite them.
  - A `producer:` map on a source, a `consumer:` map on a loopback, and unknown keys inside the block.
- **Code:** build clients only through `SourceConfig::client_config` / `LoopbackConfig::client_config`. Calling `build_consumer_config` / `build_producer_config` directly at a new site would silently drop `tls_verify` and the passthrough.
- Older FlexStream images ignore the block (the pipeline config does not reject unknown top-level keys), so an image rollback does not break a pipeline that uses it — the settings simply stop applying.

### Additional Sources (for JOINs)

```yaml
sources:
  - type: kafka
    env: GCPPROD
    topic_id: "<hex-hash>"
    topic_name: "l1.mm.events.ndr"
    alias: ndr                   # ← Referenced by join.source or joins[].source
    format: avro
    consumer_group: "flexstream-my-pipeline-ndr"
    startup_mode: latest-offset
    event_watermark: timestamp   # Avro field for event-time watermark (optional)
```

---

## Transform Stages

These stages handle data extraction and enrichment before any windowed aggregation. In the composable model, each maps to a `StageConfig` variant. All are optional — include only what your pipeline needs.

### avro_fields — Direct Field Mapping

Maps Avro fields directly to output columns with type coercion.

```yaml
transform:
  avro_fields:
    - { source: field_a, output: col_a, type: enum32 }
    - { source: field_b, output: col_b, type: float64 }
    - { source: field_c, output: col_c, type: int64 }
    # Supported types: enum32, string, int32, int64, float32, float64, boolean
```

### map_extract — MAP\<STRING,STRING\> Extraction

Extracts typed columns from Avro MAP fields (common in device-telemetry payloads,
where per-counter values arrive as a string→string map).

```yaml
transform:
  map_extract:
    source: data                 # Avro field containing MAP<STRING,STRING>
    null_sentinel: "N/A"         # Optional: treat this string as null
    columns:
      - { key: "mac_address", output: mac, type: enum32, format: [lowercase, strip_colons] }
      - { key: "bytes_sent", output: bytes_sent, type: int64 }
      - { key: "service_name", output: service, type: enum32, format: [uppercase] }
      # format ops: lowercase, uppercase, strip_colons
```

When used in a composable `stages:` array, an optional `table:` field restricts the stage to batches with a matching `table_name`. Non-matching batches pass through unchanged. Use this after a `route_by_field` stage to apply per-type schemas:

```yaml
stages:
  - type: route_by_field
    field: name
    known_values: [cpu_usage, disk_full]

  - type: map_extract
    table: cpu_usage             # Only processes batches routed to "cpu_usage"
    source: meta
    columns:
      - { key: "cpu_percent", output: cpu_percent, type: float64 }
      - { key: "core_count",  output: core_count,  type: int32   }

  - type: map_extract
    table: disk_full             # Only processes batches routed to "disk_full"
    source: meta
    columns:
      - { key: "mount_point",  output: mount_point,  type: enum32  }
      - { key: "disk_used_gb", output: disk_used_gb, type: float64 }
```

### json_unnest — JSON Array Extraction

Unnests JSON arrays from string fields into rows. Each unnest creates a named **sub-table** that can be independently targeted by LAG, loopback, and output.

```yaml
transform:
  json_unnest:
    - name: cid_stats            # Sub-table name (used by LAG, loopback)
      source_field: data         # Avro field containing JSON string
      array_path: "$.data.stats.items"  # JSONPath to array
      row_filter: "cid_type <= 3"       # Optional: filter rows post-unnest
      columns:
        - { path: "$.cid_type", output: cid_type, type: int32 }
        - { path: "$.bytes", output: bytes, type: int64 }
        - { path: "$.symbols", output: symbols, type: float64 }
        - { path: "$.name", output: cid_name, type: enum32 }
```

**Row filter operators**: `<`, `<=`, `>`, `>=`, `=`, `!=`

**Array indices in column paths**: a `path` may index into arrays with `[n]`, e.g. `$.stats.items[0].value` or `$[0]`. The path is split on `.` and on `[n]` brackets (`navigate_json` in `src/transform/json_flattener.rs`); a path without brackets behaves exactly as before. An index past the end of the array yields null, like a missing key.

### route_by_field — String-Value Routing

Splits a flat stream of records into named sub-tables based on unique values of a string column. Each unique value produces a separate `StageBatch` with `table_name` set to that value, enabling downstream stages (`map_extract`, `lag`, `derive`) and the BQ sink to operate per-type.

```yaml
stages:
  - type: route_by_field
    field: name                    # Column to partition on (must be Utf8/string)
    known_values: [cpu_usage, disk_full]  # Optional: whitelist; others dropped
    fallback: other_events         # Optional: catch-all table for unknown values
```

**Modes:**

| `known_values` | `fallback` | Behavior |
|----------------|-----------|----------|
| empty | — | Route all unique values (cardinality risk with BQ) |
| set | absent | Only listed values emitted; unknown values dropped |
| set | set | Listed values routed; unknowns go to fallback table |

> [!WARNING]
> Without `known_values`, every unique field value becomes a table name. Always set `known_values` when routing to a sink that creates resources per table name.

### lag — Per-Key Stateful Delta Computation

Computes deltas between consecutive records per key. Used to convert monotonic counters to rate deltas (e.g., cumulative `bytes` → `bytes_delta`).

State is **shared across partitions** via DashMap — handles entity (terminal) handover when Kafka rebalances.

```yaml
transform:
  lag:
    - table: cid_stats           # Which sub-table to apply to (from json_unnest)
      key: [macaddr, cid_type]   # Composite key for tracking state
      filter: "cid_type < 3"     # Optional: only compute LAG for matching rows
      columns:
        - { source: bytes, output: bytes_delta }
        - { source: symbols, output: symbols_delta }
```

### derive — Pre-Output Derived Columns

Computed columns using arithmetic expressions. Evaluated after all other transforms.

```yaml
transform:
  derive:
    - { output: kbps, expr: "bytes_delta * 8.0 / 10.0 / 1000.0" }
    - { output: ratio, expr: "col_a / col_b" }
```

### anomaly_score — Per-Key Statistical Baselines

Each metric keeps, per key, an exponentially weighted mean and variance (decaying
in event time with `half_life` + `time_column`, or per sample). A row is scored
before the baseline learns it: z (after `min_history`), optional one-sided CUSUM
on the standardised residual (slack `k`, threshold `h` — catches slow drifts that
never make a big z), optional peer z against a baseline shared by `peer.key`
(units in the same weather move together; one working harder stands out). Test
score `1 − 2^−(t/threshold)²` (0.5 at the threshold); the row's score is the max,
the reason lists tests ≥ 0.5. Departures are learned clipped to the threshold.
Full reference: module doc of `src/engine/stages/anomaly_score.rs`.

```yaml
- type: anomaly_score
  key: [container_id]
  time_column: sim_ts
  emit: anomalous            # or all (default): every row plus the score columns
  metrics:
    - column: duty_pct
      half_life: 24h
      direction: up          # both | up | down
      min_sd: 3
      skip_when: [defrost, "power=false"]      # col | !col | col=v | col!=v
      settle_when: ["power=false"]             # skip the next settle_rows rows after
      settle_rows: 3
      peer: { key: [mmsi, cargo_class], half_life_samples: 300, z_threshold: 5 }
    - column: spread_c
      cusum: { k: 1.0, h: 10 }
```

### track_behaviour — Behaviour Rules Over Moving Entities

Input: one row per report — `entity`, `time_column` (and `event_time_column`),
`lat`/`lon`, optional `speed` (knots), `nav_status`, `entity_type`. Output: alert
rows `alert_id`, `entity`, `entity_type`, `kind`, `phase` (start/active/end),
`score`, `reason`, `lat`, `lon`, `time`, `event_ts`, `other_entity`, `zone`,
`duration_s`. Rules (each optional; skipped for batches lacking their columns):
`gap` → `dark_period`, `loiter`, `encounter`, `zone_rules` → `zone_<kind>` or
`alert:`, `lane` → `lane_departure`, `kinematics` → `position_jump`, `identity` →
`identity_change`. Full reference: module doc of
`src/engine/stages/track_behaviour.rs`.

```yaml
- type: track_behaviour
  entity: mmsi
  time_column: sim_ts
  event_time_column: event_ts
  speed: sog_kn
  nav_status: nav_status
  entity_type: ship_type
  repeat: 10m
  zones:
    - { path: /data/areas.geojson }                                # kind/name properties
    - { path: /data/ports.geojson, kind: port, radius_km: 30 }
    - { path: /data/ports.geojson, kind: coverage, radius_km: 150 }  # receiver network
  gap: { min_gap: 2h, full_gap: 6h, coverage_zones: [coverage] }
  loiter: { max_speed_kn: 2, radius_km: 5, min_duration: 6h, exclude_zones: [port, anchorage, sts], exclude_nav: [moored, fishing] }
  encounter: { distance_km: 2, max_speed_kn: 3, min_duration: 2h, exclude_zones: [port, anchorage, sts], include_types: [tanker, bulk] }
  zone_rules: [{ kind: protected, types: [fishing], min_duration: 1h, alert: protected_area_loiter }]
  lane: { reference: /data/lanes.geojson, exclude_zones: [port, anchorage], include_types: [tanker, bulk] }
  kinematics: { max_speed_kn: 50 }
```

On a stream of static reports (no position) run it with only
`identity: { fields: [name, imo] }`.

### acoustic_locate — Acoustic Multilateration and Tracking

Locates and tracks sound sources (drones, missiles, vehicles) from the detections of
many fixed acoustic sensors. Each input row is one detection: `sensor_id`,
`event_ts` (the second it arrived), `arrival_ms` (when the sound reached the sensor,
on a clock all sensors share — any epoch, e.g. simulated time), the sensor's `lat`,
`lon`, optional `snr_db`, `level_db`, `freq_hz`, `class_drone`, `class_missile`.
Slots of event time close `lateness` after they end — enough for one sound to reach
the far sensors (late rows counted in
`flexstream_warnings_total{category="acoustic_locate_late"}`). Per slot:
(0) each track claims its own sounds — detections whose implied emission time, from
the track's predicted position, agrees; (1) the rest are combined blind from the six
sensors nearest each first hearing (linearised TDOA, then weighted least squares in
3D with leave-one-out outliers), scored by inliers less *misses* (working sensors
nearby that heard nothing); a blind fix is kept when its Doppler shifts fit one
moving source (5 sensors) or it has 10; (2) fixes update constant-velocity Kalman
tracks (a new track takes its velocity from the fix's Doppler shifts), confirmed on
a second fit; class from speed, classifier vote and Doppler-corrected source
frequency; predicted target within a heading cone. The full reference is the module
doc of `src/engine/stages/acoustic_locate.rs`.

```yaml
- type: acoustic_locate
  slot: 1s
  lateness: 8s                   # event-time spread of one sound across the network
  sound_speed_ms: 337.5          # night air ≈ 10 °C
  min_sensors: 10                # a blind fix kept on sensors alone ...
  doppler_min_sensors: 5         # ... or on this many whose Doppler fits one source
  follow_min_sensors: 6          # a fix found by following its track
  track: { confirm_fixes: 2, coast_s: 20, extrapolate_s: 10, drop_s: 40 }
  classify: { missile_speed_ms: 110, decoy_f0_hz: 135 }
  targets: /etc/flexstream/skywatch/targets.geojson   # named Points: predicted target, ETA
  emit_tentative: true           # tentative tracks too (state tentative)
  outputs: [tracks, contacts]    # tracks | contacts | fixes; several → named batches
```

`tracks` columns: `event_ts`, `sim_ts`, `track_id`, `lat`, `lon`, `alt_m`,
`sigma_m`, `speed_kmh`, `heading_deg`, `class`, `class_id` (1 drone, 2 decoy,
3 missile), `state` (`tracking` | `coasting` | `tentative`), `state_id` (class_id,
4 coasting, 5 tentative), `sensors`, `fixes`, `age_s`, `f0_hz`, `predicted_target`,
`eta_s`, `track_hue` — one row per track per slot, ready for `window_assign`
(`group_by: [track_id]`) → GFB. `contacts`: `sensor_id`, `lat`, `lon`, `track_id`,
`track_hue`, `class_id`, `level_db`, `snr_db` (the sensors locating each track).
`fixes`: one row per located sound (`sim_ts` = emission time, `sensors`,
`residual_ms`, `followed`, …).

### thermal_triangulate — Multi-Sensor Heat Triangulation

Locates heat sources from the readings of many moving, downward-looking thermal
sensors. Each input row is one reading: `drone_id`, `event_ts`, the reported pose
(`lat`, `lon`, `alt_m`, `heading_deg`, `pitch_deg`, `roll_deg`, optional
`sun_elev_deg`) and parallel float lists `peak_az_deg`, `peak_off_nadir_deg`,
`peak_intensity_c`, optional `peak_width_px` (any length; Avro `array<float>`).
Rows are bucketed into slots of event time; a slot closes `lateness` after it ends
(late rows dropped and counted in `flexstream_warnings_total{category="thermal_triangulate_late"}`).
Per slot: peaks become 3D rays with a range-dependent σ (centroid, attitude, GNSS
noise); rays from different platforms are associated through a ground-grid hash
(gate: `gate_sigma` σ or `gate_m` metres, one ray per platform, same contrast
sign); clusters with `min_views`+ platforms are solved by weighted least squares
(position, height, 1σ error ellipse, views, heat power ≈ ΔT × area); then class
and anomaly score. The full reference (classes, rules, columns) is the module doc
of `src/engine/stages/thermal_triangulate.rs`.

```yaml
- type: thermal_triangulate
  slot: 1s
  lateness: 2s
  outputs: [cells]          # cells | fixes; both → batches named "cells" and "fixes"
  sensor: { fov_deg: [90, 67.5], pixels: [32, 24] }
  min_views: 2              # 3 = confirmed
  gate_m: 6
  h3_resolution: 12
  classes: { train: { zone: rail_corridor } }
  zones:
    path: /etc/flexstream/zones.geojson     # Polygon/MultiPolygon features: name, active (always|night|day), rule (stationary)
    rules:
      rail_corridor: { exempt: [train, rooftop] }
      ocean: { classes: [person] }
```

`cells` columns: `h3_cell_id` (UInt64), `event_ts`, `delta_t_c`, `heat_power`,
`signatures`, `views`, `class`, `class_id`, `anomaly`, `anomaly_reason` — one row
per cell per slot, ready for `window_assign` (`group_by: [h3_cell_id]`) → H3F
(`output.h3f.grid` names the grid in the manifest). `fixes` columns: `event_ts`,
`lat`, `lon`, `height_m`, `height_sigma_m`, `err_major_m`, `err_minor_m`,
`err_angle_deg`, `views`, `residual_m`, `intensity_c`, `heat_power`, `delta_t_c`,
`class`, `class_id`, `anomaly`, `anomaly_reason`, `dwell_s`, `h3_cell_id`. A
windowed pipeline only delivers what passes through its window, so cells and
fixes go to two pipelines on the same topic (cells → H3F, fixes → Kafka loopback;
`type_cast` `h3_cell_id` to `i64` first — Avro has no unsigned long).

Per-place state: a spot's dwell counts only while it is fixed in
`anomaly.stationary_presence` (0.8) of the slots, so passing traffic never reads as a
stationary source. A class can require a dwell (`classes.<name>.min_dwell_s`; fire
defaults to 5 s) and falls through to the next class until then.

---

## Processing Stages (Windowed Aggregation)

These stages add windowed aggregation with GROUP BY. In the composable model, they desugar to: `[column_transform, enrich, expression, window_assign, window_flush, expression, join, derive]`.

```
Input → Column Transforms → Pre-Enrichment JOINs → Pre-Aggregation Expressions →
Window Assignment → GROUP BY Accumulation → Window Flush →
Post-Aggregation Expressions → Stream/Dimension JOINs → Output
```

### key_by — Aggregation Strategy

```yaml
processing:
  key_by: group_by               # group_by = cross-partition shared window store (Flink-style)
                                 # partition (default) = per-partition windowing
```

### column_transforms — Pre-Aggregation Column Ops

Applied per-row BEFORE window assignment. Creates new columns or transforms existing ones.

```yaml
processing:
  column_transforms:
    - source: macaddr
      ops: [lowercase, strip_colons]    # Normalize MAC for GROUP BY
    - source: type
      output: is_fl                     # New column name
      ops: ["starts_with(fl_)"]         # Produces Float64 1.0/0.0 flag
    - source: type
      output: is_basic
      ops: ["contains(basic)"]          # Produces Float64 1.0/0.0 flag
    - source: raw_id
      output: prefix
      ops: ["split_index(-, 0)"]        # Split by '-', take index 0
```

**Available ops**: `lowercase`, `uppercase`, `strip_colons`, `starts_with(prefix)`, `contains(substr)`, `split_index(delimiter, idx)`

### pre_enrichment — Pre-Aggregation Dimension JOINs

Dimension JOINs applied per-row BEFORE aggregation. Loads data from BigQuery into a DashMap lookup table with automatic periodic refresh and pagination for large tables.

```yaml
processing:
  pre_enrichment:
    - alias: sdfid_lookup
      type: dimension              # dimension = BigQuery lookup
      join_type: left
      project: my-gcp-project
      dataset: my_dataset
      table: sdfid_table
      # OR custom SQL:
      # query: "SELECT sdfid, accounting FROM `{project}.{dataset}.{table}` WHERE active = true"
      on:
        - { left: cid_sdfid, right: sdfid }  # left = stream field, right = BQ field
      select: [accounting]         # Columns to pull from BQ
      key:                         # Composite key config (optional, auto-derived from 'on')
        dimension_fields: [sdfid]
        stream_fields: [cid_sdfid]
        separator: ":"
      refresh_interval: "5m"       # How often to re-query BQ (default: 5m)
      startup_timeout: "60s"       # Max wait for initial BQ load (default: 60s)
```

### pre_aggregation — Per-Row Expressions Before Aggregation

IF/ELSE and arithmetic expressions evaluated per-row BEFORE window accumulation. Can reference columns from column_transforms and pre_enrichment.

```yaml
processing:
  pre_aggregation:
    # Classify bytes into FL vs RL categories using direction flags
    - column: fl_bytes
      expr: "IF(is_fl > 0, bytes_delta, 0)"
    - column: rl_bytes
      expr: "IF(is_rl > 0, bytes_delta, 0)"
    # Classify as opportunistic (accounting = 0)
    - column: fl_opportunistic_bytes
      expr: "IF(is_fl > 0, IF(accounting = 0, bytes_delta, 0), 0)"
    # Per-row symbol calculation using actual mod_code values
    - column: fl_symbols
      expr: "IF(is_fl > 0, IF(bits_per_sym > 0, bytes_delta * 8.0 / bits_per_sym, 0), 0)"
```

### window — Windowed Aggregation

```yaml
processing:
  window:
    type: tumbling                 # tumbling | hop
    size: "5m"                     # Window duration
    slide: "1m"                    # Hop slide interval (only for type: hop)
    timestamp_field: event_ts      # Avro field for event time
    # OR: timestamp_expr: "UNIX_SECONDS(ts)"   # Expression-based timestamp
    watermark_tolerance: "30s"     # Late data tolerance
    max_open_windows: 5            # Max concurrent unflushed windows (default: 5)
    group_by: [macaddr]            # GROUP BY columns (must be enum32/strings after column_transforms)

> [!WARNING]
> **Mapping Rule for Dictionaries:** Always use `type: enum32` instead of `type: string` for *any* character sequence mapped into the `static_columns` dictionary mapping or passed through a `GROUP BY` clause (such as `macaddr` or `realm`). The legacy `type: string` forcefully caps dictionary cardinalities using a 16-bit mapping block which truncates inputs exceeding 65,000 bounds. `enum32` correctly builds `DictionaryUInt32` layouts across DataFusion and the backend *Flex shard output safely.
```

**Tumbling windows**: Non-overlapping, fixed-size. Each record belongs to exactly one window.
**Hop windows**: Overlapping, with size > slide. Each record belongs to `size/slide` windows. Example: 5m size, 1m slide = each record in 5 windows.

### aggregations — Aggregation Functions

```yaml
    aggregations:
      # SUM — adds all values
      - { column: fl_bytes, function: sum, output: fl_total_bytes }

      # COUNT — counts records
      - { column: "*", function: count, output: record_count }

      # AVG — arithmetic mean
      - { column: latency, function: avg, output: avg_latency }

      # MIN / MAX
      - { column: signal, function: min, output: min_signal }
      - { column: signal, function: max, output: max_signal }

      # FIRST / LAST — first/last value seen in window
      - { column: status, function: first, output: first_status }
      - { column: status, function: last, output: last_status }

      # WEIGHTED_AVG — weighted average: SUM(column * weight) / SUM(weight)
      - column: mod_code_pt
        function: weighted_avg
        weight_column: fl_symbols    # Weight column (denominator)
        output: fl_average_weight

      # EXPR — custom expression on SUM
      - column: bytes
        function: expr
        expr: "SUM * 8.0 / (1000 * 60)"
        output: avg_kbps
```

| Function | Output Type | Formula |
|----------|-------------|---------|
| `sum` | Float64 | SUM(column) |
| `count` | Float64 | COUNT(records) |
| `avg` | Float64 | SUM(column) / COUNT |
| `min` | Float64 | MIN(column) |
| `max` | Float64 | MAX(column) |
| `first` | Float64 | First value seen |
| `last` | Float64 | Last value seen |
| `weighted_avg` | Float64 | SUM(column × weight_column) / SUM(weight_column) |
| `expr` | Float64 | Custom expression on accumulated SUM |

### post_aggregation — Post-Aggregation Expressions

Evaluated on the flushed RecordBatch AFTER aggregation. Supports chained expressions (each can reference prior results). Uses a recursive-descent parser.

```yaml
  post_aggregation:
    # Arithmetic
    - column: fl_total_mbps
      expr: "fl_total_bytes * 8.0 / 300 / 1000000"

    # Subtraction
    - column: fl_non_opp_bytes
      expr: "fl_total_bytes - fl_opportunistic_bytes - fl_non_inflection_bytes"

    # Division with IF/ELSE safety
    - column: fl_msps
      expr: "IF(fl_total_symbols > 0, fl_total_symbols / 300 / 1000, 0)"

    # Chained reference (uses fl_total_mbps computed above)
    - column: fl_total_weight
      expr: "fl_average_weight * fl_total_non_mrtr_mbps"
```

**Supported syntax**: Column references, numeric literals, `+`, `-`, `*`, `/`, parentheses, `IF(cond, then, else)` with `>`, `<`, `>=`, `<=`, `=`, `!=`. Division by zero returns 0.0.

### joins — Stream and Dimension JOINs (Post-Aggregation)

Applied AFTER window flush + post_aggregation. Supports both stream (Kafka) and dimension (BigQuery) JOINs.

```yaml
    # Stream JOIN (Kafka lookup table)
    joins:
      - alias: ndr
        type: stream               # Kafka secondary source
        source: ndr                 # Alias from sources[]
        join_type: left
        dedup: latest               # latest-record-per-key wins
        on:
          - { left: macaddr, right: macaddress }
        select: [realm, beamid, latitude, longitude, altitude, satelliteid, h3_4, h3_5, h3_6]

      # Dimension JOIN (BigQuery)
      - alias: terminal_meta
        type: dimension
        project: my-project
        dataset: my_dataset
        table: terminal_metadata
        join_type: left
        on:
          - { left: macaddr, right: mac_address }
        select: [terminal_type, plan_name]
        refresh_interval: "1h"
```

**Legacy single JOIN config**: The `join:` key (singular) is also supported for backward compatibility — it auto-wraps into `joins: [...]`. Use `joins:` for new pipelines.

### temporal_join — Point-in-Time JOINs

A `type: temporal_join` stage keeps a per-key, time-sorted history of a secondary `sources:` entry (matched by alias; several sources with the same alias feed one table) and LEFT-joins each main row to one history entry. The secondary consumer replays `max_history_secs` on startup.

```yaml
  - type: temporal_join
    joins:
      - alias: mmcms                 # sources[].alias feeding this table
        source: mmcms
        on: [{ left: mt_mac, right: macaddr }]
        select: [carrier_id, latitude, longitude]
        left_ts_field: win_end       # Int64 on the main row
        right_ts_field: nav_ts       # Int64 on the reference record (default record_ts)
        match_mode: at_or_before     # nearest (default) | at_or_before
        max_lag_secs: 120            # default 300
        max_history_secs: 900        # default 900 — per-key history kept
        ttl_secs: 3600               # default 3600 — idle keys evicted
        # prefer_match: { left: bsid, right: carrier_id }   # nearest only
```

| Field | Behaviour |
|-------|-----------|
| `match_mode: nearest` | Entry with the smallest absolute gap to the row's timestamp, before or after it. Equal gaps go to the earlier entry. |
| `match_mode: at_or_before` | Latest entry with `ts <= row ts` (equal counts). Never uses a later entry, so a too-old earlier entry gives NULLs even when a later one is within range. With duplicate timestamps the last one ingested wins. |
| `max_lag_secs` | Gap limit for the chosen entry; beyond it the row gets NULLs. |
| `right_ts_field` | Must be an Int64 column of the secondary source's schema. Startup fails, naming the join, the column and the schema's columns, if it is missing or another type. Rows with a null value are not stored. |
| `prefer_match` | When the entries just before and just after the row are both in range, the one whose `right` value equals the row's `left` value wins. Requires `match_mode: nearest`; the stage factory rejects it with `at_or_before`. |

Both timestamps may be seconds or milliseconds: per batch, a first non-null value above 10,000,000,000 means milliseconds, and the batch is divided by 1000.

---

## State Tables and Bootstrap

Two top-level blocks, both optional. Source: `src/state/table.rs`, `src/state/arrow_store.rs`, `src/state/bootstrap.rs`.

### state_tables — Named In-Memory Tables

A named table shared by the stages of one pipeline. Stages write it (`direct_state_update`) and read it (`enrich`); `state_bootstrap` can preload it.

```yaml
state_tables:
  - name: site_config             # writer-owned: stages and state_bootstrap write it
    key: [site_id]
    columns: [region, tier]
    column_types: { tier: int32 }  # optional; undeclared columns take the type of the first write
    ttl_secs: 0                    # 0 = keep forever
  - name: site_dim                # refresh-owned: reloaded from BigQuery
    key: [site_id]
    columns: [region]
    refresh:
      source: bigquery
      project: my-project
      query: "SELECT site_id, region FROM ..."   # or dataset + table
      interval: "1h"               # default 5m
      startup_timeout: "60s"       # limit on the first load; default 60s
```

| Field | Meaning |
|---|---|
| `name` | Table name stages and `state_bootstrap` refer to |
| `key` | Key columns. The key string is the key values joined with `:`, the same as an `enrich` composite key, so `enrich` reads a table unchanged |
| `columns` | Non-key columns. Tracked columns are `key` followed by `columns`, so every row is complete |
| `column_types` | Arrow type per column: `string`, `int32`, `int64`, `float64`, `bool`, `list_*`. Writes are cast to the declared type |
| `ttl_secs` | Evict rows not written for this long. 0 = never. Ignored for refresh-owned tables |
| `refresh` | `source` (only `bigquery`), `project`, then `query` or `dataset` + `table`; optional `interval`, `location`, `startup_timeout`. Makes the table refresh-owned |
| `storage` | `lookup` (default, a `LookupTable` row map) or `arrow` (see below) |

**Using a table from stages** (all references are validated when the pipeline is built, and a mistake fails startup):

```yaml
stages:
  - type: direct_state_update
    state_table: site_config       # write this table instead of the shared untyped map
    key: [site_id]
    updates:
      - source_tag: site_events
        state_fields: [{ field: region_name, output: region }]   # `output` must be a column of the table
  - type: enrich
    state_table: site_config       # read this table instead of loading from BigQuery
    on: [{ left: site_id, right: site_id }]   # `right` must be the table key
    select: [region]               # must be columns of the table
```

**Keeping a table current from an event source (union).** `direct_state_update` consumes the batches it matches and, by default, drops every other batch too, so it cannot share a chain with a stream that must keep flowing unless you say so. Match the event source by `source_index` (0 = primary source, N = `union_sources[N-1]`) and set `pass_through_unmatched: true`; the primary source then flows on to `enrich`. Without `source_index`, a stream batch matches only the legacy tags (index 2 = `rldec_ut`, 3 = `mcast`). A null in a mapped field never overwrites the stored value.

To close the gap between a `state_bootstrap` snapshot and the event consumer's start, set `startup_replay_seconds` on the event source (longer than the snapshot's staleness). Replay is safe because the writes are idempotent upserts and Kafka order per key is kept; the table ends at the last event in the window.

```yaml
union_enabled: true
union_sources: [ { ...events topic... } ]      # source_index 1
stages:
  - type: direct_state_update
    state_table: modem_bsid
    key: [modem_mac]
    pass_through_unmatched: true
    updates:
      - source_tag: events                     # also the state_bootstrap role
        source_index: 1
        state_fields: [{ field: bsid, output: bsid }]
  - type: enrich
    state_table: modem_bsid
    on: [{ left: modem_mac, right: modem_mac }]
    select: [bsid]
```

Rules the build enforces:
- `state_table:` must name a declared table.
- `enrich` with `state_table:` must not also set BigQuery fields such as `project`.
- A `direct_state_update` writer on a refresh-owned table is rejected ("filled by its `refresh:` block").

**`storage: arrow`.** The table keeps its rows in an `ArrowStore`: segments of Arrow columns, `u32` row ids, a hash index and a live bitmap. Compaction is tiered. It exists so a `graph::Graph` can index the rows in place. An arrow table cannot have `refresh:`, `ttl_secs`, `enrich`, or `direct_state_update` (each fails startup naming `storage: arrow`), so it is filled by `state_bootstrap` only and its rows never expire. It also needs `column_types` for **every** column (the schema is fixed up front), and its key columns must be `string` (Utf8).

### state_bootstrap — Seed State at Startup

Loads snapshot tables from FlexDB or BigQuery before the pipeline consumes its first record.

```yaml
state_bootstrap:
  source: flexdb                  # flexdb (POST /query, Arrow IPC) or bigquery (see below)
  url: "http://flexdb:8090"
  schema: my_schema               # prepended to every table as <schema>.<table>; empty = bare names
  timeout_secs: 60                # default 60
  loads:
    - target_table: site_config   # a named state table: rows are upserted
      tables: [site_snapshot]
    - target: my_stage            # a stage name(); it implements seed_state
      role: resources             # meaning is up to the target stage
      where: "resource_type = '{table}'"
      tables: [satellite, gateway]
```

Each table becomes `SELECT * FROM <schema>.<table> [WHERE <where>]`, with `{table}` in `where` expanded to the table name. Loads run in YAML order.

**`source: bigquery`** takes `project` (runs the query, owns the tables) and `schema` (the dataset) instead of `url`; optional `location`. Each table becomes ``SELECT * FROM `<project>.<schema>.<table>` [WHERE <where>]``. Auth is ADC, as for `refresh:`. `where` is passed to the source verbatim, so it must be valid for that engine (BigQuery has no `VARCHAR`; use `STRING`). The REST result is read whole, so this suits dimension-sized snapshots, not multi-million-row tables. INT64, FLOAT64 and BOOL keep their types; every other column arrives as `Utf8` and a state table casts to its declared `column_types`.

```yaml
state_bootstrap:
  source: bigquery
  project: my-project
  schema: my_dataset
  loads:
    - target_table: site_config
      where: "available"
      tables: [site_snapshot]
```

| Load field | Meaning |
|---|---|
| `target` / `target_table` | Exactly one. A stage `name()` (must match exactly one stage) or a named state table |
| `role` | Passed to a `target` stage. Setting it on a `target_table` load is an error |
| `tables` | Snapshot tables to fetch; at least one. Names allow letters, digits and `_` only (they are spliced into SQL unquoted) |
| `where` | SQL predicate applied to every table in the load |

Failure behavior:
- **Config mistakes fail startup:** both or neither of `target`/`target_table`, an unknown or stateless target, a bad role, an unknown or refresh-owned table, an empty `url` (flexdb) or a missing `project` / `schema` (bigquery), no `loads`, an invalid `schema` or table name.
- **Fetch or seed failures do not:** a snapshot that cannot be fetched or seeded is logged and skipped, and the stage builds its state from the stream. An empty or down store never blocks the pipeline.
- `run_state_bootstrap` returns one `TableOutcome` per table (rows loaded, or the error).

### Graph Index (library API)

`crates/flexstream/src/graph/builder.rs` is an in-memory property graph over two Arrow stores: nodes are `(type, name)` plus properties, and edges read `(from node) -[label]-> (to node)` plus properties. The rows stay in the stores (shared with their `StateTable`s); the graph keeps integer indexes over them and rebuilds when a store's version changes. A `NodeLayout` and an `EdgeLayout` map store columns to those roles, so the stores keep the column names the data already has; `EdgeFilter` and `GraphView` select and read subsets. It has no YAML configuration, and no stage in this crate builds one: it is a library API for a stage to construct over `storage: arrow` tables (which `state_bootstrap` can fill). Treat it as an extension point, not a pipeline feature.

---

## Output Configuration

```yaml
output:
  format: mfb                     # mfb | h3f | gfb | dgf (DGF: see below)
  gcs_bucket: "gs://my-bucket/data/output/"
  compress: gzip                   # accepted but not applied: SHD4 compresses each buffer itself
  base_name: my_pipeline           # Optional: override filename base

  # Shard timing
  shard_period: "60s"              # Duration per shard file (default: 60s)
  epoch_interval: "10s"            # Data frequency from source (default: 10s)
  flush_mode: on_close             # on_close (default) | rolling
  allowed_lateness: "10s"          # Grace period for late records (default: 10s)

  # Partition merge (in-process compaction — see section below)
  merge_partitions: true           # Merge all partition outputs per window (default: false)

  # Column schema (MFB format)
  static_columns:                  # Present once per entity
    - { name: macaddr, type: enum32 }
  temporal_columns:                # Repeated per epoch
    - { name: fl_total_bytes, type: int64 }
    - { name: fl_total_mbps, type: float64 }

  # Post-output derived columns
  derived_columns:
    - { output: ts_year, expr: "YEAR(win_end)" }

  # Streaming manifest
  manifest:
    live_ttl: "1h"                 # TTL for live epoch files
    merged_interval: "1h"          # Compaction grain (advertised to downstream readers)
    merged_ttl: "24h"              # TTL for compacted files
    base: "https://..."            # Base file path (H3F/GFB only, null for MFB)

  # H3F only: where a viewer finds the cells' geometry (manifest `grid` / `mesh`)
  h3f:
    grid: /data/grid/cells.manifest.json   # H3F dataset with base + mesh
    mesh: /data/mesh/h3-r5/                # or a tiled H3 mesh directory
```

### DGF output (DGGRID polygon cells)

`format: dgf` writes DGF streaming shards: one value row per DGGRID cell per
epoch, keyed by `_dg_cell_id` (uint64). FlexStream does **not** compute DGGRID
cells (there is no DGGRID library in the engine): every row must carry its cell
id, typically from a `window.group_by` on the cell column.

```yaml
output:
  format: dgf
  gcs_bucket: "gs://my-bucket/data/pressure/"
  merge_partitions: true
  shard_period: 60s                # 60 s files ...
  epoch_interval: 10s              # ... of six 10 s epochs (multi-epoch, as for H3F)
  dgf:
    cell_id_column: dg_cell_id     # input column with the cell id (default: _dg_cell_id)
    grid: /data/grid/pressure_grid.manifest.json   # optional: cells' DGF dataset (base + mesh)
  static_columns:
    - { name: region, type: string }
  temporal_columns:
    - { name: pressure_hpa, type: float32 }
    - { name: samples, type: int64 }
```

- **Cell id**: read from `dgf.cell_id_column` (default `_dg_cell_id`), renamed to
  `_dg_cell_id` and coerced to uint64 on every write path (it is added to the
  declared static columns by `OutputConfig::output_static_columns`). Declaring
  `{ name: _dg_cell_id, source: <input>, type: uint64 }` in `static_columns` is
  equivalent. A batch without the column fails the write with a clear error
  (never zero ids).
- **Validation** (`OutputConfig::validate`, at startup and `--dry-run`):
  `entity_key` other than `_dg_cell_id`, `geometry` (no cells from lat/lon), the
  key declared temporal or with a type other than uint64, an empty or ambiguous
  `cell_id_column`, and `dgf:` on another format are rejected. Multi-epoch DGF,
  like H3F, needs declared columns.
- **Files**: the same as the other formats — `{prefix}-w{window_start}.shd4`,
  SHD4, epoch-major, `entity_count` = cells in that file, entity order per file.
  With `merge_partitions` and `shard_period > epoch_interval` each file holds
  `shard_period / epoch_interval` epochs (see Multi-epoch shards); otherwise one
  epoch per file. Static columns repeat per epoch; a missing sample is null
  (float null slots are NaN). No base or mesh file is written (as for H3F).
- **Manifest**: `format: "dgf-streaming"`, `entityKey: {"name": "_dg_cell_id",
  "type": "uint64"}` (single- and multi-epoch), `_dg_cell_id` listed as a static
  `uint64` column, `live.shardEpochs` / `live.shardInterval` only when multi-epoch,
  and `grid` (from `dgf.grid`) when set. FlexDB (catalog format `dgf`),
  flexdb-wasm and Globe Trotter's `dgf-streaming` layer read it.

---

## In-Process Partition Merge (Compaction)

FlexStream can automatically merge all per-partition outputs for a given window into a **single unified *Flex shard** before writing to GCS. This eliminates the need for an external compaction job (e.g., a `flex-merge` batch process) and removes the N-files-per-window fan-out that downstream readers would otherwise have to handle.

### How It Works

```
Partition 0 → flush shard → MergeBatch ─────────────────┐
Partition 1 → flush shard → MergeBatch ──────────────▶  │  merge_writer_loop
Partition 2 → flush shard → MergeBatch ─────────────────┘      │
Partition 3 → flush shard → MergeBatch                          │
                                                                 ▼
                                             Concat Arrow batches + _partition col
                                                                 │
                                                         *Flex encode (zero-copy)
                                                                 │
                                                      GCS: {pipeline}-w{ts}.{ext}
```

When `merge_partitions: true` and `gcs_bucket` is set, `pipeline.rs` spawns a dedicated **`merge_writer_loop`** tokio task alongside the partition processing tasks. Each partition, instead of writing its window shard directly to GCS, submits a `MergeBatch` to the `MergeCollector` channel.

The `merge_writer_loop`:
1. **Accumulates** `MergeBatch` entries per `(window_start, table_name)` key
2. **Fires** when all expected partitions have reported (based on the live `AtomicUsize` partition count)
3. **Timeout fallback**: if not all partitions report within `2 × shard_period`, flushes the partial window (logs a warning)
4. **Concatenates** Arrow `RecordBatch` objects with a `_partition: Int32` metadata column appended for traceability
5. **Encodes** the merged batch to *Flex binary using the same zero-copy record-batch encoder re-exported by `flex_encoder` (writes SHD4)
6. **Writes** a single file to GCS using the unified naming convention: `{pipeline}-w{window_start}.{ext}`
7. **Late stragglers**: records arriving after the window has already been merged are written to a separate `{pipeline}-late/` subdirectory to avoid overwriting the primary shard

### YAML Configuration

```yaml
output:
  format: mfb
  gcs_bucket: "gs://my-bucket/data/output/"
  merge_partitions: true           # ← Enables in-process merge

  manifest:
    live_ttl: "1h"
    merged_interval: "1h"          # ← Compaction grain advertised to downstream readers
    merged_ttl: "24h"
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `merge_partitions` | bool | `false` | Enable in-process merge fan-in |
| `manifest.merged_interval` | duration | — | Compaction grain (e.g. `"1h"`) advertised in the streaming manifest |
| `manifest.merged_ttl` | duration | — | TTL for merged/compacted shard files |

> [!IMPORTANT]
> `merge_partitions` only works when `gcs_bucket` is set. For local development without GCS, partition outputs are written directly.

### Shard Format

Every file the pipeline writes (live, merged, late, multi-epoch) is an **SHD4** shard with the `.shd4` extension: a JSON header plus 64-byte aligned Arrow buffers, each raw/LZ4/ZSTD, with nulls kept. `output.shard_format` defaults to `shd4`; leave it unset. The manifest's `filePattern`s end in `.shd4` and carry no `shardFormat` field; FlexDB, pyflex, flexdb-wasm and Globe Trotter read the files directly. Byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md).

### File Naming Convention

| Mode | Filename |
|------|----------|
| Partition output (no merge) | `{pipeline}-w{window_start}.{ext}` |
| Merged output | `{pipeline}-w{window_start}.{ext}` (same — deterministic, overwrite-safe) |
| Late straggler | `{pipeline}-late/{pipeline}-w{window_start}-late.{ext}` |

For multi-table pipelines (e.g., `json_unnest` producing `flqs` + `rlqs` sub-tables), the prefix includes both pipeline and table: `{pipeline}-{table}-w{window_start}.{ext}`.

### Multi-epoch shards (GFB, MFB, H3F, DGF)

GFB, MFB, H3F or DGF output with `shard_period` longer than `epoch_interval` and
`merge_partitions: true` writes one file per **shard**, not per window. Example —
60 s files of six 10 s epochs:

```yaml
output:
  format: gfb
  merge_partitions: true
  shard_period: 60s          # file cadence
  epoch_interval: 10s        # epoch; the window size of the geo aggregation
  entity_key: platform_id    # Utf8 column; required
  geometry: { type: point, has_altitude: true, geom_is_temporal: true,
              position_columns: { lon: lng, lat: lat, alt: alt_ft } }
```

- Active when `OutputConfig::multi_epoch_shards()` holds: format `gfb`, `mfb`,
  `h3f` or `dgf`, `shard_period / epoch_interval > 1`, and `merge_partitions: true`
  (the assembler lives in the merge writer). Without `merge_partitions` every
  partition writes one file per epoch window, as before — not an error. Note
  the defaults (60 s / 10 s) give six epochs, so an MFB/H3F/DGF pipeline with
  `merge_partitions: true` and no explicit timing assembles 60 s files; set
  `shard_period` equal to `epoch_interval` for one epoch per file.
- Entity key: GFB `entity_key` (structural column). MFB requires `entity_key`,
  declared in `static_columns` — config validation (`OutputConfig::validate`,
  run at startup and by `--dry-run`) rejects it otherwise. H3F keys on
  `h3_cell_id` by default and stores it as uint64 even if not declared; DGF
  always keys on `_dg_cell_id` (uint64, from `dgf.cell_id_column`). For MFB, H3F
  and DGF the key is written as a static column, so it is set in every epoch.
- Multi-epoch MFB/H3F/DGF files hold only the declared `static_columns` /
  `temporal_columns` (plus the key); validation requires at least one.
- Per-window merge is unchanged (quorum, late handling); the per-window timeout
  is 2 × `epoch_interval`. A completed epoch window goes to a `ShardAssembler`
  (`engine/merge.rs`), which writes the shard:
  - at once, when every epoch has arrived and no epoch of the shard is still
    merging;
  - otherwise from the 5 s sweep, when the shard's final epoch arrived more
    than 2 × `epoch_interval` ago (gaps presumed empty) and no epoch of the
    shard is still merging;
  - or at the hard timeout, `shard_period + 2 × epoch_interval` after the
    shard's first epoch reached the assembler;
  - and on shutdown, for every pending shard.
- Missing data: an epoch with no rows is written as an empty epoch, so every
  file has `shard_period / epoch_interval` epochs and `epochs × N` rows (N =
  entities seen in the file). A missing sample is null in temporal columns;
  static values repeat per epoch; GFB positions are carried forward (last known
  position, carried across shards; leading gaps back-filled). A shard in which
  no epoch had rows writes no file.
- Encoding: `flex_format::encode_transposer::encode_multi_epoch_shard_as`
  (SHD4) — epoch-major (row `e × N + i` is entity `i` in epoch `e`); entity
  order is per file, first seen. GFB position columns are
  `longitude`/`latitude`/`altitude` with the entity key repeated per epoch.
- File name: `{prefix}-w{shard_start}.shd4`, `shard_start` aligned to
  `shard_period` in Unix time.
- Manifest: `live.epochInterval` = epoch (FlexDB maps time with it),
  `live.shardEpochs` = epochs per file, `live.shardInterval` = seconds per file
  (a streaming loader uses it to locate shard files by time). Both are written
  only when the assembler is active; otherwise they are omitted (one epoch per
  file). Multi-epoch MFB manifests also name the `entityKey`; DGF manifests
  always do.
- An epoch that arrives after its shard was written is dropped and counted in
  `records_produced_total{partition="late_dropped"}`. With `late_records: true`,
  late records are still written as single-epoch late files.
- Latency: a shard is written after its last epoch closes, so the live edge
  trails by about one shard period.

### Manifest Integration

The merge writer also backfills the streaming manifest's `columns` array from the merged batch schema on first write (one-shot per table). This ensures downstream readers can discover the output schema without parsing the binary files:

```json
{
  "format": "mfb-streaming",
  "live": { "epochInterval": 60, "ttl": "1h", ... },
  "merged": { "epochInterval": 3600, "ttl": "24h", ... },
  "columns": [
    { "name": "macaddr", "type": "string", "temporal": false },
    { "name": "fl_total_bytes", "type": "int64", "temporal": true }
  ]
}
```

### Key Implementation Files

| File | Role |
|------|------|
| `src/engine/merge.rs` | `MergeCollector`, `MergeBatch`, `merge_writer_loop`, `flush_merged_window` |
| `src/engine/pipeline.rs` | Spawns merge task; partition tasks submit `MergeBatch` via `merge_collector` |
| `src/config/pipeline.rs` | `OutputConfig.merge_partitions`, `ManifestConfig.merged_interval/merged_ttl` |
| `src/sink/gcs_writer.rs` | `merged_filename()`, `late_filename()` naming helpers |
| `src/sink/manifest.rs` | Writes `merged` block to manifest; `populate_columns_from_schema()` |
| `tests/merge_logic_test.rs` | Unit tests for `merge_writer_loop` concatenation and GCS write |

> [!TIP]
> All production pipelines use `merge_partitions: true`. Without it, FlexDB must handle N files per window epoch, increasing metadata overhead. The merge writer's per-window timeout (2× shard_period, or 2× epoch_interval with multi-epoch shards) is a safety net — in practice all partitions report within a few seconds of the window close.

> [!WARNING]
> When adding a new stateful stage, ensure its per-partition state does **not** need to be reconciled across the merge boundary. The merge writer only sees the final flushed `RecordBatch` per partition — it has no access to in-flight accumulator state. Cross-partition state reconciliation requires the `checkpoint` + `group_by: group_by` path instead.

## Timestamp Columns — Raw Integers in the Pipeline, Converted at Each Sink

> [!IMPORTANT]
> This is a core FlexStream design principle. Read this section before touching any timestamp handling in stages or sinks.

**Timestamp values stay as raw `Int64` throughout all pipeline stages.** They are converted to the sink's native timestamp type **only at the sink boundary**, using `timestamp_columns` config declared on each sink. The Arrow batch is never modified — conversion happens during encoding.

### Why this design

The windowing engine naturally produces integer timestamps:
- `win_start` / `win_end` — epoch **seconds** (Int64)
- `win_time` — epoch **milliseconds** (Int64, value = `win_end * 1000 - 1`)

Keeping them as integers through all stages means:
- Derive expressions like `YEAR(win_end)`, `HOUR(win_end)` work correctly (they expect seconds)
- GCS/MFB shards store compact integers rather than timestamp types
- Each sink independently decides how to represent the value

### Sink-level conversion

| Sink | Target type | `unit: seconds` | `unit: milliseconds` | `unit: microseconds` |
|---|---|---|---|---|
| BigQuery | `TIMESTAMP` (BQ microseconds) | `×1_000_000` | `×1_000` | `×1` |
| Kafka loopback | Avro `timestamp-millis` | `×1_000` | `×1` | `×1` |

### YAML Configuration

```yaml
# BQ sink
bq_sink:
  # ── Throughput tuning (three coupled parameters) ──────────────────────────
  #
  # batch_size: maximum rows per append_rows gRPC call. Default: 5000.
  #   At 154 bytes/record, 50000 rows = ~7.7MB — safely under the 10MB BQ limit.
  #   Use 50000 for high-throughput L1 pipelines (100K+ msgs/sec).
  #
  # channel_capacity: total bounded channel slots across ALL writers. Default: 512.
  #   Each writer receives (channel_capacity / writer_parallelism) slots.
  #   Increasing this buffers more during BQ latency spikes but raises memory ceiling.
  #   Memory ceiling: channel_capacity × rows_per_batch × bytes_per_row.
  #   For US-scale L1 (200K msgs/sec, 154 bytes): 2048 × 10000 × 154 = ~3.1GB max.
  #
  # writer_parallelism: number of independent BQ writer tasks. Default: 1.
  #   Each writer gets its own channel (channel_capacity/N slots) and its own
  #   BqWriterPool with a dedicated BQ gRPC connection. Submissions are distributed
  #   across writers via atomic round-robin — zero-copy, no data moved.
  #
  #   Use for L1 BQ-only pipelines at 100K+ msgs/sec. L2 pipelines (post-window-flush)
  #   generally do not need it — aggregated output volume is already low.
  #   Do not set writer_parallelism above the Kafka partition count — extra writers
  #   receive zero traffic and waste BQ client connections.
  #
  #   Example — US L1 pipeline (200K msgs/sec, 16 partitions):
  #     batch_size: 50000        → 7.7MB per gRPC call, efficient chunking
  #     channel_capacity: 2048   → 2048/16 = 128 slots per writer
  #     writer_parallelism: 16   → 16 independent drain paths, zero channel drops
  #
  batch_size: 50000
  channel_capacity: 2048
  writer_parallelism: 16        # omit or set to 1 for low-volume pipelines
  # ──────────────────────────────────────────────────────────────────────────
  timestamp_columns:
    - { name: win_start, unit: seconds }      # seconds  → BQ TIMESTAMP via ×1_000_000
    - { name: win_end,   unit: seconds }      # seconds  → BQ TIMESTAMP via ×1_000_000
    - { name: win_time,  unit: milliseconds } # millis   → BQ TIMESTAMP via ×1_000

# Loopback sink (Avro timestamp-millis target)
loopback:
  - topic_id: "<hash>"
    timestamp_columns:
      - { name: win_start, unit: seconds }    # seconds  → Avro timestamp-millis via ×1_000
      - { name: win_end,   unit: seconds }    # seconds  → Avro timestamp-millis via ×1_000
      # win_time omitted — already ms, Avro schema declares it timestamp-millis,
      # coerce wraps Long→TimestampMillis without any arithmetic
```

Valid units: `seconds` (default), `milliseconds`, `microseconds`.

### What NOT to do

- ❌ **Do NOT** convert timestamp columns inside pipeline stages (`column_transform`, `derive`, `expression`). This would permanently change the int value and break YEAR/HOUR/MINUTE derive expressions.
- ❌ **Do NOT** add timestamp arithmetic to `coerce_avro_value_with_names` in `kafka_producer.rs`. The `apply_ts_multiplier` function (driven by `timestamp_columns` YAML) is the **sole** unit-conversion path. Commit `ca2656d` broke this with `v * 1000` in coerce, producing 1000× wrong timestamps on the wire for all loopback consumers.
- ❌ **Do NOT** omit `timestamp_columns` and expect the sink to auto-detect timestamp columns. Detection is explicit-only; columns not listed pass through as raw longs.

### Implementation files

| File | Role |
|---|---|
| `src/sink/bq_writer.rs:39-56` | `TimestampUnit` enum + `TimestampColumnConfig` struct (shared by both sinks) |
| `src/sink/bq_writer.rs:249-300` | `encode_batch_to_proto_rows` — applies `×1_000_000` or `×1_000` multipliers per column |
| `src/sink/kafka_producer.rs:36-58` | `compute_avro_ts_multipliers` + `apply_ts_multiplier` — applies `×1_000` for loopback |
| `src/sink/kafka_producer.rs:218-242` | Coerce `Long→TimestampMillis` — wraps type only, **no arithmetic** |
| `src/config/pipeline.rs:956-962` | `LoopbackConfig.timestamp_columns` field declaration |

## Loopback — Kafka Re-Publish

Re-publishes flattened/transformed data back to Kafka for downstream consumers.

```yaml
loopback:
  - table: cid_stats              # Sub-table name (from json_unnest)
    env: GCPPROD
    topic_id: "<hex-hash>"
    topic_name: "l1.output.flqs"
    format: avro
    avro_schema_path: "pipelines/schemas/flqs.avsc"  # Optional: exact output schema
    compression: snappy            # snappy | gzip | none
    batch_size: 10000
    linger_ms: 100
    acks: "all"                    # all | 1 | 0
    max_in_flight: 5
    buffer_memory_bytes: 67108864  # 64MB
    queue_max_messages: 5000000    # Optional: producer queue depth (default 5M)
    kafka:                         # Optional: passthrough, see "kafka: — Kafka property passthrough"
      producer: { message.timeout.ms: 5000 }
    timestamp_columns:            # Int64 columns to encode as Avro timestamp-millis
      - { name: win_start, unit: seconds }    # epoch seconds → ×1_000 → ms
      - { name: win_end,   unit: seconds }
```

### `List<Struct>` columns on loopback (Avro `array<record>`)

`array_collect` with `shape: struct` produces `List<Struct<..>>` Arrow arrays.
The Kafka loopback encodes these as Avro `array<record>` — each element becomes
an Avro `Record` with the struct's member fields. The Avro schema must declare
the column as `"type": {"type": "array", "items": {"type": "record", ...}}`.

The coercion pipeline (`coerce_avro_value_with_names`) recursively handles:
- `AvroValue::Array` → recurse into each item
- `AvroValue::Record` → match each field against the schema, recurse into Union wrappers

No special YAML config is needed — the loopback automatically detects `StructArray`
columns in the Arrow batch and dispatches to the record encoder.

---

## AutoTuner — Self-Optimizing Engine

FlexStream eliminates manual Kafka tuning. The AutoTuner runs automatically:

1. **Calibration** (5s at startup): measures velocity + record size
2. **Classification** into 5 tiers:

| Tier | Records/sec | Batch Size | HashMap Pre-alloc | Shard Target Rows |
|------|:-----------:|:----------:|:-----------------:|:-----------------:|
| NANO | <100 | 100 | 64 | 1,000 |
| MICRO | 100–10K | 500 | 256 | 10,000 |
| STANDARD | 10K–100K | 2,000 | 1,024 | 50,000 |
| LARGE | 100K–1M | 5,000 | 4,096 | 200,000 |
| MASSIVE | >1M | 10,000 | 16,384 | 500,000 |

3. **13 settings auto-derived** from velocity × record_size (Kafka fetch sizes, queue depths, batch sizes, HashMap alloc, memory budget split)
4. **GCS-persisted profiles** for instant restart (24h TTL, version-locked)
5. **Continuous EWMA drift detection** at runtime:
   - STABLE (<1.5×): no action
   - MILD (1.5–3×): hot-swap internal settings via atomics (lock-free)
   - MAJOR (3–10×): reclassify, hot-swap, persist new profile
   - EXTREME (>10×): signal graceful restart
6. **Container-aware**: auto-detects cgroup v1/v2 memory limits, allocates 80%

**Override**: YAML `source` settings always override AutoTuner if explicitly set.

---

## Monitoring

### Prometheus Metrics (auto-exposed)

```yaml
monitoring:
  prometheus:
    port: 9090                     # Default: 9090
    path: /metrics                 # Default: /metrics
    enabled: true                  # Default: true
```

**Counters**: `flexstream_records_consumed_total`, `flexstream_records_produced_total`, `flexstream_bytes_consumed_total`, `flexstream_bytes_written_total`, `flexstream_shards_written_total`, `flexstream_batches_processed_total`, `flexstream_errors_total`, `flexstream_warnings_total`

**Gauges**: `flexstream_partition_count`, `flexstream_event_time_skew_seconds`

**Histograms**: `flexstream_gcs_write_latency_ms`, `flexstream_avro_decode_latency_ms`, `flexstream_encode_latency_ms`

All metrics are labeled with `pipeline="{name}"`.

#### Checkpoint Metrics

| Metric | Type | Labels | Purpose |
|--------|------|--------|---------|
| `flexstream_checkpoint_bytes` | Histogram | `tier` | Bytes per checkpoint (boundary\|sigterm) |
| `flexstream_checkpoint_latency_ms` | Histogram | `tier` | E2E checkpoint write time |
| `flexstream_checkpoint_gcs_latency_ms` | Histogram | `tier`, `file_type` | Per-file GCS write latency |
| `flexstream_checkpoint_lag_keys` | Gauge | — | LAG entities in most recent checkpoint |
| `flexstream_checkpoint_window_groups` | Gauge | — | Window groups serialized |
| `flexstream_checkpoint_total` | Counter | `tier`, `result` | Checkpoints attempted (success\|error) |
| `flexstream_checkpoint_recovery_total` | Counter | `result` | Recovery attempts (success\|not_found\|error) |
| `flexstream_shutdown_info` | Gauge | `cause`, `trigger` | Shutdown cause (sigterm\|consumer_end × trigger) |

`trigger` values: `gke_maintenance`, `rollout_restart`, `node_drain`, `k8s_managed`, `local_dev`. Requires **podinfo Downward API volume** (see Deployment section).

### Google Cloud Monitoring Dashboard

Each pipeline should have a `dashboard.json` in `k8s/{deployment-name}/` with these standard widgets:
Pod Count, Partition Count, Event Time Skew, CPU/Memory, Records Consumed/Produced, Bytes Consumed/Written, Shards Written, GCS/Avro/Encode Latency (p50/p95/p99), Batches Processed, Errors, Warnings, **Checkpoint Size/Latency, Shutdown Trigger**.

Copy the `dashboard.json` of an existing job in `k8s/` as the template — the
widget set above is the same for every pipeline.

### PodMonitoring (GMP)

```yaml
# k8s/{deployment}/pod-monitoring.yaml
apiVersion: monitoring.googleapis.com/v1
kind: PodMonitoring
metadata:
  name: flexstream-{name}-monitoring
  namespace: flexstream
spec:
  selector:
    matchLabels:
      app: flexstream
      pipeline: {pipeline-label}
  endpoints:
    - port: metrics
      interval: 15s
      path: /metrics
```

---

## Deployment

Use `/flex-deploy-stream` workflow. Key steps:

> [!IMPORTANT]
> Nothing environment-specific — registry, bucket, namespace — is checked into
> this repo. Supply them from your own environment; see the `configuration`
> skill. The placeholders below are shell variables, not repo values.

```bash
# 1. Build from the workspace root (always linux/amd64 for amd64 nodes)
docker build --platform linux/amd64 -f crates/flexstream/Dockerfile -t "$REGISTRY/flexstream:latest" .

# 2. Push
docker push "$REGISTRY/flexstream:latest"

# 3. Publish the pipeline config where the pod reads it from
gcloud storage cp {file}.yaml "$CONFIG_URI/{job-name}/pipeline.yaml"

# 4. Restart (pulls the new image + re-reads the config)
kubectl rollout restart deployment/flexstream-{name} -n "$NS"

# 5. Verify
kubectl rollout status deployment/flexstream-{name} -n "$NS" --timeout=180s
```

> [!IMPORTANT]
> **Pipeline configs are fetched at startup, not baked into the image.** The pod
> takes `--config <uri>`; the URI may be `gs://…`, `s3://…` or a local path. No
> ConfigMap is needed for pipeline config.
>
> Pipeline YAML, K8s manifests, `pod-monitoring.yaml` and dashboard configs are
> **data, not code** — they live in a deployment repository, not here.

### Representative pipeline shapes

The pipelines a deployment actually runs are defined by its own YAML, not by
this repo. These are the shapes that recur, useful as a starting point when you
scaffold a new job:

| Level | Typical stage chain | Partitions | Notes |
|:-----:|---------------------|:----------:|-------|
| L1 | `avro_fields` → `map_extract` → `json_unnest` → `lag` → merge | 4 | Raw per-entity telemetry, one row in, one row out |
| L1 | `avro_fields` → GFB output | 4 | Geospatial track output |
| L2 | `key_by` → tumbling `window` → `aggregations` → stream JOIN | 16 | Highest-volume shape; partition count follows the source topic |
| L2 | `pre_enrichment` (dimension JOIN) → hop `window` → `pre_aggregation` → `weighted_avg` | 4 | Dimension-enriched rollups |
| L2 | `row_filter` → hop `window` (300s/60s) → sink + Kafka loopback | varies | Loopback feeds a downstream L2 pipeline |

> [!IMPORTANT]
> **Mandatory Pod Spec Requirements** — Every FlexStream deployment MUST include:
> 1. `NODE_NAME` env var from Downward API (`spec.nodeName`)
> 2. `podinfo` volume (Downward API) exposing `metadata.labels` and `metadata.annotations`
> 3. `podinfo` volume mount at `/etc/podinfo` (readOnly)
>
> These enable shutdown cause detection (`flexstream_shutdown_info` metric). Without the podinfo volume, restart triggers default to `k8s_managed`.

```yaml
# Required env vars (in container spec)
env:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
  - name: NODE_NAME
    valueFrom:
      fieldRef:
        fieldPath: spec.nodeName

# Required volume mount (in container spec)
volumeMounts:
  - name: podinfo
    mountPath: /etc/podinfo
    readOnly: true

# Required volume (in pod spec)
volumes:
  - name: podinfo
    downwardAPI:
      items:
        - path: labels
          fieldRef:
            fieldPath: metadata.labels
        - path: annotations
          fieldRef:
            fieldPath: metadata.annotations
```

### Useful Commands

```bash
kubectl get pods -n "$NS" -o wide       # Pod status
kubectl top pods -n "$NS"               # Resource usage
kubectl logs -f deployment/flexstream-{name} -n "$NS" --tail=100  # Tail logs
kubectl scale deployment/flexstream-{name} -n "$NS" --replicas=0  # Stop
```

---

## Streaming Manifest

Written to GCS as `{pipeline}.manifest.json`:

```json
{
  "format": "mfb-streaming",
  "version": 2,
  "pipeline": "my-pipeline",
  "table": "my-table",
  "live": { "epochInterval": 60, "ttl": "1h", "filePattern": "my-pipeline-my-table-w{window_start}.shd4" },
  "merged": { "epochInterval": 3600, "ttl": "24h", "filePattern": "my-pipeline-my-table-merged-w{window_start}.shd4" },
  "columns": [
    { "name": "mac", "type": "string", "temporal": false },
    { "name": "total_bytes", "type": "int64", "temporal": true }
  ]
}
```

The `columns` array enables downstream schema discovery without parsing binary files. `format` is `{output.format}-streaming`; patterns end in `.shd4`. GFB streaming manifests add `geometryType`, `hasAltitude` and `entityKey`; multi-epoch MFB manifests add `entityKey` (readers join adjacent files by it); `dgf-streaming` manifests always add `entityKey` (`_dg_cell_id`, uint64) and, from `output.dgf.grid`, `grid`; H3F manifests add `grid` / `mesh` from `output.h3f`; any output written as multi-epoch shards adds `live.shardEpochs` / `live.shardInterval`.

---

## Pipeline Composition Matrix

Shows which features each pipeline uses — proves composability:

| Feature | Device telemetry (L1) | Flow usage (L2) | Enriched sessions (L2) | Capacity rollup (L2) | Hive-Mind (Correlator) |
|---------|:---------------------:|:---------------:|:----------------------:|:--------------------:|:---------------------:|
| Avro decode | ✅ | ✅ | ✅ | ✅ | ✅ |
| MAP extract | ✅ | — | — | — | — |
| JSON unnest + row_filter | ✅ | — | ✅ | — | — |
| Route by field (fan-out) | — | — | — | — | — |
| LAG deltas (with filter) | ✅ | — | ✅ | — | — |
| Column transforms | — | ✅ | ✅ | — | — |
| Pre-enrichment (BQ dimension) | — | — | ✅ | — | — |
| Pre-aggregation expressions | — | — | ✅ | ✅ | — |
| Tumbling window | — | ✅ | — | — | — |
| Hop window (sliding) | — | — | ✅ | ✅ (300s/60s) | ✅ (900s/60s slide) |
| Window flush + ring-buffer dedup | — | ✅ | ✅ | ✅ | ✅ |
| GROUP BY aggregation | — | ✅ | ✅ | ✅ | — |
| Weighted average | — | — | ✅ | — | — |
| Post-agg expressions (IF/ELSE) | — | ✅ | ✅ | — | — |
| Stream JOIN (Kafka) | — | ✅ | ✅ | — | — |
| BQ dimension JOIN | — | — | ✅ | — | — |
| BQ direct write (bq_sink) | — | ✅ | — | ✅ | — |
| Cross-zone similarity clustering | — | — | — | — | ✅ |
| LLM narrative synthesis | — | — | — | — | ✅ |
| Webhook dispatch (Slack + PD) | — | — | — | — | ✅ |
| Kafka loopback | ✅ | — | — | ✅ | — |
| Merge partitions | — | — | ✅ | ✅ | — |
| Streaming manifest | ✅ | ✅ | ✅ | ✅ | ✅ |

## Creating New Pipelines

Use the `/flex-create-streaming-job` workflow to scaffold. It will:
1. Extract the Avro schema from the Kafka topic
2. Sample the stream to understand velocity and content
3. Generate the pipeline YAML and K8s deployment config
4. Present findings so you can choose features (LAG columns, aggregations, JOINs)

---

## Hive-Mind Correlator Pipeline

The Hive-Mind Correlator is a **specialized FlexStream pipeline** that implements global, federated root cause analysis. A single instance consumes `IncidentVector` Avro messages published by edge-zone `flexlog-rca-agent` instances and correlates them into multi-zone P1 incidents.

```
Edge Zone A (PPN-1)                     Edge Zone B (CN-1)
  flexlog-rca-agent                       flexlog-rca-agent
       │                                        │
       │  IncidentVector (Avro)                 │
       └──────────────┬─────────────────────────┘
                      ▼
              Kafka Topic
           (flexlog.incident.vectors)
                      │
                      ▼
        ┌─────────────────────────────┐
        │   Hive-Mind Correlator      │
        │   (FlexStream on SSO)       │
        │                             │
        │  1. avro_decode             │
        │  2. window_assign (900s)    │
        │  3. window_flush + dedup    │
        │  4. cross_zone_similarity   │
        │  5. llm_synthesize          │
        │  6. webhook_dispatch        │
        └────────┬────────────────────┘
                 │
        ┌────────┴──────────────────┐
        │   GCS: MFB output         │
        │   Slack: Block Kit alert  │
        │   PagerDuty: P1 incident  │
        └───────────────────────────┘
```

### Pipeline YAML: `hive-mind-correlator.yaml` (supplied at runtime, not in this repo)
### Cardinality: exactly one instance, globally
### Deployment strategy: `Recreate` (single consumer — never run 2 pods)

> [!IMPORTANT]
> The Hive-Mind Correlator uses `strategy: Recreate` in its Deployment. This MUST NOT be changed to `RollingUpdate`. The correlator holds a Kafka consumer group partition — running two pods concurrently splits the partition, breaking stateful windowing and causing the newer pod to receive 0 messages while the older pod retains the assignment.

---

### Stage 1: `avro_decode`

**File**: `src/transform/avro_decoder.rs`

Decodes `IncidentVector` Avro messages from the `flexlog.incident.vectors` Kafka topic into Arrow `RecordBatch`. This is the **only copy** in the pipeline — fields go directly into pre-sized `ArrayBuilder` allocations.

**IncidentVector Avro → Arrow Schema:**

| Field | Arrow Type | Notes |
|-------|-----------|-------|
| `zone_id` | `Utf8` | e.g. `"PPN-1"`, `"CN-1"` |
| `epoch` | `Int64` | Unix epoch seconds |
| `anomaly_embedding` | `ListArray(Float32)` | 384-dim semantic vector |
| `statistical_profile` | `Utf8` (JSON string) | Serialized `StatisticalProfile` |
| `blast_radius` | `Int32` | Number of affected hosts |
| `confidence` | `Float32` | `fire_pct / 100.0` |

> [!IMPORTANT]
> The Avro decoder emits `anomaly_embedding` as a `ListArray<Float32>` (variable-length), NOT `FixedSizeListArray`. The `cross_zone_similarity` stage handles all three array types (`FixedSizeList`, `List`, `LargeList`, and even `Utf8` JSON) for maximum robustness.

---

### Stage 2: `window_assign`

**File**: `src/engine/stages/window_assign.rs`

Accumulates `IncidentVector` records into a **sliding window** keyed purely by partition (no GROUP BY — incident vectors are already aggregated by the edge RCA agents).

**YAML config:**
```yaml
- type: window_assign
  window:
    type: sliding
    size: 900s          # 15-minute accumulation window
    slide: 60s          # Evaluate every 60 seconds
    watermark_tolerance: 60s
    timestamp_field: epoch
    max_open_windows: 20
    idle_timeout: 120s
```

**Key fields:**
- `size: 900s` — the correlator accumulates 15 minutes of incident vectors to catch slow fault propagation across zones
- `slide: 60s` — evaluates every minute (eager eval enabled)
- `idle_timeout: 120s` — closes windows if no new data arrives (handles low-volume NANO-tier stream)
- `max_open_windows: 20` — bounds memory for burst scenarios

---

### Stage 3: `window_flush`

**File**: `src/engine/stages/window_flush.rs`

Timer-driven flush of the accumulated window to downstream stages. In `eager_eval` mode (used by the correlator), the flush also applies **ring-buffer per-zone deduplication** to ensure that if the same zone publishes multiple IncidentVector messages within the window (e.g., for an ongoing incident), only the **latest** message per zone is forwarded.

**Key behavior:**
```
Raw batch (900s window): [PPN-1@t=0, PPN-1@t=60, CN-1@t=30, CN-1@t=90]
After dedup:             [PPN-1@t=60, CN-1@t=90]   ← latest per zone
```

This prevents the `cross_zone_similarity` stage from double-counting ongoing incidents from the same zone.

**YAML config:**
```yaml
- type: window_flush
  # (no additional config — behavior controlled by window_assign above)
```

---

### Stage 4: `cross_zone_similarity`

**File**: `src/engine/stages/cross_zone_similarity.rs`

The core correlation algorithm. Consumes the deduplicated window batch of `IncidentVector` rows and produces **one output row per correlated multi-zone fault cluster**.

**Algorithm:**
1. **O(1) Early-exit**: If all incidents in the window share the same `zone_id`, immediately return empty (no output). This is the common case — single-zone incidents are handled by local RCA agents.
2. **O(N²) pairwise cosine similarity** across all incident embedding vectors, skipping same-zone pairs
3. **Union-Find (DSU)** with path compression + union-by-rank — transitively links similar incidents into clusters
4. **Per-cluster synthesis** — for each cluster spanning `≥ min_zones` distinct zones:
   - `temporal_spark` — zone with **earliest epoch** (probable root-cause origin)
   - `dominant_zone` — zone with **highest blast_radius** (most impacted)
   - `avg_confidence` / `min_confidence` — pairwise cosine statistics
   - `cluster_id` — stable AHash of sorted zone_ids + spark epoch
   - Enrichment JSONs: `propagation_json`, `zone_errors_json`, `severity_json`, `zone_incident_counts_json`

**Output schema (one row per fault cluster):**

| Column | Type | Description |
|--------|------|-------------|
| `cluster_id` | `UInt32` | Stable AHash of zones + spark epoch |
| `zones_affected` | `Utf8` | Comma-separated zone list |
| `zone_count` | `UInt32` | Number of distinct zones |
| `temporal_spark_zone` | `Utf8` | Zone with earliest epoch (root cause) |
| `temporal_spark_epoch` | `Int64` | Unix epoch of the first fault |
| `spark_error` | `Utf8` | Spark zone's dominant error |
| `dominant_zone` | `Utf8` | Zone with highest blast_radius |
| `dominant_error` | `Utf8` | Dominant zone's fire_error |
| `total_hosts_affected` | `Int64` | Sum of blast_radius across cluster |
| `max_blast_radius` | `Int64` | Highest blast_radius in cluster |
| `avg_confidence` | `Float32` | Mean pairwise cosine similarity |
| `min_confidence` | `Float32` | Minimum pairwise cosine (floor) |
| `propagation_json` | `Utf8` | JSON: zone cascade timeline |
| `zone_errors_json` | `Utf8` | JSON: top-3 errors per zone |
| `severity_json` | `Utf8` | JSON: aggregated severity distribution |
| `zone_incident_counts_json` | `Utf8` | JSON: incident count per zone |

**YAML config:**
```yaml
- type: cross_zone_similarity
  threshold: 0.65      # Cosine similarity threshold for clustering
  min_zones: 2         # Minimum distinct zones required to emit (suppress single-zone)
```

**Zero-copy pattern:** Column resolvers (`extract_string_col`, `extract_i64_col`, etc.) use `schema.index_of()` + `downcast_ref()` called **once per batch** before the inner loops. The `simd_json` reusable buffer (`json_buf`) amortizes allocations across rows when parsing `statistical_profile` JSON strings.

> [!IMPORTANT]
> When adding new fields from the `IncidentVector` to this stage, always use the pre-resolved column extraction helpers at the top of `process()`. Never call `batch.column_by_name()` inside row loops — it's O(N) per row.

---

### Stage 5: `llm_synthesize`

**File**: `src/engine/stages/llm_synthesize.rs`

Generates a **global RCA narrative** from the fault cluster topology using Vertex AI Gemini. Falls back to a deterministic heuristic string if Gemini is unavailable (IAM error, rate limit, network issue).

**Input**: One `RecordBatch` row per fault cluster from `cross_zone_similarity`
**Output**: Same schema + appended `rca_narrative: Utf8` column

**Prompt construction** pulls from cluster columns:
- Zone propagation timeline (`propagation_json`)
- Top-3 errors per zone (`zone_errors_json`)
- Severity distribution (`severity_json`)
- Temporal spark (root cause zone + epoch)
- Dominant zone impact (blast radius)

**Heuristic fallback** (when Gemini unavailable):
```
"[HIVE-MIND] Multi-zone fault: {zone_count} zones affected. 
 Temporal spark at {temporal_spark_zone} (epoch {temporal_spark_epoch}).
 Dominant impact in {dominant_zone} — {total_hosts_affected} hosts.
 Cluster confidence: {avg_confidence:.2}."
```

**Zero-copy pattern:** `LlmColumns` struct pre-resolves all Arrow column references once at `process()` entry:
```rust
struct LlmColumns<'a> {
    cluster_id:      Option<&'a UInt32Array>,
    zones_affected:  Option<&'a StringArray>,
    temporal_spark_zone: Option<&'a StringArray>,
    // ... all columns resolved once, used per-row by index
}
```

**YAML config:**
```yaml
- type: llm_synthesize
  model: "gemini-2.5-flash"
  temperature: 0.1      # Low temperature for deterministic RCA narratives
```

---

### Stage 6: `webhook_dispatch`

**File**: `src/engine/stages/webhook_dispatch.rs`

Dual-channel alert dispatch: **Slack Block Kit** + **PagerDuty Events API v2**. Applies cooldown deduplication via `DashMap` keyed on `cluster_id` to prevent repeated alerts for the same ongoing incident cluster.

**Dispatch logic per cluster row:**
1. Check `DashMap` cooldown for `cluster_id` — skip if within `cooldown_seconds`
2. Send **Slack Block Kit** message (always, if `SLACK_WEBHOOK_URL` is set)
3. Send **PagerDuty trigger** only when:
   - `zone_count >= 2` AND `total_hosts_affected >= min_hosts_for_pagerduty`
4. Record cluster_id + timestamp in cooldown cache

**Slack Block Kit** format includes:
- Header: severity indicator + pipeline name
- Section: zones affected, temporal spark zone + error
- Section: dominant zone + error, total hosts
- Section: confidence score + zone count
- Context: cluster ID + timestamp

**PagerDuty** payload:
- `severity: "critical"` for multi-zone P1 incidents
- `dedup_key: "hivemind-{cluster_id}"` for alert deduplication
- `custom_details`: full cluster topology JSON

**Zero-copy pattern:** `WebhookColumns` struct pre-resolves all Arrow column references once:
```rust
struct WebhookColumns<'a> {
    cluster_id:           Option<&'a UInt32Array>,
    zones_affected:       Option<&'a StringArray>,
    zone_count:           Option<&'a UInt32Array>,
    total_hosts_affected: Option<&'a Int64Array>,
    rca_narrative:        Option<&'a StringArray>,
    // ... resolved once per batch, not per row
}
```

**YAML config:**
```yaml
- type: webhook_dispatch
  min_hosts_for_pagerduty: 2    # PD only fires when ≥ N hosts affected across zones
  cooldown_seconds: 1800        # 30-min cooldown per cluster_id to prevent alert storms
```

**Environment variables consumed:**
- `SLACK_WEBHOOK_URL` — Slack incoming webhook URL
- `PAGERDUTY_ROUTING_KEY` — PagerDuty Events API v2 routing key

> [!IMPORTANT]
> `WebhookDispatchStage` has a private `cache: DashMap` field. Always instantiate via `WebhookDispatchStage::new(min_hosts, cooldown_secs)` — never as a struct literal.

---

### Deploying the Hive-Mind Correlator

All FlexStream pipelines share one image; the correlator is just a different
pipeline YAML pointed at the same binary.

```bash
# 1. Build the shared FlexStream image (from the workspace root)
docker build --platform linux/amd64 \
  -f crates/flexstream/Dockerfile \
  -t <your-registry>/flexstream:latest .

# 2. Push
docker push <your-registry>/flexstream:latest

# 3. Publish the pipeline config where the pod reads it from
gcloud storage cp hive-mind-correlator.yaml \
  "$FLEXSTREAM_CONFIG_URI/hive-mind-correlator/pipeline.yaml"

# 4. BEFORE deploying, find where a correlator is already running
kubectl get deployments -A -l pipeline=hive-mind-correlator

# 5. Restart it in place
kubectl rollout restart deployment/flexstream-hive-mind-correlator -n "$NS"
kubectl rollout status  deployment/flexstream-hive-mind-correlator -n "$NS" --timeout=180s
```

> [!WARNING]
> **Exactly one correlator may run against a given consumer group.** Start a
> second one — in another cluster, another namespace, anywhere — and it comes up
> with `assigned=Some(0)` and `Consumer IDLE` warnings, because the first instance
> still holds the assignment. It will look deployed and correlate nothing.
> Always run step 4 before step 5.

### Monitoring the Correlator

```bash
# Live log tail
kubectl logs -f -n "$NS" deployment/flexstream-hive-mind-correlator

# Key log messages to watch for:
# ✅ HEALTHY: "Partition assignment received partitions=1"
# ✅ CONSUMING: "Consumer throughput msgs_per_sec=N"
# ✅ DEDUP: "Eager eval: emitting deduplicated ring buffer union"
# ✅ SINGLE-ZONE: "Single-zone window — skipping O(N²)" (expected when 1 zone active)
# ✅ CORRELATION: "HiveMind: cross-zone fault cluster detected"
# ⚠️  BLOCKED: "Consumer IDLE — no messages received … assigned=Some(0)" → another instance holds the group
#     (`partitions=` counts only partitions with buffered rows, so it is 0 whenever the consumer is idle)
# ❌ STUCK: "Liveness FAILED — Kafka source stuck" → see flexstream_source_stuck{source,topic}; the pod restarts
#     (restart loop? STUCK_THRESHOLD_SECS=0 turns the restart off while you fix the cause)
# ⚠️  OVER-SUBSCRIBED: "… group members subscribe to this topic but it has only N partition(s)" → more replicas or
#     shared-group.id consumers than partitions; the extra members never get one and restart in a loop
# ⚠️  NO CLUSTER: "no qualifying cross-zone clusters" → check min_zones config
```

### Adding a New RCA Zone to the Correlator

1. Deploy a new `flexlog-agent` + `flexlog-rca-agent` pair to the target cluster
2. Set a unique `zone_id` in the RCA config (e.g., `"CN-2"`)
3. Ensure the RCA agent points to the same Kafka `topic_id`
4. The Hive-Mind Correlator automatically picks up the new zone's `IncidentVector` messages — no correlator changes needed
5. Once 2+ zones are active, test with the chaos generator to trigger multi-zone incidents

---

## Shared Kafka Library — NEVER Reimplement Types That Already Exist

> [!IMPORTANT]
> Kafka connection, tuning and authentication types live in the
> **`flexstream-kafka-client`** crate. Redefining one of them locally compiles
> fine and then fails at the library call site, because a structurally identical
> type is still a *different* type to the compiler. The failure surfaces as a
> confusing mismatch far from the duplicate definition.

### The Pattern to Recognise and Avoid

Agents repeatedly reintroduce a local copy of an infrastructure type — then pass
it, or a `&str` derived from it, into a `flexstream_kafka_client` function that
expects the library's own type. Every reversion looks the same: a fresh local
`enum`/`struct` with an `as_str()` impl, replacing a `pub use` import.

### The Rule

**Before adding any type to flexstream that sounds like infrastructure
vocabulary** (`KafkaTuningConfig`, `OAuthContext`, `KafkaConnectionConfig`,
`SecretResolver`, …) — check the client crate first:

```bash
grep -rn "YourType" crates/flexstream-kafka-client/src/
```

If it exists there, **import and re-export it**. Never duplicate it.

### Correct Pattern (use this)

```rust
// re-export, don't redefine
pub use flexstream_kafka_client::KafkaTuningConfig;

// pass the library's own type straight through
let consumer = flexstream_kafka_client::build_stream_consumer(&target, &tuning)?;
```

### Wrong Pattern (never do this)

```rust
// ❌ a local twin of a library type
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct KafkaTuningConfig { /* same fields */ }

// ❌ stringly-typed hand-off into the library
build_stream_consumer(&target, tuning.as_str())
```

### Types That Live in `flexstream-kafka-client` (do not reimplement)

| Type | Path |
|---|---|
| `KafkaConnectionConfig` | `flexstream_kafka_client::config::KafkaConnectionConfig` |
| `KafkaConsumerConfig` | `flexstream_kafka_client::config::KafkaConsumerConfig` |
| `KafkaProducerConfig` | `flexstream_kafka_client::config::KafkaProducerConfig` |
| `KafkaTuningConfig` | `flexstream_kafka_client::config::KafkaTuningConfig` |
| `OAuthContext`, `CachedToken` | `flexstream_kafka_client::auth::oauth` |
| `KafkaAuthProvider`, `KafkaTarget`, `KafkaRole`, `KafkaConnection` | `flexstream_kafka_client::auth::provider` |
| `SecretResolver`, `EnvSecretResolver` | `flexstream_kafka_client::auth::provider` |

`StartupMode` is the exception: it is a *pipeline* concept and legitimately lives
in `src/config/pipeline.rs` in this crate.

### Authentication is a seam, not an implementation

`flexstream-kafka-client` ships `EnvKafkaAuthProvider` — plain SASL credentials
read from environment variables — and a registration hook:

```rust
flexstream_kafka_client::register_kafka_auth_provider(Arc::new(MyProvider));
```

Anything more elaborate (JWT/OIDC token exchange, a cloud secret manager) is
supplied by the deployment through that hook. Do **not** add a second
authentication scheme to this crate; implement `KafkaAuthProvider` and register
it at startup instead.
