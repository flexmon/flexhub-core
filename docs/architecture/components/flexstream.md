# FlexStream Technical Architecture

FlexStream is a single-binary, native Rust stream processing engine engineered for continuous, high-velocity telemetry ingestion, transformation, stateful aggregation, and multi-sink dispatch. It operates as a deterministic, coordinatorless processing node that decodes partitioned event streams directly into memory-aligned Apache Arrow record batches, processes them through a composable chain of vectorized operators, and multiplexes output records across $1..N$ heterogeneous sinks—including open columnar formats on cloud storage or local filesystems, Google BigQuery via the gRPC Storage Write API, and message bus loopbacks for continuous pipeline chaining.

---

## 1. System Overview & Execution Model

### 1.1 Form and Function
FlexStream processes continuous streams of structured telemetry (such as network flow records, IoT sensor readings, and vehicle position coordinates) emitted by partitioned distributed logs like Apache Kafka or Redpanda. The engine executes within a self-contained runtime environment, combining network stream ingestion, schema normalization, stateful time-series calculations, windowed rollups, and multi-sink persistence into a unified process.

Unlike distributed stream processors that separate coordinator nodes, worker task managers, and external state databases into separate network tiers, FlexStream encapsulates the entire stream processing lifecycle within a single binary. It relies on deterministic partition assignment, lock-free shared in-memory state, and a flexible **multi-sink output architecture** capable of fanning out processed records to $1..N$ destinations simultaneously:

1. **FlexFormat in Cloud Object Storage & Filesystems:** Commits write-once, immutable columnar SHD4 shards (`.shd4`) directly to Google Cloud Storage (GCS), AWS S3, Cloudflare R2, or local NVMe filesystems.
2. **Google BigQuery via the Storage Write API:** Streams high-throughput Arrow batches directly into BigQuery tables via gRPC `append_rows`, utilizing connection pooling, automatic partitioning, and dictionary-derived clustering.
3. **Kafka Loopback for Continuous Job Chaining:** Publishes normalized or aggregated records back onto dedicated Kafka/Redpanda topics, establishing continuous, decoupled, near real-time pipeline chains (e.g., L1 Normalization $\to$ Loopback Topic $\to$ L2 Windowed Aggregation).

```
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│                                       FlexStream Node                                       │
│                                                                                             │
│  ┌──────────────────────┐         Arc<StageContext>                                         │
│  │   ManagedConsumer    │         ┌──────────────────────────────────────────────────────┐  │
│  │  (librdkafka engine) │         │  - Arrow & Avro Target Schemas                       │  │
│  │  Kafka -> KafkaBatch │         │  - LoopbackMap (ManagedProducer instances)           │  │
│  └──────────┬───────────┘         │  - Per-LAG Entity State Maps (DashMap)               │  │
│             │                     │  - In-Memory Lookup Tables (Dimension Enriched)      │  │
│             ▼                     │  - MergeCollector & BqWindowCollector Handles        │  │
│  ┌──────────────────────┐         │  - AutoTuner & Backpressure Watermark Controller     │  │
│  │      AutoTuner       │         └──────────────────────────────────────────────────────┘  │
│  │  (Dynamic batching & │                                                                   │
│  │   pacing calibration)│                                                                   │
│  └──────────┬───────────┘                                                                   │
│             │                                                                               │
│             ▼                                                                               │
│  ┌──────────────────────────────────────────────────────────────────────────────────────┐   │
│  │                            StageChainExecutor Pipeline                               │   │
│  │                                                                                      │   │
│  │  ┌─────────────────────────┐            ┌─────────────────────────────────────────┐  │   │
│  │  │  Normalization Stages   │            │     Stateful Aggregation Stages         │  │   │
│  │  │ - Schema Flattening     │            │ - Tumbling / Hopping Window Assigners   │  │   │
│  │  │ - Cumulative Deltas     │ ─────────▶ │ - In-Memory Keyed State (DashMap)       │  │   │
│  │  │ - Dimension JOINs       │            │ - Cache-Aligned Accumulators            │  │   │
│  │  │ - Dictionary Interning  │            │ - Multi-Table Routing (json_unnest)     │  │   │
│  │  └──────────┬──────────────┘            └────────────────────┬────────────────────┘  │   │
│  └─────────────┼────────────────────────────────────────────────┼───────────────────────┘   │
│                │                                                │                           │
│                ▼                                                ▼                           │
│  ┌──────────────────────────────────────────────────────────────────────────────────────┐   │
│  │                      Multi-Sink Subsystem (1..N Fan-Out)                             │   │
│  │                                                                                      │   │
│  │    ┌────────────────────────┐  ┌────────────────────────┐  ┌──────────────────────┐  │   │
│  │    │     FlexFormatSink     │  │         BqSink         │  │      KafkaSink       │  │   │
│  │    │  (GCS / S3 / NVMe)     │  │ (Storage Write API)    │  │  (Message Loopback)  │  │   │
│  │    └───────────┬────────────┘  └───────────┬────────────┘  └──────────┬───────────┘  │   │
│  └────────────────┼───────────────────────────┼──────────────────────────┼──────────────┘   │
│                   │                           │                          │                  │
│                   ▼                           ▼                          ▼                  │
│          [Cloud / Local Shards]      [Google BigQuery]         [Streaming Bus Loopback]     │
│          (.h3f, .gfb, .mfb, .dgf)    (Analytics Data Lakehouse)(Downstream L2 Pipelines)    │
└─────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 1.2 Architectural Invariants
The engine enforces four structural invariants across all execution paths:

1. **Deterministic Event Time Processing:** All window assignments, state watermarks, and shard boundaries are derived strictly from record event timestamps (`_epoch` or designated timestamp fields), never wall-clock processing time. Late-arriving data outside defined watermarks is handled through explicit, deterministic retention windows.
2. **Single-Hop Memory Materialization:** Ingress payloads (Avro, JSON, or Protobuf) are decoded exactly once upon network receipt into 64-byte aligned, contiguous Apache Arrow columnar buffers (`RecordBatch`). Downstream operators evaluate directly over these columnar memory slabs without intermediate row-object reconstruction.
3. **Partition Isolation with Lock-Free Sharing:** Stream partitions are consumed across dedicated Tokio worker tasks. Stateful operations that must span partitions (such as global entity counter tracking or dimension joins) interact through concurrently partitioned, lock-striped hash tables (`DashMap`) and atomic pointer swaps (`ArcSwap`), avoiding global mutex lock contention.
4. **Zero-Copy Multi-Sink Multiplexing:** Processed batches (`StageBatch`) are fanned out across $1..N$ configured sinks by immutable reference (`&StageBatch`). Multiple heterogeneous sinks (cloud shards, BigQuery, Kafka loopback) consume the same underlying physical Arrow memory buffers simultaneously without buffer cloning.

---

## 2. Technical Architecture & Internal Subsystems

FlexStream's internal architecture comprises five cooperating subsystems coordinated by an asynchronous runtime:

```
┌──────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                 FlexStream Subsystem Topology                                    │
│                                                                                                  │
│  ┌─────────────────────────┐         ┌────────────────────────┐        ┌──────────────────────┐  │
│  │     Ingestion Ring      │         │   Asynchronous Core    │        │  Vectorized Workers  │  │
│  │   (librdkafka / C FFI)  │ ──────▶ │ (Tokio Runtime Loop)   │ ─────▶ │ (Rayon Worker Pool)  │  │
│  │ Multi-Partition Buffers │         │ select! Event Handling │        │ Arrow Compute Kernels│  │
│  └─────────────────────────┘         └───────────┬────────────┘        └──────────────────────┘  │
│                                                  │                                               │
│                                      ┌───────────┴────────────┐                                  │
│                                      ▼                        ▼                                  │
│                        ┌───────────────────────────┐ ┌──────────────────────────┐                │
│                        │   State Storage Engine    │ │   Multi-Sink Subsystem   │                │
│                        │ - Lock-Striped DashMap    │ │ - FlexFormatSink (GCS/FS)│                │
│                        │ - ArcSwap Lookup Tables   │ │ - BqSink (Storage API)   │                │
│                        │ - Two-Tier Checkpointer   │ │ - KafkaSink (Loopback)   │                │
│                        └───────────────────────────┘ └──────────────────────────┘                │
└──────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Ingestion Ring (librdkafka C FFI)
The ingestion layer coordinates multi-topic and multi-partition consumption via `ManagedConsumer`, which wraps the high-performance C library `librdkafka` using Rust's `rdkafka` interface.
- **Buffer Pre-allocation:** Message payloads are polled in calibrated batches directly into pre-allocated memory slabs, bypassing per-message heap allocation.
- **Offset Management:** Partition offsets are held in memory during stage processing and only committed synchronously during two-tier checkpoint boundaries or upon explicit shard finalization.
- **Multi-Source Union:** When `union_enabled: true` is configured, multiple heterogeneous input topics are multiplexed into a unified event stream. Column schemas are unified across inputs into a superset schema, inserting null values for attributes unique to specific source streams.

### 2.2 Asynchronous Core & Worker Pool Topology
FlexStream separates network I/O orchestration from CPU-bound data transformation by combining a **Tokio asynchronous runtime** with a dedicated **Rayon compute pool**:
- **Tokio Coordinator Loop:** Manages network polling, timers, signal handling (`SIGTERM`), and sink upload multiplexing. It orchestrates partition streams using `tokio::select!` branches to prevent blocked network calls from impeding active pipeline progress.
- **Rayon Worker Pool:** CPU-intensive transformations—such as Avro/JSON decoding, type casting, mathematical expressions, format-preserving encryption (FF3-1), and windowed aggregations—are dispatched to a thread pool sized to available physical CPU cores. Evaluation tasks operate across slices of Arrow arrays using SIMD vector instructions (AVX-512 or ARM NEON).

### 2.3 State Storage Engine
Rather than hosting an external disk-backed database or embedded LSM-tree, FlexStream manages state entirely within process memory:
- **Lock-Striped Entity Tracking:** Stateful stages (such as `LagStage` for computing counter deltas) track per-entity state within an `Arc<DashMap<String, LagEntry>>`. `DashMap` divides the key space across multiple independent read-write lock shards (typically 64 shards), enabling parallel worker threads to read and update entity counters concurrently without contention.
- **Dimension Table Lookup:** Static or slowly-changing dimension datasets are held in memory within an immutable `LookupTable`. Updates are pulled asynchronously from cloud storage and swapped into production atomically using `ArcSwap`, ensuring active streaming workers experience zero lock contention and non-blocking reads during table refreshes.
- **Memory TTL Eviction:** State entries are timestamped with their last observation epoch. A background sweep task evaluates `shared_state_ttl_secs` against the minimum pipeline watermark, safely evicting inactive entities without risking incorrect delta calculations on live streams.

---

## 3. Execution Lifecycle & Data Flow

Data progresses through FlexStream via a strictly ordered, pipelined lifecycle:

```
[Kafka Wire Payload]
        │
        ▼ (Stage 0: Decoder)
[Arrow RecordBatch (64-byte aligned)]
        │
        ▼ (Wrap)
[StageBatch { table_name: Option<String>, batch: RecordBatch, epoch: i64 }]
        │
        ▼
┌────────────────────────────────────────────────────────┐
│               StageChainExecutor Loop                  │
│                                                        │
│   input_batches = vec![initial_batch]                  │
│   for stage in &self.stages {                          │
│       let mut next_batches = Vec::new();               │
│       for batch in input_batches {                     │
│           let out = stage.process(batch, ctx).await?;  │
│           next_batches.extend(out);                    │
│       }                                                │
│       input_batches = next_batches;                    │
│   }                                                    │
└──────────────────────────┬─────────────────────────────┘
                           │
             ┌─────────────┴─────────────┐
             ▼                           ▼
[Single-Table Route]             [Multi-Table Routing]
(table_name == None)             (table_name == Some("sub_table"))
             │                           │
             └─────────────┬─────────────┘
                           │
                           ▼
          ┌──────────────────────────────────┐
          │     SinkFactory Multiplexing     │
          │     for sink in &sinks {         │
          │         sink.write(&batch).await;│
          │     }                            │
          └────────────────┬─────────────────┘
                           │
         ┌─────────────────┼─────────────────┐
         ▼                 ▼                 ▼
  [FlexFormatSink]      [BqSink]        [KafkaSink]
  (GCS / S3 / NVMe)  (Storage API)   (Loopback Chaining)
```

### 3.1 Step-by-Step Data Flow

1. **Ingress Polling & Decoding:**
   `ManagedConsumer` retrieves a raw byte batch from Kafka. The configured decoder (`AvroDecoder`, `JsonDecoder`, or `ProtobufDecoder`) deserializes the payload into an Apache Arrow `RecordBatch`. High-cardinality categorical strings are interned directly into 32-bit unsigned dictionary integers (`dict_string32`), reducing memory footprint.
2. **StageBatch Envelope Construction:**
   The `RecordBatch` is packaged into a `StageBatch`:
   ```rust
   pub struct StageBatch {
       pub table_name: Option<String>,
       pub batch: RecordBatch,
       pub epoch: i64,
   }
   ```
   `table_name` designates the target logical table (defaulting to `None` for the primary stream), and `epoch` captures the aligned batch timestamp.
3. **Sequential Stage Chain Execution:**
   The `StageChainExecutor` threads the batch sequentially through each configured operator in `pipeline.yaml`:
   - **Filter & Derivation Stages:** Compute derived columns, apply boolean predicates, and cast field types.
   - **Lag & Counter Delta Stages:** Extracts monotonically increasing counter values, retrieves prior values from `ctx.lag_states`, and computes instantaneous deltas while handling counter resets:
     $$\Delta \text{value} = \begin{cases} \text{counter}_t - \text{counter}_{t-1} & \text{if } \text{counter}_t \ge \text{counter}_{t-1} \\ \text{counter}_t & \text{if counter reset detected} \end{cases}$$
   - **Dimension Join Stages:** Enriches streaming rows with metadata from `ctx.lookup_tables` in $O(1)$ memory time.
   - **Fan-Out Stages (`json_unnest`):** Normalizes nested arrays into multiple distinct `StageBatch` objects, each assigned a specific `table_name`. Downstream stages filter execution based on matching table identifiers.
4. **Window Assignment & Accumulation:**
   In Level 2 (L2) aggregation pipelines, batches enter `AggregateStage`. Rows are assigned to discrete time windows (tumbling or hopping). Accumulator cells (Sum, Count, Min, Max, Average, First, Last) update within cache-line aligned struct arrays indexed by a compound 64-bit key:
   $$\text{Key} = [\text{WindowID}: 32\text{-bit} \;|\; \text{EntityKeyHash}: 32\text{-bit}]$$
5. **Multi-Sink Multiplexing:**
   Batches exiting the stage chain (or emitted upon window closure) pass to the active sink vector (`Vec<Box<dyn Sink>>`). Each configured sink receives an immutable borrow (`&StageBatch`), writing concurrently to its designated destination.

---

## 4. Multi-Sink Subsystem & Output Multiplexing ($1..N$ Sinks)

FlexStream treats output persistence not as a single hardcoded destination, but as a modular, high-throughput multi-sink subsystem. A single pipeline can stream simultaneously to $1..N$ distinct destinations, serving different operational latency and query requirements without data duplication.

### 4.1 Multiplexing Architecture & The `Sink` Trait
All sinks implement the asynchronous `Sink` trait:

```rust
use anyhow::Result;
use async_trait::async_trait;
use crate::engine::stage::StageBatch;

#[async_trait]
pub trait Sink: Send + Sync {
    /// Write the batch to the sink. The batch is borrowed, supporting zero-copy multiplexing.
    async fn write(&self, batch: &StageBatch, partition: i32) -> Result<()>;
    
    /// Flush any pending state or buffered records.
    async fn flush(&self) -> Result<()>;
}
```

The `SinkFactory::build_sinks` method instantiates and binds the active sinks at pipeline startup:
- **Zero-Copy Borrowing:** Because `write()` takes an immutable reference `&StageBatch`, the underlying 64-byte aligned Apache Arrow record batch is read simultaneously by all active sinks without cloning memory buffers.
- **Independent Execution:** Each sink manages its own connection pooling, internal buffering, retry policies, and network pacing. A temporary delay in one sink does not stall or corrupt data delivery to parallel sinks.

---

### 4.2 Sink 1: FlexFormat Columnar Shards (Cloud Storage & Filesystem)

The `FlexFormatSink` commits write-once, immutable columnar shards directly to cloud object storage or local filesystems, providing immediate, zero-copy query access for FlexDB, PyFlex, and WebGPU visualizers:

- **Supported Storage Targets:**
  - **Google Cloud Storage (GCS):** Streaming upload via `GcsWriter` with resilient multipart commits.
  - **Amazon S3 / Cloudflare R2:** Compatible S3 object store streaming with byte-range addressability.
  - **Local POSIX / NVMe Filesystems:** Direct local file persistence for edge deployments and local development.
- **Supported Format Family (`output.format`):**
  - `H3Flex` (`h3f`): Hexagonal discrete global grids with sorted 64-bit cell indices.
  - `GeoFlex` (`gfb`): High-frequency moving entity trajectories with coordinate delta packing ($dX, dY$).
  - `MetricFlex` (`mfb`): Dense scalar time-series with SIMD-aligned float arrays.

  Any other value fails pipeline startup. DGFlex (`dgf`) is not a FlexStream output format, and LogFlex (`logflex-streaming`) shards are written by [FlexLog](flexlog-rca.md).
- **Shard Format:** Every shard is written as SHD4 (`.shd4`): a JSON header with the Arrow schema, followed by 64-byte-aligned Arrow buffers stored uncompressed without column-level compression (preventing decoder memory inflation and enabling true zero-copy memory mapping), with validity bitmaps that keep nulls for every type. The `.shd4` extension appears in every file pattern of the streaming manifest (live, merged, late). See [SHD4](../formats/shd4.md).
- **In-Process Multi-Partition Consolidation (`MergeCollector`):**
  When `merge_partitions: true` is configured, parallel Kafka partition tasks route batches to an internal `mpsc` channel. A dedicated merge task consolidates all partition outputs covering the same epoch window into a single unified shard file, attaching a `_partition` metadata column for lineage tracking.
- **Self-Describing Manifest Updates:**
  Upon committing a shard file, the sink updates `{table}.manifest.json` with the new epoch window timestamp and file metadata, enabling downstream analytical engines to discover and query new shards in $O(1)$ time without directory listings.

---

### 4.3 Sink 2: High-Throughput Google BigQuery (Storage Write API)

The `BqSink` provides direct, ultra-high-throughput streaming ingestion into Google Cloud BigQuery, making live telemetry immediately queryable in enterprise data lakehouses:

- **BigQuery Storage Write API Integration:**
  Unlike legacy REST streaming inserts that impose strict per-request row quotas and high HTTP overhead, FlexStream streams directly via the gRPC **Storage Write API** (`append_rows`). Arrow record batches are converted in memory directly to protocol buffer wire-format rows (`ProtoRows`), saturating network bandwidth with minimal CPU translation.
- **Authentication via Workload Identity:**
  On Google Kubernetes Engine (GKE), `BqWriterPool` authenticates seamlessly using ambient GKE Workload Identity tokens, eliminating static service account keys and credential rotation risks.
- **Write Modes & Delivery Semantics:**
  - `default`: At-least-once streaming mode with maximum ingestion throughput.
  - `committed`: Exactly-once delivery using committed streams for strict financial or audit pipelines.
- **Dual Flush Strategies:**
  - `per_batch`: Flushes records immediately as each Arrow batch is processed. Standard for Level 1 (ODS) pipelines requiring sub-second BigQuery availability.
  - `on_window_flush`: Synchronized with window closure in Level 2 (L2) aggregation pipelines via `BqWindowCollector`. Window rollup batches are committed to BigQuery at the precise moment of window finalization, preventing partial or intermediate aggregates from polluting the warehouse.
- **Automatic Partitioning & Clustering:**
  - **Time Partitioning:** Configures native BigQuery time partitioning on a designated timestamp field (`partition_field`, e.g., event watermark or window bucket timestamp) with configurable expiration (`partition_expiration_ms`).
  - **Clustering:** Automatically derives up to 4 BigQuery clustering columns from high-cardinality categorical dimensions (`dict_string32`, enum, or string columns), maximizing query pruning performance in BigQuery SQL queries.
- **Multi-Table Unnest Routing:**
  For fan-out pipelines (e.g., `json_unnest`), `BqSink` maps named sub-batches to distinct BigQuery target tables via `tables: { sub_table_name: bq_table_name }`, each serviced by an independent write stream.

---

### 4.4 Sink 3: Streaming Message Bus Loopback (Continuous Pipeline Chaining)

The `KafkaSink` produces normalized, enriched, or aggregated records back onto dedicated streaming message bus topics (Kafka or Redpanda), establishing continuous, near real-time pipeline "chaining":

- **Decoupled Multi-Tier Processing:**
  A foundational architectural pattern in FlexHub is the separation of Level 1 (ODS) normalization and Level 2 (Analytical) windowed aggregation:
  ```
  [Raw Device Telemetry]
            │
            ▼
  [FlexStream L1 Pipeline] ──(FlexFormatSink)──▶ [Cloud Storage: L1 Shards]
            │
            ▼ (KafkaSink Loopback)
  [Normalized Bus Topic: "telemetry.normalized.l1"]
            │
            ▼
  [FlexStream L2 Pipeline] ──(BqSink)──────────▶ [Google BigQuery: Rollup Tables]
            │
            ├────────────────(FlexFormatSink)──▶ [Cloud Storage: L2 Analytical Shards]
            │
            ▼ (KafkaSink Loopback)
  [High-Priority Alerts Topic: "telemetry.alerts"] ──▶ [Real-time Pager / ML Service]
  ```
- **Predicate-Based Bus Routing:**
  Each loopback sink can define a boolean filter predicate (`filter: "total_octets > 100000000"`, `filter: "is_burst_err = true"`). Only records matching the predicate are serialized and published, allowing loopbacks to act as real-time anomaly routers.
- **Schema Registry & Key Governance:**
  - **Avro Serialization:** Integrates with Confluent/Apicurio Schema Registries (`avro_schema_path`), validating and serializing emitted messages against strict enterprise schemas.
  - **Partition Keying:** Supports explicit message key designation (`key_column`), ensuring downstream consumers receive partition-aligned entity streams.
  - **Timestamp Unit Translation:** Automatically converts Arrow 64-bit integer timestamps to Avro `timestamp-millis` during serialization without modifying the in-memory batch.

---

## 5. Configuration & API Contracts

### 5.1 Declarative Multi-Sink Specification (`pipeline.yaml`)
A FlexStream pipeline demonstrates its multi-sink capabilities by configuring all three sink destinations within a single declarative YAML file:

```yaml
name: "network-telemetry-pipeline"
version: 2

source:
  topic: "telemetry.raw.ipfix"
  bootstrap_servers: "redpanda-cluster:9092"
  group_id: "flexstream-net-proc"
  format: "avro"
  schema_registry: "http://schema-registry:8081"

stages:
  - type: "filter"
    expression: "bytes_transmitted > 0"

  - type: "lag"
    entity_key: "device_interface_id"
    timestamp_column: "event_timestamp"
    columns:
      - name: "cumulative_octets"
        output_delta_name: "delta_octets"
      - name: "cumulative_packets"
        output_delta_name: "delta_packets"

  - type: "join"
    table: "interfaces_metadata"
    lookup_source: "gs://telemetry-reference/dim_interfaces.parquet"
    on: "device_interface_id"
    fields: ["router_hostname", "site_code", "bandwidth_capacity"]
    refresh_interval_secs: 3600

  - type: "window_aggregate"
    window_type: "tumbling"
    interval_seconds: 60
    time_column: "event_timestamp"
    group_by: ["site_code", "router_hostname"]
    aggregations:
      - column: "delta_octets"
        op: "sum"
        output_name: "total_octets"
      - column: "delta_packets"
        op: "sum"
        output_name: "total_packets"

# ─── SINK 1: FlexFormat Columnar Shards on Cloud Storage ───
output:
  format: "mfb"
  gcs_bucket: "gs://telemetry-analytics/"
  base_name: "metrics/network-utilization"
  shard_period: "60s"
  epoch_interval: "10s"
  compress: "gzip"
  merge_partitions: true

  # ─── SINK 2: Google BigQuery via Storage Write API ───
  bq_sink:
    enabled: true
    project: "enterprise-telemetry-prod"
    dataset: "network_analytics"
    table: "router_utilization_1m"
    write_mode: "default"
    flush_strategy: "on_window_flush"
    batch_size: 5000
    auto_create_table: true
    partition_field: "window_end_ts"
    clustering_columns: ["site_code", "router_hostname"]
    include_create_tstamp: true

# ─── SINK 3: Kafka Loopback for Continuous Job Chaining ───
loopback:
  - env: "prod"
    topic_id: "telemetry.normalized.l2"
    topic_name: "telemetry.normalized.l2"
    format: "avro"
    avro_schema_path: "/etc/schemas/network_l2_summary.avsc"
    filter: "total_octets > 100000000"
    key_column: "site_code"
    compression: "lz4"

checkpoint:
  interval_secs: 60
  storage_path: "gs://telemetry-analytics/checkpoints/network-telemetry-pipeline/"
```

### 5.2 The Composable `Stage` Trait
All processing operators in FlexStream implement the asynchronous `Stage` trait:

```rust
use anyhow::Result;
use async_trait::async_trait;

#[async_trait]
pub trait Stage: Send + Sync {
    /// Process a single input batch and produce zero or more output batches.
    async fn process(
        &self,
        input: StageBatch,
        ctx: &StageContext,
    ) -> Result<Vec<StageBatch>>;

    /// Human-readable name for logging, tracing, and Prometheus metrics.
    fn name(&self) -> &str;

    /// Optional initialization (e.g., loading remote dimension tables).
    /// Executed once prior to stream ingestion.
    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        Ok(())
    }

    /// Evict state entries that fall behind the minimum pipeline watermark.
    /// Called periodically by the executor using the minimum observed event epoch.
    fn evict_state(&self, _flushed_epoch: i64) {}
}
```

### 5.3 Error Handling Policies
Operators evaluate runtime errors according to an explicit `ErrorPolicy`:
- `Drop`: Log a warning, increment the `flexstream_dropped_records_total` counter, and discard the malformed record.
- `Fail`: Halt pipeline execution immediately and trigger container restart (used for unrecoverable schema corruptions).
- `DeadLetter`: Divert invalid records along with their error context to a designated Dead-Letter Queue (DLQ) topic without stalling the primary pipeline.

### 5.4 Dynamic Custom Stage Registration
Organizations can extend FlexStream with domain-specific transformations without modifying engine internals. Custom stage factories are registered prior to pipeline initialization:

```rust
pub type StageFactoryFn = Box<
    dyn Fn(&serde_json::Value, &StageContext) -> Result<Arc<dyn Stage>> + Send + Sync,
>;

pub fn register_stage_factory(stage_type: &str, factory: StageFactoryFn);
```

When `deserialize_stages` parses an unknown stage type in `pipeline.yaml`, it matches against the registered factory map, constructing user-defined stages natively.

---

## 6. Persistence, State Checkpointing & Fault Tolerance

Streaming pipelines running in dynamic cloud topologies must withstand node evictions, rolling updates, and network partitions without data corruption or multi-minute restart latencies.

### 6.1 Two-Tier State Checkpointing
FlexStream replaces heavy, distributed snapshotting algorithms with an ultra-lean **two-tier checkpointing architecture**:

```
                  ┌──────────────────────────────────────────────┐
                  │            Tokio Coordinator Loop            │
                  │  tokio::select! {                            │
                  │    batch = consumer.poll()    => { process } │
                  │    _     = sigterm.recv()     => { snapshot }│◄── Tier 1: Graceful SIGTERM
                  │    _     = ckpt_timer.tick()  => { snapshot }│◄── Tier 2: 60s Periodic Boundary
                  │  }                                           │
                  └──────────────────────────────────────────────┘
```

1. **Tier 1: Graceful Shutdown (`SIGTERM`):**
   When Kubernetes issues a termination signal (during rolling updates or node drains), FlexStream traps `SIGTERM`, pauses consumer polling, drains in-flight batches through the stage chain, and commits a consistent snapshot of active `DashMap` LAG counter states and exact Kafka partition offsets to cloud storage (`gs://.../snapshots/{pipeline}/sigterm/`). The snapshot payload is an optimized ~3.6 MB JSON document.
2. **Tier 2: Periodic Boundary Snapshot (Every 60s):**
   To guard against sudden node panics or physical hardware failures, an asynchronous timer writes a boundary snapshot every 60 seconds, maintaining a rolling 5-epoch history.
3. **Sub-Second Recovery (~170ms):**
   Upon container boot, the recovery manager checks for a valid `sigterm` snapshot first, falling back to the newest `boundary` snapshot if unavailable. Restoring tens of thousands of active entity counter states completes in **~170 milliseconds**. The Kafka consumer seeks directly to the recorded partition offsets, replays the minimal residual gap (< 60s), and resumes processing with completely intact counter deltas.
4. **Deterministic Shard Sinks:**
   Completed shards are committed to object storage with deterministic, epoch-aligned names (`pipeline-w{window_start}.shd4`). Any duplicate replay of an already processed time interval results in an $O(1)$ idempotent overwrite of identical binary data, ensuring exactly-once analytical results downstream.

### 6.2 The Autonomous AutoTuner Control Loop
FlexStream embeds a real-time feedback controller that dynamically balances CPU utilization, memory pressure, and I/O pacing without manual configuration:

```
┌────────────────────────────────────────────────────────────────────────┐
│                        AutoTuner Control Loop                          │
│                                                                        │
│   [Kafka Ingress Rate] ──┐                                             │
│   [Memory Cgroup Stats] ─┼──▶ [Observation Window]                     │
│   [Worker CPU Paging]   ─┤     (30-second sliding metrics)             │
│   [Shard Flush Latency] ─┘               │                             │
│                                          ▼                             │
│                          [Evaluation & Threshold Engine]               │
│                                          │                             │
│         ┌────────────────┬───────────────┴───────────────┬───────────┐ │
│         ▼                ▼                               ▼           ▼ │
│   Batch Size       Worker Threads                High Watermark   Pacing│
│   (1K -> 50K)      (Scale 1 to N)                (Backpressure)   (Yield)│
└────────────────────────────────────────────────────────────────────────┘
```

- **Batch Size Calibration:** Dynamically adjusts the consumer fetch size between 1,000 and 50,000 records based on message arrival velocity, optimizing CPU L1/L2 cache locality.
- **Worker Thread Scaling:** Scales active Rayon worker threads based on channel queue depth and physical CPU core saturation.
- **Memory Backpressure Regulation:** Directly inspects Linux cgroup memory quotas (`memory.current` vs. `memory.max`). If memory consumption exceeds 75%, it triggers proactive shard flushes; if usage exceeds 88%, it signals consumer backpressure to temporarily pause Kafka polling, preventing Out-Of-Memory (`OOMKilled`) container termination.
- **Tuning Persistence:** Calibrated profiles are persisted to `tuning_bucket` upon graceful exit, allowing newly provisioned replicas to initialize immediately at optimal throughput parameters.
