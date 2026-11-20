# FlexStream Developer Guide: Pipelines and Custom Streaming Stages

*A technical systems guide to authoring declarative streaming pipelines (`pipeline.yaml`), buffer tuning, and extending the FlexStream engine with custom Rust stages.*

---

## 1. Engine Lifecycle & Execution Architecture

FlexStream consumes streaming events from Apache Kafka (or simulated wire streams), applies stateful columnar transformations, and flushes immutable SHD4 shard files (`.shd4`) directly to cloud object storage.

```
Kafka Wire Bytes ──▶ ManagedConsumer ──▶ StageChainExecutor ──▶ In-Memory Window Store ──▶ Shard Writer ──▶ Cloud Storage
                         │                      │                        │
                         ▼                      ▼                        ▼
                  AutoTuner Loop         Stage 1 -> Stage N       DashMap Accumulators
```

### Key Execution Invariants
- **Declarative Pipeline Definition:** Pipelines are configured via YAML. The engine parses the stage graph at startup, instantiates the required stages, and connects execution lanes.
- **Batched Columnar Processing:** Data moves through stages as an `Arc<RecordBatch>` or mutable `StageBatch`. Stages manipulate contiguous memory arrays rather than iterating over individual event objects.
- **Stateless Restarts:** Aggregation windows align with mathematical wall-clock boundaries (e.g., 60-second epochs). In the event of a worker restart, the engine seeks back to the uncommitted window boundary and re-accumulates state in memory.

---

## 2. Declarative Pipeline Configuration (`pipeline.yaml`)

A standard pipeline configuration defines the ingestion source, the sequence of processing stages, windowing parameters, and the output sink:

```yaml
pipeline:
  name: network_interface_metrics
  version: "1.0"
  
source:
  type: kafka
  brokers: "kafka-bootstrap.telemetry.svc.cluster.local:9092"
  topic: "device-syslog-events"
  group_id: "flexstream-interface-metrics-v1"
  auto_offset_reset: "latest"
  batch_size: 10000
  poll_timeout_ms: 100

stages:
  # Stage 1: Decode Avro wire bytes into Arrow columnar arrays
  - name: decode_avro
    type: avro_decode
    schema_source: registry
    schema_url: "http://schema-registry:8081"

  # Stage 2: Extract nested JSON payload fields without string copies
  - name: unnest_metrics
    type: json_unnest
    source_column: "raw_payload"
    fields:
      - name: "interface_name"
        type: "string"
      - name: "bytes_in"
        type: "uint64"
      - name: "bytes_out"
        type: "uint64"

  # Stage 3: Compute stateful deltas across consecutive intervals per interface
  - name: compute_rate_deltas
    type: lag
    key_columns: ["device_id", "interface_name"]
    target_column: "bytes_in"
    output_column: "bytes_in_delta"

  # Stage 4: Assign records to a 60-second tumbling time window
  - name: assign_tumbling_window
    type: window_assign
    window_type: tumbling
    duration_seconds: 60
    timestamp_column: "event_timestamp"

  # Stage 5: In-memory window aggregation
  - name: aggregate_metrics
    type: aggregate
    group_by: ["device_id", "interface_name", "_window_epoch"]
    aggregations:
      - column: "bytes_in_delta"
        function: "sum"
        output_column: "total_bytes_in"
      - column: "bytes_out"
        function: "sum"
        output_column: "total_bytes_out"

output:
  format: mfb                                   # mfb | gfb | h3f
  gcs_bucket: "gs://telemetry-shards-prod/network-interfaces/"
  shard_period: 60s
```

### Shard File Format

FlexStream writes every shard as SHD4 (`.shd4`): a JSON header carrying the Arrow schema, followed by 64-byte-aligned Arrow buffers stored uncompressed without column-level compression, with validity bitmaps that keep nulls for every type. Eliminating column compression avoids decoder memory inflation, allowing zero-copy memory mapping. The `.shd4` extension is used in every file pattern the streaming manifest declares (live, merged, and late-record files). FlexDB, PyFlex, flexdb-wasm and Globe Trotter all read these files. See [SHD4](../architecture/formats/shd4.md) for the layout.

---

## 3. Extending FlexStream: Writing a Custom Stage

When built-in stages (e.g., `avro_decode`, `json_unnest`, `lag`, `enrich`) do not cover a specialized domain requirement, developers can implement custom streaming stages in Rust.

### Step 1: Implement the `StreamStage` Trait

All streaming stages implement the `StreamStage` trait:

```rust
use anyhow::Result;
use async_trait::async_trait;
use arrow::record_batch::RecordBatch;
use arrow::array::{Float32Array, BooleanArray};
use arrow::compute::filter_record_batch;

/// Custom stage that filters out records exceeding a physical latency threshold.
pub struct LatencyThresholdStage {
    threshold_ms: f32,
    latency_column: String,
}

impl LatencyThresholdStage {
    pub fn new(threshold_ms: f32, latency_column: String) -> Self {
        Self { threshold_ms, latency_column }
    }
}

#[async_trait]
impl StreamStage for LatencyThresholdStage {
    fn name(&self) -> &str {
        "latency_threshold_filter"
    }

    async fn process_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let latency_arr = batch
            .column_by_name(&self.latency_column)
            .ok_or_else(|| anyhow::anyhow!("Missing column: {}", self.latency_column))?;

        let float_values = latency_arr
            .as_any()
            .downcast_ref::<Float32Array>()
            .ok_or_else(|| anyhow::anyhow!("Column must be Float32"))?;

        // Construct a boolean filter mask using vectorized comparison
        let filter_mask: BooleanArray = (0..float_values.len())
            .map(|i| {
                if float_values.is_null(i) {
                    Some(false)
                } else {
                    Some(float_values.value(i) <= self.threshold_ms)
                }
            })
            .collect();

        // Zero-copy Arrow record batch filtration
        let filtered_batch = filter_record_batch(&batch, &filter_mask)?;
        Ok(filtered_batch)
    }
}
```

### Step 2: Register the Stage in `StageChainExecutor`

Bind the new stage into the YAML stage factory in `crates/flexstream/src/stages/factory.rs`:

```rust
pub fn create_stage(config: &StageConfig) -> Result<Box<dyn StreamStage>> {
    match config.stage_type.as_str() {
        "latency_threshold_filter" => {
            let threshold = config.get_f32("threshold_ms")?;
            let column = config.get_string("latency_column")?;
            Ok(Box::new(LatencyThresholdStage::new(threshold, column)))
        }
        // Existing engine stages...
        _ => Err(anyhow::anyhow!("Unknown stage type: {}", config.stage_type)),
    }
}
```

---

## 4. Agent Skills & Tooling Reference

When managing FlexStream pipelines via AI agents or terminal environments, use the following specialized skills:

| Skill Name | Purpose & Capabilities |
|---|---|
| **`flexstream`** | Core engine skill. Analyzes pipeline YAML files, validates stage chains, verifies Kafka partition assignments, and inspects sink buffer configurations. |
| **`flexstream-performance`** | Inspects pipeline throughput, detects backpressure bottlenecks, and optimizes thread pool allocation across Rayon and Tokio tasks. |
| **`flexstream-metrics`** | Fetches live Prometheus metrics (ingestion rates, window latency, memory watermarks) from active FlexStream pods. |
| **`env-pointer`** | Resolves Kafka bootstrap brokers, schema registry endpoints, and destination cloud storage buckets. |

---

## 5. Slash Commands & Operational Workflows

### `/flex-create-streaming-job`
Scaffolds an end-to-end declarative `pipeline.yaml` with schema validation, windowing parameters, and output bucket paths.

```bash
/flex-create-streaming-job name=device-telemetry source_topic=raw-events sink_bucket=gs://telemetry-prod format=metricflex
```

**Workflow Steps:**
1. Queries the schema registry to inspect incoming Avro fields.
2. Generates an optimized `pipeline.yaml` with recommended stage sequencing.
3. Sets up local integration tests against a mock Kafka stream.

---

### `/flex-stream-parameterize-job`
Evaluates live stream velocity and automatically parameterizes consumer batch sizes, prefetch buffers, and commit intervals.

```bash
/flex-stream-parameterize-job pipeline=device-telemetry target_latency_ms=500
```

---

### `/flex-stream-deploy`
Builds, verifies, and deploys a FlexStream pipeline to Kubernetes with proper cgroup resource limits and Prometheus annotations.

```bash
/flex-stream-deploy config=./pipelines/device-telemetry.yaml namespace=flexhub replicas=1
```

---

### `/flex-create-dashboard` & `/flex-update-dashboards`
Generates or updates operational monitoring dashboards based on the metrics emitted by active FlexStream pipelines.

```bash
/flex-create-dashboard pipeline=device-telemetry provider=grafana
```

---

## 6. Realistic Agent Prompts for Streaming Pipelines

### Prompt 1: Scaffolding a New Streaming Job via Agent
> *"Agent: We need a new FlexStream streaming pipeline called `cdn_edge_latency`. Ingest from Kafka topic `cdn-access-logs` (broker: `kafka.telemetry:9092`). Decode the Avro payload, unnest `pop_id` and `response_time_ms`, assign to 60-second tumbling windows, calculate `avg_response_time` and `p99_response_time` grouped by `pop_id`, and emit MetricFlex shards to `gs://telemetry-prod/cdn-metrics/`. Use `/flex-create-streaming-job` to scaffold the pipeline, validate the YAML syntax, and generate a local test harness with a mock Kafka generator."*

### Prompt 2: Extending FlexStream with a Custom Stage via Agent
> *"Agent: Extend FlexStream with a new streaming stage named `moving_zscore_detector`. It should accept a target float column (e.g. `latency_ms`), track a 10-batch sliding window per `entity_id` in a lock-free `DashMap`, compute the z-score against historical mean and standard deviation, and append a boolean column `is_outlier`. Implement the `StreamStage` trait using zero-copy Arrow arrays, register the stage in `factory.rs`, and update our `pipeline.yaml` to include it after the unnest stage."*

### Prompt 3: Parameterizing and Deploying a Production Pipeline via Agent
> *"Agent: Our `network_interface_metrics` pipeline is experiencing backpressure under peak 80K msg/sec traffic. Run `/flex-stream-parameterize-job` with `target_latency_ms=300` to calculate optimal prefetch queue limits and batch sizes. Then use `/flex-stream-deploy` to update the Kubernetes Deployment in namespace `flexhub` with memory limit `4Gi` and cpu limit `2000m`, and verify that Prometheus metrics report zero dropped windows."*
