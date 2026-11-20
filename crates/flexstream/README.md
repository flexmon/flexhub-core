# FlexStream

FlexStream is a stream processing application written in Rust. It consumes telemetry events from Apache Kafka, transforms and aggregates them through a configurable sequence of processing stages, and writes the results to analytical storage.

In conventional stream processing architectures, streaming events often pass through multiple intermediate systems—for example, using a distributed framework like Apache Flink to write temporary files, and then running a separate compaction batch job to create columnar files like Parquet.

FlexStream simplifies this pipeline into a **single, self-contained application**:

- Incoming messages (encoded with Avro or JSON) are decoded once into Apache Arrow columnar record batches in memory.
- Processing stages (such as windowed aggregations, field extraction, or dimensional joins) execute directly on those Arrow arrays using native Rust code.
- Flushed time windows are written directly to cloud storage as SHD4 shard files (`.shd4`, using [flex-format](../flex-format/README.md)); streamed to Google BigQuery via the gRPC Storage Write API, or published back to Kafka for downstream consumers.

---

## How Stream Processing Works

1. **In-Memory Arrow Batches:** Incoming network bytes are decoded directly into Arrow arrays. All downstream transformations—such as string normalizations, mathematical expressions, and hash grouping—operate on these in-memory arrays without allocating intermediate objects.
2. **Composable Stage Chains:** Pipelines are assembled from modular Rust stages implementing the `Stage` trait. Stages can be stateless (such as extracting fields from embedded maps or filtering rows) or stateful (such as tumbling window aggregations and stream joins).
3. **Adaptive Pacing and Checkpointing:** The engine tracks consumer lag and batch arrival rates, adjusting internal batch sizes and buffer limits automatically. State is protected by a two-tier checkpointing mechanism: a graceful shutdown handler that flushes active windows on `SIGTERM`, and periodic state snapshots saved to cloud storage.

---

## Canonical Documentation

For detailed architectural specifications and design rationale, refer to the documentation in the root `docs/` directory:

- **System Architecture:** [FlexStream Architecture](../../docs/architecture/components/flexstream.md) — Subsystem breakdown: consumer thread rings, coordinator loop, compute pools, state tracking with lock-striped hash tables, multi-sink multiplexing, and fault tolerance.
- **Developer Guide:** [FlexStream Developer Guide](../../docs/developers/flexstream-guide.md) — Pipeline configuration syntax (`pipelines/*.yaml`), descriptions of all stage types, watermark semantics, local dry-running, and debugging tips.
- **Cost Comparison:** [Flink vs. FlexStream Cost Comparison](../../docs/cost-comparisons/streaming-flink-vs-flexstream.md) — Infrastructure requirements, memory efficiency, and operational costs.
- **Deployment Blueprints:** [Cloud Deployment Blueprints](../../docs/architecture/cloud-deployment-blueprints.md) — Production Kubernetes manifests, Kafka authentication, and BigQuery credentials.

---

## Developer Workflows

### Prerequisites
- [Rust Toolchain](https://rustup.rs/) (latest stable, or $\ge$ 1.75).
- Access to a Kafka cluster (for live streaming) or sample input data for local testing.

### Build and Test
```bash
# Build the release binary
cargo build --release -p flexstream

# Run all unit and integration tests
cargo test -p flexstream

# Test a pipeline configuration without connecting to Kafka
cargo run --release -p flexstream -- --config pipelines/sample-pipeline.yaml --dry-run
```

### Docker and Cross-Compilation
> [!IMPORTANT]
> When building Docker images on an ARM machine (such as an Apple Silicon Mac) for deployment to an x86_64 / `amd64` Kubernetes cluster, always pass `--platform linux/amd64`. See the [docker-cross-compilation](../../.agents/skills/docker-cross-compilation/SKILL.md) skill.

```bash
# Build amd64 image for Kubernetes deployment
docker build --platform linux/amd64 -t flexstream:latest -f Dockerfile .
```

---

## Pipeline Configuration Example

Pipelines are declared in YAML files that define an input source, a chain of processing stages, and one or more output sinks:

```yaml
pipeline:
  name: "network-telemetry-l1"
  source:
    type: "kafka"
    topic: "raw-telemetry"
    format: "avro"
  stages:
    - type: "avro_decode"
    - type: "map_extract"
      source_column: "attributes"
    - type: "window_assign"
      interval_seconds: 60
    - type: "window_flush"
  output:
    format: "mfb"                       # mfb | gfb | h3f
    gcs_bucket: "gs://telemetry-shards/network-l1/"
    bq_sink:
      enabled: true
      project: "my-project"
      dataset: "telemetry_analytics"
      table: "network_l1"
  loopback:
    - topic_id: "normalized-telemetry"
      topic_name: "normalized-telemetry"
      env: "DEV"
```

Shards are written as SHD4 (`.shd4`): a JSON header followed by 64-byte-aligned Arrow buffers stored uncompressed without column-level compression, with nulls kept for every type. Eliminating column compression prevents decoder memory inflation and enables direct zero-copy access. Every file pattern of the streaming manifest (live, merged, late) uses the `.shd4` extension, and FlexDB, PyFlex and Globe Trotter read these files directly. See [SHD4](../../docs/architecture/formats/shd4.md).

*For complete configuration options, stage parameters, and filtering syntax, refer to the [FlexStream Developer Guide](../../docs/developers/flexstream-guide.md).*
