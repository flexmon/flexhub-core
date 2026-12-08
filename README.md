<p align="center">
  <img src="docs/assets/flexhub-banner.png" alt="FlexHub — The Real-Time Big Data Ecosystem" width="800" />
</p>

<p align="center">
  <strong>Time Series Big Data Engineering Ecosystem</strong>
</p>

<p align="center">
  <a href="https://github.com/rust-lang/rust"><img alt="Rust 1.75+" src="https://img.shields.io/badge/rust-1.75%2B-orange.svg" /></a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" /></a>
  <img alt="Compute Reduction: 94%" src="https://img.shields.io/badge/compute%20reduction-94%25-brightgreen" />
  <img alt="Storage Reduction: 14-73x" src="https://img.shields.io/badge/storage%20reduction-14%E2%80%9373%C3%97-brightgreen" />
  <img alt="Architecture: Zero-Copy Arrow" src="https://img.shields.io/badge/architecture-zero--copy%20Arrow-blueviolet" />
</p>

---

## What is FlexHub?

**FlexHub** is an open-source, high-performance streaming and analytical data platform purpose-built for massive time-series telemetry (IoT sensor meshes, cellular networks, connected vehicle fleets, and high-frequency event logs).

Traditional telemetry stacks stitch together a fragile patchwork of technologies: Kafka brokers, JVM streaming clusters (Flink/Spark), intermediate staging databases, columnar lakehouses (Parquet/Iceberg), and external query engines (BigQuery/Trino). Each boundary crossing burns CPU cycles on serialization, memory copying, and cluster coordination.

FlexHub eliminates this entire multi-tiered sprawl with a vertically integrated, zero-copy architecture that streams, persists, queries, and visualizes billions of events directly over commodity cloud object storage.

---

## Why FlexHub?

| Capability | Traditional Big Data Stack (Flink / Spark / Warehouses) | The FlexHub Advantage |
|---|---|---|
| **Compute Footprint** | 48 CPU cores, 48 GB RAM across 4 cluster nodes | **2–3 CPU cores, 4 GB RAM** in 1 standalone container (~94% reduction) |
| **Cluster Complexity** | Master nodes (JobManagers), ZooKeeper/Raft coordinators, partition rebalancing | **Coordinatorless execution**; self-contained pods reading shared object storage |
| **Pipeline Authoring** | Thousands of lines of imperative Java/Scala code, Maven builds, JAR deployments | **Compose YAML, Not Code** (`pipeline.yaml`); AI-agent native, deployed in hours |
| **Memory Architecture** | 7+ format transcodings (JSON &rarr; JVM Objects &rarr; Parquet &rarr; DB Pages &rarr; JDBC &rarr; Python) | **Zero-Copy Arrow Everywhere**; contiguous 64-byte aligned memory from ingress to GPU |
| **Storage Efficiency** | Duplicates static spatial polygons on every row (14x–73x bloat in GeoParquet) | **Geometry Once, Values Many**; resolves topology via $O(1)$ array offsets |
| **Client Serving** | Server-side rendering, slow REST middleware, expensive Redis caches | **Direct-to-VRAM WebGPU DMA** (sub-10ms load, 60 FPS) & instant Python Polars (`PyCapsule`) |

---

## The Ecosystem at a Glance

FlexHub is organized into modular, purpose-built Rust crates:

- [**`flexstream`**](crates/flexstream): Native Rust streaming engine. Ingests Kafka/Redpanda streams directly into 64-byte aligned Arrow slabs, computes counter deltas and window rollups in-memory, and flushes immutable shards to cloud storage.
- [**`flex-format`**](crates/flex-format): Open binary format suite (`H3Flex`, `GeoFlex`, `MetricFlex`, `DGFlex`, `LogFlex`) optimized for direct virtual memory mapping (`mmap(2)`).
- [**`flexdb`**](crates/flexdb): Coordinatorless analytical SQL engine built on Apache DataFusion. Queries binary shards directly in S3/GCS with $O(1)$ manifest pruning and zero deserialization.
- [**`pyflex`**](crates/pyflex): Zero-copy Python SDK. Passes Arrow memory pointers directly across the C FFI barrier into Polars and NumPy via `PyCapsule` with zero memory duplication.

---

## ⚡ Try It Locally in 60 Seconds

Run the Skywatch demo on your laptop — 24,838 acoustic sensors tracking cruise missiles and attack drones across a nation-wide airspace, using FlexStream, FlexDB, pyFlex, and Globe Trotter, in ~1.4 GB of RAM:

```bash
# Clone the repository
git clone https://github.com/flexhub/flexhub-core.git
cd flexhub-core/flex-local-demo

# Launch Skywatch end-to-end (Redpanda, FlexStream, FlexDB, live generator)
make skywatch
```

Once running, visualize and query the live pipeline:

```bash
# Open Globe Trotter — WebGPU 3D globe showing targets and sensor halos
make skywatch-globe

# Score the tracker against ground truth
make skywatch-score

# Run analytical SQL queries against FlexDB
make skywatch-queries

# Analyze track data in Python with Polars / pyFlex
make skywatch-pyflex

# Inspect the Redpanda web console
make console   # Visit http://localhost:18080
```

When you are finished:

```bash
# Stop Skywatch containers (keeps shared services running)
make skywatch-down

# Or wipe everything — stops all containers and removes all data
make clean
```

---

## 📚 Documentation

- [**Blog: Introducing FlexHub**](blog/index.html): The motivation, first-principles architecture, and operational production savings of FlexHub.
- [**End-to-End System Architecture**](docs/architecture/flex-ecosystem-architecture.md): Deep-dive into the unified format lifecycle, tier optimizations, and systems design principles.
- [**Developer Guides & YAML Pipeline Reference**](docs/developers/README.md): Step-by-step guides for authoring `pipeline.yaml` streaming jobs, extending FlexDB SQL, and using PyFlex.
- [**Cost & Production Benchmarks**](docs/cost-comparisons/README.md): Empirical benchmarks and FinOps analyses comparing FlexHub against commercial cloud stacks.

---

## 📄 Licensing

Licensed under the [Apache License, Version 2.0](LICENSE). See the [`LICENSE`](LICENSE) file for the full text.
