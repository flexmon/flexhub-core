# 🏛️ FlexHub Systems Architecture Documentation

*A comprehensive technical guide to the foundational systems engineering, memory models, autonomous engines, and binary formats powering the FlexHub ecosystem.*

---

## Overview

FlexHub is an open-core data engine engineered around a single foundational premise: **the stored file format and the in-memory execution layout must be identical**. By eliminating the serialization tax across streaming, storage, query execution, Python analytics, and client presentation, FlexHub collapses traditional multi-tier enterprise data sprawl into a lean, zero-copy architecture mounted over standard commodity cloud storage.

This directory houses the authoritative architectural specifications, component designs, binary format standards, and comparative landscape analyses for the FlexHub ecosystem.

---

## 📑 Architecture Document Catalog

### 1. Foundational Systems Architecture

Core architectural tenets, memory lifecycles, and deployment models that govern the entire platform:

| Document | File Path | Description |
|---|---|---|
| **Flex Ecosystem Architecture** | [`flex-ecosystem-architecture.md`](flex-ecosystem-architecture.md) | The comprehensive end-to-end data engineering ecosystem guide: comparing real-time zero-copy streaming and serving against legacy batch/lakehouse stacks (Airflow, Spark, BigQuery, Iceberg). |
| **Zero-Copy Architecture** | [`zero-copy-architecture.md`](zero-copy-architecture.md) | Deep dive into the unified Apache Arrow memory bus that eliminates the serialization tax across streaming ingestion, query execution, Python data science, and WebGPU client rendering. |
| **FlexStore Implementation Plan** | [`flexstore-implementation-plan.md`](flexstore-implementation-plan.md) | Phased plan for a single-copy browser data store shared by Globe Trotter (GPU), FlexDB's SQL engine compiled to WebAssembly, and dashboard panels — decisions (wasm32 now, wasm64 later), memory model, phases and acceptance criteria. |
| **Cloud Deployment Blueprints** | [`cloud-deployment-blueprints.md`](cloud-deployment-blueprints.md) | Production Kubernetes deployment specifications demonstrating how single-pod Rust micro-engines mounted against commodity object storage (GCS/S3) replace multi-service commercial cloud sprawl. |

---

### 2. Component Systems Architecture

Detailed technical architecture, concurrency models, state management, and operational mechanics for each platform component:

| Component | Specification Document | Description |
|---|---|---|
| **FlexStream** | [`components/flexstream.md`](components/flexstream.md) | Autonomous stream processing engine replacing Apache Flink for Level 1 (passthrough & entity tracking) and Level 2 (windowed aggregations & dimension joins) with a 5-tier AutoTuner and optimized minimal RAM footprint. |
| **FlexDB** | [`components/flexdb.md`](components/flexdb.md) | Coordinatorless analytical SQL engine powered by Apache DataFusion, featuring cgroup-aware memory allocation, byte-weighted Moka LRU caching, and direct Apache Arrow IPC streaming wire protocol. |
| **FlexLog & RCA** | [`components/flexlog-rca.md`](components/flexlog-rca.md) | Edge-native log intelligence and autonomous root-cause analysis (RCA) platform combining infinite dictionary tokenization (`dict_string32`), on-device quantized ONNX embeddings, and geometric bounding sphere deduplication. |
| **PyFlex** | [`components/pyflex.md`](components/pyflex.md) | High-performance Python SDK and C FFI bridge exposing Flex binary formats directly to Polars, PyArrow, and NumPy via the Apache Arrow C Data Interface with zero memory duplication. |

---

### 3. Binary Format Specifications (`flex-format`)

Byte-level memory layout, header definitions, compression encodings, and temporal sharding specifications for the Flex binary format family:

| Format | Specification Document | Focus Area & Use Case |
|---|---|---|
| **Flex Format Family** | [`formats/flex-format-architecture.md`](formats/flex-format-architecture.md) | Common foundations shared by every Flex format: the SHD4 shard container and header, the `FlexDataType` type system, base/shard separation and manifest addressing. |
| **SHD4 Shard Format** | [`formats/shd4.md`](formats/shd4.md) | Byte-level spec of the shard format every Flex writer produces and every reader consumes: Arrow-layout column buffers, 64-byte alignment, raw uncompressed buffers (zero-copy memory mapped), validity bitmaps for every type. |
| **H3Flex** | [`formats/h3flex-binary-architecture.md`](formats/h3flex-binary-architecture.md) | Discrete Global Grid Systems (Uber H3) time-series telemetry. Stores cell geometry once in a base file while streaming 1D scalar metric epoch shards (`.shd4`). |
| **GeoFlex** | [`formats/geoflex-binary-architecture.md`](formats/geoflex-binary-architecture.md) | Moving entity tracks, flight trajectories, and dynamic polygon geometry streams with delta-packed coordinate unrolling across temporal `.shd4` shards. |
| **MetricFlex** | [`formats/metricflex-binary-architecture.md`](formats/metricflex-binary-architecture.md) | High-frequency scalar metric telemetry with contiguous columnar memory alignment, O(1) array indexing, and SIMD hardware execution in `.shd4` shards. |
| **DGFlex** | [`formats/dgflex-binary-architecture.md`](formats/dgflex-binary-architecture.md) | Discrete global grids supporting equal-area cells (DGGRID/ISEA) and arbitrary polygon tessellations with temporal depth in `.shd4` shards. |
| **LogFlex** | [`formats/logflex-binary-architecture.md`](formats/logflex-binary-architecture.md) | High-throughput structured log streams featuring inline dictionary encoding (`dict_string32`) and embedded ONNX neural vector slots in `.shd4` shards. |
| **Flex Manifest (`manifest.json`)** | [`formats/flex-manifest-architecture.md`](formats/flex-manifest-architecture.md) | Authoritative metadata contract, deterministic temporal addressing formulas, column metadata schemas, and live shard discovery with bucket-level TTL retention across all Flex formats. |

---

### 4. Comparative Format Landscape

Technical reference evaluating Flex formats alongside industry data formats across analytical, geospatial, multidimensional, and telemetry domains:

| Document | File Path | Description |
|---|---|---|
| **Data File Format Landscape** | [`formats/data-file-format-landscape.md`](formats/data-file-format-landscape.md) | Technical reference & feature comparison analyzing industry formats (Parquet, Arrow IPC, DuckDB, GeoParquet, FlatGeobuf, GeoArrow, GeoJSON, Zarr v2/v3, NetCDF/HDF5, COG, TileDB, Gorilla, InfluxDB TSM) alongside Flex formats. |
