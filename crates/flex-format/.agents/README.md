# flex-format — Agent Skills & Workflows

This `.agents` folder contains the AI skills and workflows for the **flex-format** repository — the shared Rust library that defines, encodes, and decodes all *Flex binary formats across the ecosystem.

## What is flex-format?

`flex-format` is the **single source of truth** for all *Flex binary format specifications and their Rust implementations. It is a shared core library consumed by both FlexStream (encoding) and FlexDB (decoding). Every column type, the SHD4 shard container, dictionary encoding layout, and shard file structure is defined here.

**The four *Flex binary formats:**

| Format | Extension | Purpose |
|--------|-----------|---------|
| **MetricFlex (MFB)** | `.mfb` / `.shd4` | Geometry-free columnar metric data — real-time charting, tabular dashboards, streaming telemetry |
| **GeoFlex (GFB)** | `.gfb` / `.shd4` | Point and LineString geometry with temporal data — flight tracks, vessel positions, asset tracking |
| **H3Flex (H3F)** | `.h3f` / `.shd4` | H3 hexagonal grid aggregations — spatial density, coverage, usage heatmaps |
| **DGFlex (DGF)** | `.dgf` / `.shd4` | Arbitrary polygon grid cells — DGGRID, admin boundaries, custom polygons with mesh geometry |

All four formats compile to the same **unified shard** — one column model (flex type names, per-column dictionaries, `struct_groups`, optional bloom filter) in one on-disk container, **SHD4**:

- File = magic `SHD4`, `u32` LE `header_len`, JSON header (`version: 4`, `epoch_count`, `entity_count`, `arrow_schema`, `columns[]`), then 64-byte-aligned Arrow buffers stored uncompressed without column-level compression (preventing decoder memory inflation and allowing direct zero-copy memory mapping).
- Validity bitmaps keep nulls for every type; columns decode to standard Arrow types (`dict_string` → `Dictionary(UInt16, Utf8)`, …).
- Write: `flex_format::shard::encode_shard`, `encode_record_batch`, `encode_multi_epoch_shard` (default codec policy) or `encode_shard_v4*` with `EncodeOptionsV4` for codec control.
- Read: `flex_format::shard::read_shard_index`, `load_columns_selective*`, `decode_column_payload`, `read_flex_base`, `AsyncShardReader`. FlexDB, pyflex, flexdb-wasm and Globe Trotter all read SHD4.
- Byte layout: [`docs/architecture/formats/shd4.md`](../../../docs/architecture/formats/shd4.md).

> **Repeated (list/array) columns** are supported natively for every scalar element type (`list_<type>`, e.g. `list_int32`, `list_string`, decoded to Arrow `List<inner>`) and surfaced through all four read projections (MFB, GFB, H3F, DGF). See each format skill's *Repeated / List (Array) Column Types* section.

---

## 📚 Skills

### `h3flex-format`
**File:** [`skills/h3flex-format/SKILL.md`](./skills/h3flex-format/SKILL.md)

Complete specification for the **H3Flex Binary (H3F)** format. Covers:
- Header layout (magic, version, resolution, cell count, epoch count)
- Mesh encoding (positions, indices, cell-to-mesh mapping)
- Temporal and static column layouts
- Dictionary encoding for string columns
- Sharding strategies for large global datasets
- Data generation patterns and encoder API usage

**Use when:** Creating or modifying H3F datasets, debugging the H3F reader in FlexDB, or understanding the binary layout for spatial hexagonal data.

---

### `geoflex-format`
**File:** [`skills/geoflex-format/SKILL.md`](./skills/geoflex-format/SKILL.md)

Complete specification for the **GeoFlex Binary (GFB)** format. Covers:
- Header structure (magic, version, geometry type, feature count, epoch count)
- Geometry types (Point, LineString/MultiLineString)
- Temporal positions and altitude encoding
- Dictionary encoding and per-column layouts
- Sharding and GCS organization
- Data generation patterns for point and track data

**Use when:** Creating GFB datasets for flight tracks, vessel positions, or any GeoJSON-style point/line features, or modifying the GFB encoder/decoder.

---

### `metricflex-format`
**File:** [`skills/metricflex-format/SKILL.md`](./skills/metricflex-format/SKILL.md)

Complete specification for the **MetricFlex Binary (MFB)** format. Covers:
- Geometry-free columnar structure (entities × epochs × columns)
- Static vs. temporal column distinction
- Entity tracking and dictionary encoding
- Manifest-based loading and live streaming via FlexStream
- Data generation patterns for time-series telemetry

**Use when:** Creating MFB datasets, debugging the MFB reader in FlexDB, or understanding how FlexStream writes metric shards.

---

### `dgflex-format`
**File:** [`skills/dgflex-format/SKILL.md`](./skills/dgflex-format/SKILL.md)

Complete specification for the **DGFlex Binary (DGF)** format. Covers:
- Arbitrary polygon grid cells (DGGRID, admin boundaries, custom polygons)
- Earcut mesh generation for WebGPU rendering
- Temporal and static columns with per-column dictionary encoding
- Sharding patterns for global polygon datasets
- Data generation workflow

**Use when:** Working with DGGRID outputs, admin boundary visualizations, or any polygon-based spatial aggregation.

---

### `configuration`
**File:** [`skills/configuration/SKILL.md`](./skills/configuration/SKILL.md)

How FlexHub crates are configured: environment variables and catalog/pipeline files passed by path. There is no repo-root config file and no bucket name is checked in.

**Use when:** Any operation requiring storage URIs or service configuration.

---

## ⚡ Workflows

### `/describe-flex`
**File:** [`workflows/describe-flex.md`](./workflows/describe-flex.md)

**Describe a *Flex binary file — schema, geometry, spatial resolution, and time-series content.**

Given a path to a `.manifest.json`, `.shd4`, `.shard`, `.mfb`, `.gfb`, `.h3f`, or `.dgf` file (local or GCS), this workflow:
1. Reads and interprets the manifest configuration
2. Extracts and tabularizes the dataset schema, column types, and dictionary bounds
3. Resolves spatial characteristics (H3 resolution, geometry type, DG Grid size)
4. Generates a human-readable summary of the metrics being tracked

**Usage:**
```
/describe-flex gs://my-bucket/data/example.manifest.json
/describe-flex /path/to/dataset-w1774312860.shd4
```

**Use when:** Inspecting an unfamiliar dataset, validating a freshly encoded file, or debugging schema mismatches.

---

### `/generate-flex-ingest`
**File:** [`workflows/generate-flex-ingest.md`](./workflows/generate-flex-ingest.md)

**Generate a complete Rust ingestion pipeline that converts raw source data into *Flex binary.**

Given a source dataset description (Parquet file, BigQuery table, GeoJSON), this workflow:
1. Introspects the source schema (Arrow types, cardinality, geometry type)
2. Selects the best target format (MFB for metrics, GFB for geometry, H3F for spatial aggregation)
3. Maps column types to *Flex types and optimizes string columns into Enum32 dictionaries
4. Scaffolds a complete `cargo new` Rust binary with chunked RecordBatch processing
5. Generates the full `src/main.rs` using `flex_format::shard::encode_shard` (SHD4) and GCS upload logic

**Usage:**
```
/generate-flex-ingest I have a 5GB Parquet file of NYC Taxi trip data at /tmp/nyctaxi.parquet. Generate an H3F ingestion pipeline at resolution 7.
/generate-flex-ingest Convert the BigQuery table `project.dataset.flight_positions` into a GFB flight track dataset.
```

**Use when:** Onboarding a new dataset without writing the *Flex encoding boilerplate from scratch.

---
