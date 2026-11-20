# Flex Format Manifest Architecture (`manifest.json`)

*The authoritative technical specification for the self-describing metadata contract, deterministic temporal addressing, and column schemas governing all FlexHub binary datasets (`H3Flex`, `GeoFlex`, `MetricFlex`, `DGFlex`, `LogFlex`).*

---

## 1. System Overview & The Manifest Contract

In distributed data architectures, coordinating concurrent streaming writes and query execution without introducing metadata bottlenecks is a fundamental challenge. Traditional data lakehouses often rely on external catalog services or hierarchical commit logs that require writers to coordinate commits through central coordinators or optimistic concurrency control, which can become points of contention under high-frequency streaming writes.

Flex datasets avoid centralized metadata services through a self-contained contract: the **Flex Manifest** (`{table}.manifest.json`).

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                         The Flex Manifest Data Contract                          │
│                                                                                  │
│   1. SELF-DESCRIBING SCHEMA     Carries physical & logical Arrow data types      │
│   2. DETERMINISTIC ADDRESSING   Resolves exact shard file paths via O(1) math    │
│   3. BASE / SHARD DECOUPLING    Binds static CDN base mesh to dynamic shards     │
│   4. BUCKET TTL RETENTION       Direct integration with S3/GCS lifecycle rules    │
└──────────────────────────────────────────────────────────────────────────────────┘
```

The manifest file resides directly alongside the binary shards in object storage (Google Cloud Storage, AWS S3, or a POSIX filesystem). It provides an authoritative reference for:
1. **FlexStream**: Automatically generated and written during pipeline initialization and batch flushes.
2. **FlexDB**: Evaluated at table registration to build Apache DataFusion `TableProvider` and Apache Arrow schemas without table scans.
3. **PyFlex**: Read client-side to compute partition pruning and determine exactly which shard files to fetch; column byte ranges then come from each shard's own SHD4 header.

---

## 2. Manifest Schema Specification

A Flex manifest is serialized as human-readable JSON. It contains dataset identification, spatial/base geometry anchors, column data types, and rolling `live` shard settings.

### Universal JSON Schema Structure

```json
{
  "format": "mfb-streaming",
  "version": 2,
  "pipeline": "iot-telemetry-pipeline",
  "table": "machine_sensors",
  
  "entityCount": 48200,
  "entityKey": {
    "name": "sensor_uuid",
    "type": "string"
  },
  
  "base": "sensor_topology_base.shd4",
  "mesh": null,
  "geometryType": 1,
  "hasAltitude": false,
  
  "live": {
    "epochInterval": 60,
    "ttl": "168h",
    "filePattern": "machine_sensors-w{window_start}.shd4"
  },
  "merged": {
    "epochInterval": 3600,
    "ttl": "720h",
    "filePattern": "machine_sensors-merged-w{window_start}.shd4"
  },
  
  "columns": [
    {
      "name": "sensor_uuid",
      "type": "string",
      "temporal": false,
      "description": "Unique factory machine hardware UUID"
    },
    {
      "name": "factory_floor",
      "type": "enum16",
      "temporal": false,
      "description": "Manufacturing plant facility identifier"
    },
    {
      "name": "vibration_rms",
      "type": "f32",
      "temporal": true,
      "description": "Root-mean-square vibration velocity (mm/s)"
    },
    {
      "name": "bearing_temp_c",
      "type": "f32",
      "temporal": true,
      "description": "Bearing temperature in Celsius"
    },
    {
      "name": "anomaly_events",
      "type": "list_struct",
      "temporal": true,
      "description": "Detected anomalous operational events",
      "fields": [
        { "name": "event_code", "type": "uint16" },
        { "name": "severity", "type": "float32" },
        { "name": "flag_name", "type": "string" }
      ]
    }
  ],
  
  "createdAt": "2026-09-18T12:00:00.000Z",
  "updatedAt": "2026-09-18T12:00:00.000Z"
}
```

---

## 3. Top-Level Field Reference

| Field | Type | Description | Appears In |
|---|---|---|---|
| **`format`** | `string` | Binary format specialization: `mfb-streaming`, `gfb-streaming`, `h3f-streaming`, `dgf-streaming`, `h3f`, `dgf`, `logflex-streaming`. FlexStream writes `{output.format}-streaming` (e.g. `mfb-streaming`, `dgf-streaming`). | All |
| **`version`** | `u32` | Manifest contract version (typically `2` or `3`). | All |
| **`pipeline`** | `string` | Upstream FlexStream pipeline name that produces the dataset. | Streaming |
| **`table`** | `string` | Logical SQL table name exposed to FlexDB and DataFusion. | Streaming & DB |
| **`entityCount`** | `u64` | Total entities tracked (aliased to `cellCount` in H3F and `featureCount` in GFB; `total_rows` is also accepted). FlexStream streaming manifests omit it; each shard header carries `entity_count`. | Sharded / batch |
| **`entityKey`** | `object` | Unique identifier definition (`name` and `type`, e.g., `{"name": "truck_vin", "type": "string"}`). FlexStream's `dgf-streaming` manifests always write `{"name": "_dg_cell_id", "type": "uint64"}`. | GFB, MFB, DGF streaming |
| **`base`** | `string` | Relative path or URI to the immutable base file: an SHD4 shard file with `epoch_count: 0`, optionally whole-file gzipped (e.g. `_base.shd4`, `_base.mfb.gz`), which readers unwrap. | Spatial (GFB, H3F) |
| **`mesh`** | `string` | Path to discrete global grid tessellated vertex mesh file (`.dgf.gz` or `.h3f.gz`). In an `h3f-streaming` manifest (FlexStream `output.h3f.mesh`), a tiled H3 mesh directory. FlexDB ignores it. | DGF, H3F |
| **`grid`** | `string` | Streaming H3F/DGF only: path or URL of an H3F/DGF dataset manifest whose base and mesh give the cells' geometry; viewers use it as the default cell geometry for the streaming values. FlexStream writes it from `output.dgf.grid` / `output.h3f.grid`; it writes no base or mesh file itself. FlexDB ignores it. | H3F/DGF streaming |
| **`geometryType`** | `u8` | GeoFlex geometry code (`1` = Point, `2` = MultiPoint, `3` = Line, `5` = Polygon, `6` = MultiPolygon). | GFB |
| **`hasAltitude`** | `bool` | Flag declaring whether 3D altitude coordinates (`lon`, `lat`, `alt`) are packed. | GFB |
| **`live`** | `object` | Shard rolling configuration (`epochInterval`, `ttl`, `filePattern`; `shardEpochs` and `shardInterval` when a file holds several epochs, any format — see [Streaming timing](#streaming-timing-and-multi-epoch-files); FlexDB also accepts a multi-source `filePatterns` array). FlexStream's shard files use the `.shd4` extension. | Streaming & DB |
| **`merged`** | `object` | Same shape as `live`, for the coarser merged tier FlexStream compacts live shards into (`{prefix}-merged-w{window_start}.shd4`). | Streaming |
| **`shards`** | `array` | Explicit shard list (`file`, `epochs: [start, end]`, `epochCount`, ...) for non-streaming sharded datasets. | Sharded / batch |
| **`shardFormat`** | `string` | Shard container version, `"v4"`. Readers identify each file by its magic and do not need it to pick a decoder, but Globe Trotter's MFB loader only treats `shards` as single-file shards when it is set. FlexStream does not write it. See [shd4.md](shd4.md). | Sharded / batch (optional) |
| **`columns`** | `array` | Structural column schema definitions and type mappings. | All |
| **`rleEncoding`** | `bool` | Indicates whether sorted spatial keys utilize Run-Length Encoding. | H3F |
| **`baseDir`** | `string` | Optional relative directory offset for multi-table union manifests. | Multi-table |
| **`createdAt`** | `string` | ISO-8601 UTC timestamp of initial manifest emission. | All |
| **`updatedAt`** | `string` | ISO-8601 UTC timestamp of latest schema or metadata modification. | All |

### Streaming timing and multi-epoch files

One timing contract applies to every format (GFB, H3F, MFB, DGF). An **epoch** is one sample per entity; a **shard file** holds one or more consecutive epochs.

| Field | Meaning |
|---|---|
| `epochInterval` | Seconds per epoch (sample). |
| `shardEpochs` | Epochs per file. Default 1. |
| `shardInterval` | Seconds per file: `epochInterval × shardEpochs`. |
| `startTimestamp` | UNIX seconds of epoch 0. Streaming datasets use 0, so `_epoch = t / epochInterval`. |

- Streaming manifests carry `epochInterval`, `shardEpochs` and `shardInterval` under `live`; `startTimestamp` is 0 when absent. Sharded manifests carry `epochInterval`, `startTimestamp`, `shardEpochs` (informational) and the explicit `shards[]`.
- An epoch's time is absolute: `_epoch_start = startTimestamp + epoch × epochInterval`, and `_epoch_end` adds one `epochInterval`.
- A streaming file is named by its first epoch's time (`{window_start}`), and files sit on the `shardInterval` grid. A reader expands each file into its `shardEpochs` epochs.
- **Legacy rule:** a streaming manifest that has `shardEpochs > 1` but no `shardInterval` treats `live.epochInterval` as the file length and `epochInterval / shardEpochs` as the epoch step. This is the only place the old meaning lives; FlexDB applies it in `FlexManifest::effective_epoch_interval()`.
- FlexStream writes `shardEpochs` and `shardInterval` only when it actually assembles multi-epoch files (GFB, MFB, H3F or DGF output with `merge_partitions` on and `shard_period` longer than `epoch_interval`). Without them, a manifest means one epoch per file, exactly as before.

**File contents.** A file of `shardEpochs` epochs and `N` entities stores every column with `shardEpochs × N` rows, epoch-major: row `e × N + i` is entity `i` at epoch `e`. Static columns and the entity key repeat per epoch.

- `N` comes from the SHD4 header's `entity_count` (or a column's length divided by `epoch_count`). Readers never infer it from a column's length over the epoch index.
- **Entity order is per file.** Entities may appear or disappear between files. Readers join adjacent files by the entity key (GFB `entityKey`, H3F `h3_cell_id`, DGF `_dg_cell_id`, MFB `entityKey`), never by row index.
- **Missing sample:** an entity with no sample in an epoch has null temporal values (the SHD4 validity bitmap; float null slots also hold NaN). GFB positions are carried forward from the entity's previous position.
- **Empty epochs** are written: an epoch with no data at all is still present (all values null), so a file always has `shardEpochs` epochs.

A `dgf-streaming` manifest as FlexStream writes it (60 s files of six 10 s epochs):

```json
{
  "format": "dgf-streaming",
  "version": 2,
  "pipeline": "pressure",
  "table": "pressure",
  "live": { "epochInterval": 10, "ttl": "1h", "filePattern": "pressure-w{window_start}.shd4",
            "shardEpochs": 6, "shardInterval": 60 },
  "merged": { "epochInterval": 3600, "ttl": "24h", "filePattern": "pressure-merged-w{window_start}.shd4" },
  "columns": [
    { "name": "_dg_cell_id", "type": "uint64", "temporal": false },
    { "name": "pressure_hpa", "type": "float32", "temporal": true }
  ],
  "entityKey": { "name": "_dg_cell_id", "type": "uint64" },
  "grid": "/data/grid/pressure_grid.manifest.json"
}
```

---

## 4. Column Metadata (`columns[]`) Specification

The `columns` array in the manifest is the **single source of truth** across the entire platform. Writers (FlexStream) serialize the Rust struct in `crates/flex-format/src/schema.rs`:

```rust
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ManifestColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
    pub temporal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<ManifestStructField>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ManifestStructField {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
}
```

FlexDB parses manifests with its own reader-side struct (`crates/flexdb/src/catalog/manifest.rs`), which additionally accepts an optional `description` per column (default empty) and `data_type` as an alias of `type`. FlexStream's writer struct has no `description`, so descriptions appear only in manifests written or edited by other tools.

### Supported Physical and Logical Column Types

| Manifest `type` | Rust Primitive | Apache Arrow `DataType` | Memory Footprint & Alignment |
|---|---|---|---|
| **`bool`** | `bool` | `Boolean` | 1 bit / 1 byte packed |
| **`u8`** / **`i8`** | `u8` / `i8` | `UInt8` / `Int8` | 1 byte |
| **`u16`** / **`i16`** | `u16` / `i16` | `UInt16` / `Int16` | 2 bytes (16-bit aligned) |
| **`u32`** / **`i32`** | `u32` / `i32` | `UInt32` / `Int32` | 4 bytes (32-bit aligned) |
| **`u64`** / **`i64`** | `u64` / `i64` | `UInt64` / `Int64` | 8 bytes (64-bit aligned) |
| **`f32`** | `f32` | `Float32` | 4 bytes (IEEE 754 float, SIMD ready) |
| **`f64`** | `f64` | `Float64` | 8 bytes (IEEE 754 double) |
| **`string`** | `u16` | `Dictionary(UInt16, Utf8)` | Same as `enum16`: 2 bytes per row (use `enum32` for more than 65,535 distinct values) |
| **`enum16`** | `u16` | `Dictionary(UInt16, Utf8)` | 2 bytes per row; up to 65,535 interned string keys (nulls are kept in the validity bitmap) |
| **`enum32`** | `u32` | `Dictionary(UInt32, Utf8)` | 4 bytes per row; high-cardinality keys (e.g. VINs, MACs) |
| **`timestamp_s`** | `i64` | `Timestamp(TimeUnit::Second, Some("UTC"))` | 8 bytes (Unix epoch seconds) |
| **`list_<inner>`** | `Vec<T>` | `List(Field<inner>)` | Nested primitive lists with long-form inner names (e.g., `list_float32`, `list_int32`, `list_string`, or `float32[]`); `list_f32` is not accepted |
| **`list_struct`** | `Vec<Struct>` | `List(Field<Struct>)` | Nested struct array; members defined in `fields` array, each typed with a long-form list inner name (`uint16`, `float32`, `string`, `boolean`, ...) |

---

## 5. How to Add and Customize Column Metadata

Column metadata can be authored through three distinct workflows:

### Method 1: Declarative Pipeline YAML (FlexStream Ingestion)

When building streaming pipelines, column names and types are declared in the pipeline configuration under `output`. FlexStream automatically compiles these entries into the generated `{table}.manifest.json`; shards are written as SHD4 (`*.shd4` file patterns):

```yaml
output:
  format: mfb
  static_columns:
    - name: device_id
      type: string
    - name: plant_location
      type: enum16
  temporal_columns:
    - name: motor_rpm
      type: f32
    - name: current_amps
      type: f32
    - name: maintenance_flags
      type: list_struct
```

Column entries are `ColumnTypeSpec { name, type, source? }`; other keys (such as `description`) are ignored. A `list_struct` column is declared by type alone: its `fields[]` member list is backfilled into the manifest from the runtime Arrow schema at the first shard flush.

### Method 2: Programmatic Rust API (`FlexSchema` & `flex-format`)

When writing custom conversion scripts or ETL ingestors in Rust, use `FlexSchema` and `ManifestColumn`:

```rust
use flex_format::schema::{FlexSchema, ManifestColumn, ManifestStructField};
use flex_format::encode::ColumnTypeSpec;

fn build_custom_manifest() -> FlexSchema {
    let static_cols = vec![
        ColumnTypeSpec { name: "vin".to_string(), col_type: "string".to_string(), source: None },
    ];
    let temporal_cols = vec![
        ColumnTypeSpec { name: "speed_mph".to_string(), col_type: "f32".to_string(), source: None },
        ColumnTypeSpec { name: "engine_temp_c".to_string(), col_type: "f32".to_string(), source: None },
    ];

    FlexSchema::from_output_config(
        "gfb", // output format (mfb | h3f | gfb | dgf), not the manifest's "gfb-streaming"
        &static_cols,
        &temporal_cols,
        Some("vin"), // Entity key
        None,
    )
}
```

### Method 3: Agentic Prompt Directives (`/generate-flex-ingest`)

When prompting AI coding agents to generate or convert datasets, pass explicit metadata instructions in the prompt. The agent will inspect the raw files and inject descriptions, units, and logical types into the manifest:

```text
/generate-flex-ingest We have 60 Parquet files in ./iot_data representing 5 hours of 
telemetry. Scan the fields and generate MetricFlex data in ./output/iot/. 

In the manifest.json, add metadata descriptions for each column:
- 'vibration_rms': Root-mean-square vibration velocity (mm/s)
- 'bearing_temp_c': Bearing temperature in Celsius
- 'machine_id': Hardware MAC address (intern as enum32)

Ensure the manifest live tier is set to 300-second epoch intervals and run /describe-flex.
```

---

## 6. Deterministic Temporal Addressing & Cloud Bucket TTL Lifecycle

A primary design achievement of the Flex Manifest is **deterministic shard resolution**. Query engines like FlexDB and analytical SDKs like PyFlex resolve the exact file paths required to satisfy a time-range filter **mathematically**, without issuing storage listing API calls (`ListObjectsV2`) or querying an external database.

### Mathematical Shard Resolution Formula

Given a SQL query filter:
```sql
SELECT * FROM machine_sensors
WHERE _epoch_start >= TIMESTAMP '2024-09-18 12:00:00'   -- 1726660800
  AND _epoch_start <  TIMESTAMP '2024-09-18 12:05:00';  -- 1726661100
```

The engine reads the manifest `live` block:
- `epochInterval = 60` (1 minute / 60 seconds)
- `filePattern = "machine_sensors-w{window_start}.shd4"`

The engine calculates the discrete epoch windows:
$$\text{window\_start}_i = \left\lfloor \frac{t_i}{\text{epochInterval}} \right\rfloor \times \text{epochInterval}$$

```
For t = 1726660800:
  window_start = floor(1726660800 / 60) * 60 = 1726660800
  shard_0 = "machine_sensors-w1726660800.shd4"

For t = 1726660860:
  window_start = floor(1726660860 / 60) * 60 = 1726660860
  shard_1 = "machine_sensors-w1726660860.shd4"
```

Because file paths are computed mathematically, FlexDB issues HTTP range reads directly to the object store for the exact required files without listing the bucket. (When `live` has `shardEpochs > 1`, in any format, files are spaced `shardInterval` seconds apart rather than `epochInterval`, and each holds `shardEpochs` epochs; see [Streaming timing](#streaming-timing-and-multi-epoch-files).)

### Cloud Object Storage TTL Lifecycle Management

Rather than requiring FlexDB to manage an internal merge compaction engine or background file deletion workers, dataset retention is offloaded directly to **cloud object storage lifecycle policies**:

```
[FlexStream Ingestion] ─── Writes 1-min live shards ──▶ [Object Bucket (S3 / GCS)]
                                                                │
                                                                ▼
                                                [Bucket Lifecycle Policy]
                                                Matches manifest "ttl": "168h" (7 days)
                                                Automatically expires/deletes older shards
                                                                │
[FlexDB Analytical Queries] ◀── Mathematical O(1) Reads ────────┴── (Query within active TTL)
```

1. **Manifest Contract:** The `live.ttl` field (e.g. `"168h"` for 7 days) defines the retention window for the table.
2. **Bucket-Level Lifecycle:** The cloud bucket (AWS S3 Lifecycle Rule or GCS Lifecycle Management) is configured with an identical expiration rule (e.g., `Expire objects older than 7 days`).
3. **Zero Maintenance Overhead:** FlexDB queries files within the active retention window. When objects cross the TTL threshold, the cloud storage provider purges the files asynchronously with zero compute, database locks, or garbage-collection overhead on FlexDB.

---

## 7. Format-Specific Manifest Variations

While all Flex formats share the same core `columns` and tier metadata, each binary specialization carries dedicated spatial and structural attributes:

### 1. `H3Flex` (`.h3f`) Manifest
```json
{
  "format": "h3f",
  "version": 3,
  "cellCount": 1421805,
  "h3Resolution": 8,
  "rleEncoding": true,
  "base": "cellular_res8_base.shd4",
  "mesh": "cellular_res8_mesh.h3f.gz",
  "columns": [
    { "name": "h3_index", "type": "u64", "temporal": false },
    { "name": "demand_mbps", "type": "f32", "temporal": true }
  ]
}
```
- **`cellCount`**: Number of discrete hexagonal cells in the spatial domain.
- **`base`**: Shard containing immutable cell IDs and static topological anchors.
- **`mesh`**: Optional pre-computed WebGPU vertex mesh for client-side spatial rendering.

### 2. `GeoFlex` (`.gfb`) Manifest
```json
{
  "format": "gfb-streaming",
  "version": 2,
  "featureCount": 48200,
  "geometryType": 1,
  "hasAltitude": true,
  "entityKey": { "name": "truck_vin", "type": "string" },
  "base": "fleet_depots_base.shd4",
  "columns": [
    { "name": "truck_vin", "type": "string", "temporal": false },
    { "name": "speed_mph", "type": "f32", "temporal": true },
    { "name": "engine_temp_f", "type": "f32", "temporal": true }
  ]
}
```
- **`geometryType`**: Declares coordinate topology (`1` = Point for vehicles/sensors, `3` = Polyline for flight corridors, `5` = Polygons for geofences).
- **`hasAltitude`**: Declares 3D coordinate unrolling (`lat`, `lon`, `alt`).

### 3. `LogFlex` (`.shd4`) Manifest
```json
{
  "format": "logflex-streaming",
  "version": 1,
  "pipeline": "edge_logs",
  "description": "Edge container logs",
  "live": {
    "epochInterval": 60,
    "ttl": "24h",
    "filePattern": "edge_logs-w{window_start}.shd4"
  },
  "columns": [
    { "name": "timestamp_ns", "type": "i64", "temporal": true },
    { "name": "severity", "type": "u8", "temporal": true },
    { "name": "host", "type": "enum32", "temporal": false },
    { "name": "message", "type": "enum32", "temporal": true },
    { "name": "signature", "type": "enum32", "temporal": true }
  ],
  "source_type": "container_logs"
}
```
- Written by FlexLog (`LogFlexManifest`, `crates/flexlog/src/shard/mod.rs`). LogFlex shards (`{pipeline}-w{window_start}.shd4`) may embed a token Bloom filter in the shard header (`bloom_filter`), not in the manifest.

---

## 8. Summary Checklist for Manifest Operations

```
┌────────────────────────────────────────────────────────────────────────┐
│                   Flex Manifest Validation Checklist                   │
├────────────────────────────────────────────────────────────────────────┤
│ [ ] Filename adheres to convention: `{table}.manifest.json`            │
│ [ ] Base mesh path is relative to the manifest location                │
│ [ ] High-cardinality string keys are mapped to `enum32` (not `string`) │
│ [ ] Low-cardinality categories are mapped to `enum16`                  │
│ [ ] Numeric telemetry metrics are mapped to `f32` or integer types     │
│ [ ] All `list_struct` columns explicitly declare their `fields` array  │
│ [ ] `epochInterval` is seconds per epoch; multi-epoch files also state │
│     `shardEpochs` and `shardInterval` (= epochInterval × shardEpochs)  │
│ [ ] `filePattern` contains `{window_start}` or `{window_epoch}` token  │
│ [ ] `filePattern` extension matches the shards (`.shd4`)               │
└────────────────────────────────────────────────────────────────────────┘
```
