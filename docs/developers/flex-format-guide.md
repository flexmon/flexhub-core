# Flex Format Developer Guide: Agentic Ingestion, Conversion, and Shard Operations

*A practical systems guide for generating, converting, and validating the Flex binary format family (`H3Flex`, `GeoFlex`, `MetricFlex`, `DGFlex`, `LogFlex`) using AI coding agents, skills, and slash commands.*

---

## 1. The Agent-First Ingestion Workflow

In modern data platform engineering, developers rarely hand-craft binary serialization routines from scratch. Instead, data engineers and platform architects direct **AI coding agents** to analyze source data, select the optimal Flex format variant, scaffold ingestion pipelines, and validate binary artifacts.

The Flex ecosystem provides built-in **Agent Skills** and **Slash Commands** designed specifically for automated shard generation:

```
[Raw Source File] ────────▶ [Agent Prompt with Context] ──▶ [Skill Activation] ──▶ [/generate-flex-ingest]
(Parquet / CSV / GeoJSON)         (User Intent)            (h3flex, geoflex, etc.)         │
                                                                                           ▼
[Production Dataset] ◀───── [/describe-flex Verification] ◀── [Byte Alignment & Parity] ◀── [Generated Rust Pipeline]
(base + .shd4 shards)
```

---

## 2. Agent Skills & Slash Commands Catalog

### Specialized Format Skills

| Skill Name | Purpose & Agent Directive |
|---|---|
| **`h3flex-format`** | Governs Uber H3 hexagonal discrete global grid datasets (format `h3f`). Guides cell-aggregated vs. row-level mode selection, mesh decoupling, and RLE compression. |
| **`geoflex-format`** | Governs moving trajectory streams (format `gfb`). Guides coordinate delta packing (`lat`, `lon`, `alt`, `speed`), static base topology separation, and spatial bounding boxes. |
| **`metricflex-format`** | Governs high-frequency scalar telemetry (format `mfb`). Guides contiguous float alignment, `dict_string16`/`dict_string32` string interning, and SIMD array layouts. |
| **`dgflex-format`** | Governs dense multidimensional discrete global grid simulation rasters (format `dgf`). |
| **`env-pointer`** | Resolves local file paths, GCS/S3 bucket credentials, and dataset catalog manifests. |

### Slash Commands

In Antigravity and modern agentic developer tools, slash commands are invoked directly in the prompt along with natural language intent:

| Slash Command | Pattern | How the Agent Executes It |
|---|---|---|
| **`/generate-flex-ingest`** | `/generate-flex-ingest <natural prompt instructions>` | Triggers the ingestion workflow. The agent scans directory files, discovers column types, identifies spatial/geometry attributes, selects the optimal Flex format variant, writes a batch conversion script, compiles and executes it, and verifies binary output. |
| **`/describe-flex`** | `/describe-flex <path or natural directive>` | Triggers binary shard inspection. Decompresses headers, extracts column definitions, reports dictionary table cardinality, and validates memory alignment. |

---

## 3. Realistic Agent Prompts & Conversion Playbooks

> **Note:** The transcripts below are illustrative. Every format (H3Flex, GeoFlex, MetricFlex, DGFlex, LogFlex) is written in the same shard format, SHD4 (`.shd4`), whatever the domain: a JSON header followed by Arrow buffers on 64-byte boundaries stored uncompressed without column-level compression (eliminating decoder decompression memory inflation), with validity bitmaps that keep nulls for every type. See [SHD4](../architecture/formats/shd4.md).

### Scenario A: Cellular Demand Parquet Directory &rarr; `H3Flex` (`.shd4`)

**Context:** A directory of 1-minute cellular demand data files covering 24 hours in `./cellular_demand/`. The user initiates the conversion using the `/generate-flex-ingest` slash command with natural language instructions.

#### The User Prompt to Agent:
> */generate-flex-ingest I have one day of 1 minute cellular demand data in the `./cellular_demand/` folder. I want to convert it to flex format data. Please do a scan of the fields and data types, determine what the spatial columns showing position of the cell tower are, and generate flex format data out of the dataset. Decouple the static base geometry into `cellular_base.shd4` and write a conversion script to produce 1-minute shards. Run `/describe-flex` to verify schema and row parity.*

#### What the Agent Executes:
1. **Discovers Schema & Spatial Topology:**
   - Scans a sample Parquet file in `./cellular_demand/`.
   - Identifies fields: `timestamp_epoch` (Int64), `h3_res8_index` (UInt64), `cell_tower_id` (Utf8), `active_subscribers` (UInt32), `throughput_mbps` (Float32), `carrier_name` (Utf8).
   - Detects `h3_res8_index` as the spatial discrete global grid coordinate for cell coverage and `cell_tower_id` as static station metadata.
2. **Activates Skill:** `h3flex-format` to enforce SHD4 shard rules and base mesh decoupling.
3. **Generates Conversion Script (`scripts/convert_cellular_demand.rs`):**
   - **Base Extraction:** Extracts all unique cell tower locations and H3 cell polygons into `output/cellular/cellular_base.shd4`.
   - **Temporal Metric Shards:** Batch processes each 1-minute Parquet file into corresponding `demand-w{epoch}.shd4` files, sorting metrics by base cell index and applying 16-bit dictionary encoding to `carrier_name`.
4. **Compiles & Executes Conversion:**
   ```bash
   cargo run --release --bin convert_cellular_demand -- \
     --input-dir ./cellular_demand/ \
     --output-dir ./output/cellular/ \
     --epoch-step 60
   ```
   *Execution Result:* Processed 1,440 one-minute Parquet files in 14.6 seconds. Emitted `cellular_base.shd4` and 1,440 temporal `.shd4` files.
5. **Verifies Output:**
   ```bash
   /describe-flex path=./output/cellular/demand-w0000.shd4
   /describe-flex path=./output/cellular/demand-w1439.shd4
   ```

**Agent Verification Output:**
```
File: demand-w0000.shd4
Format: SHD4 (H3Flex)
Epoch: 0 (2026-09-18T00:00:00Z - 1 min window)
Records: 1,421,805 unique H3 cells
Columns:
  0: h3_cell_id        [UInt64]   (Raw, 11.4 MB)
  1: active_subscribers[UInt32]   (Raw, 5.7 MB)
  2: throughput_mbps   [Float32]  (Raw, 5.7 MB)
  3: carrier_name      [DictStr]  (5 unique keys, 120 KB)
Total Binary Size: 10.22 MB (Uncompressed Parquet equivalent: 88.4 MB -> 8.6x savings)
Parity Check: 1,421,805 rows verified (100.0% row match against source Parquet).
```

---

### Scenario B: Moving Sensors on Semi-Truck Fleet Parquet &rarr; `GeoFlex` (`.shd4`)

**Context:** 60 Parquet files representing 5 hours of commercial fleet tracking data at 5-minute intervals. The user initiates the conversion using `/generate-flex-ingest` with natural instructions.

#### The User Prompt to Agent:
> */generate-flex-ingest We have 60 Parquet files in `data/fleet_trucks/` representing 5 hours of commercial fleet tracking data at 5-minute intervals. Please inspect the schema, identify the latitude, longitude, and speed columns, extract static warehouse/depot locations into `depots_base.shd4`, and write a conversion script to emit 5-minute GeoFlex trajectory shards (`fleet-w{epoch}.shd4`) with coordinate delta packing. Intern `truck_vin` as `dict_string32`, execute across all 60 files, and verify byte alignment with `/describe-flex`.*

#### What the Agent Executes:
1. **Discovers Schema & Coordinates:**
   - Inspects `data/fleet_trucks/fleet_5min_00.parquet`.
   - Identifies dynamic coordinates (`latitude`, `longitude`, `altitude_m`, `speed_mph`) and high-cardinality vehicle identifier (`truck_vin`).
2. **Activates Skill:** `geoflex-format` to enforce trajectory delta packing, spatial bounding boxes, and cache alignment.
3. **Generates Conversion Script (`scripts/convert_fleet_trajectories.rs`):**
   - Extracts fixed terminal and depot coordinates from truck origin/destination fields into `depots_base.shd4`.
   - Iterates through the 60 5-minute Parquet files. For each file, delta-packs dynamic latitude/longitude into 16-bit integer offsets from the regional anchor point.
   - Converts string `truck_vin` values into high-density 4-byte dictionary keys (`dict_string32`).
   - Aligns all numerical arrays to 64-byte boundaries for direct SIMD/GPU memory mapping.
4. **Compiles & Executes Conversion:**
   ```bash
   cargo run --release --bin convert_fleet_trajectories -- \
     --input-dir data/fleet_trucks/ \
     --output-dir ./output/fleet/ \
     --epoch-step 300
   ```
   *Execution Result:* Processed 60 Parquet files (2.89M vehicle waypoints) in 1.1 seconds. Emitted `depots_base.shd4` and 60 temporal trajectory shards.
5. **Verifies Output:**
   ```bash
   /describe-flex path=./output/fleet/fleet-w0000.shd4
   /describe-flex path=./output/fleet/fleet-w0059.shd4
   ```

**Agent Verification Output:**
```
File: fleet-w0000.shd4
Format: SHD4 (GeoFlex Trajectory)
Epoch: 0 (2026-09-18T00:00:00Z - 5 min window)
Records: 48,200 active trucks
Bounding Box: [-124.73, 24.52, -66.95, 49.38] (Continental US)
Columns:
  0: truck_vin         [DictStr32] (48,200 keys, 192 KB)
  1: coord_deltas      [Int16x2]   (Delta packed, 188 KB)
  2: speed_mph         [Float32]   (Raw, 192 KB)
  3: engine_temp_f     [Float32]   (Raw, 192 KB)
Total Binary Size: 570 KB (Raw Parquet was 4.8 MB -> 8.4x reduction)
```

---

### Scenario C: Industrial Plant IoT Sensor CSV Directory &rarr; `MetricFlex` (`.shd4`)

**Context:** 60 CSV files representing 5 hours of industrial plant vibration and temperature telemetry at 5-minute intervals. The user initiates the ingestion using `/generate-flex-ingest`.

#### The User Prompt to Agent:
> */generate-flex-ingest We have 60 CSV files in `data/factory_sensors/` representing 5 hours of factory telemetry at 5-minute intervals. Please scan the headers, identify metric floats and categorical tags, intern `factory_floor` and `machine_type` as `dict_string16`, and write a conversion script to batch process the CSVs into 5-minute MetricFlex shards (`sensors-w{epoch}.shd4`). Ensure float columns are contiguous and 64-byte aligned, execute the conversion, and verify compression with `/describe-flex`.*

#### What the Agent Executes:
1. **Discovers Schema & Field Classifications:**
   - Analyzes header row: detects numeric sensor streams (`vibration_rms`, `bearing_temp_c`, `power_draw_kw`) and categorical labels (`factory_floor`, `machine_type`).
2. **Activates Skill:** `metricflex-format` to enforce contiguous scalar float alignment and string interning tables.
3. **Generates Conversion Script (`scripts/convert_factory_csv.rs`):**
   - Uses memory-mapped CSV reading to avoid heap-allocating individual string rows.
   - Maintains a persistent dictionary table across all 60 intervals for `factory_floor` and `machine_type`, emitting 16-bit integer offsets (`dict_string16`).
   - Packs `vibration_rms`, `bearing_temp_c`, and `power_draw_kw` directly into aligned `Float32` column slabs.
4. **Compiles & Executes Conversion:**
   ```bash
   cargo run --release --bin convert_factory_csv -- \
     --input-dir data/factory_sensors/ \
     --output-dir ./output/sensors/ \
     --epoch-step 300
   ```
   *Execution Result:* Processed 60 CSV files (21.0M sensor samples) in 2.8 seconds. Emitted 60 MetricFlex shards.
5. **Verifies Output:**
   ```bash
   /describe-flex path=./output/sensors/sensors-w0000.shd4
   /describe-flex path=./output/sensors/sensors-w0059.shd4
   ```

**Agent Verification Output:**
```
File: sensors-w0000.shd4
Format: SHD4 (MetricFlex)
Epoch: 0 (2026-09-18T00:00:00Z - 5 min window)
Records: 350,000 sensor samples
Columns:
  0: sensor_id        [UInt32]    (1.4 MB)
  1: factory_floor    [DictStr16] (8 unique keys, 24 KB)
  2: machine_type     [DictStr16] (14 unique keys, 32 KB)
  3: vibration_rms    [Float32]   (Raw, 1.4 MB)
  4: bearing_temp_c   [Float32]   (Raw, 1.4 MB)
  5: power_draw_kw    [Float32]   (Raw, 1.4 MB)
Total Binary Size: 3.46 MB (Raw CSV was 29.5 MB -> 8.5x compression)
Parity Check: 350,000 rows verified (100.0% row match).
```

---

### Scenario D: High-Frequency System & Server Event Logs NDJSON &rarr; `LogFlex` (`.shd4`)

**Context:** Converting gigabytes of raw JSON application syslogs into zero-copy, token-indexed LogFlex binary shards for millisecond RCA querying.

#### The User Prompt to Agent:
> *"We have raw application syslogs in `data/edge_gateway_logs.ndjson` (fields: `timestamp_epoch_ms`, `host_id`, `subsystem`, `log_level`, `error_code`, `message_payload`). Convert this into a LogFlex dataset under `./output/logs/` partitioned by hour. Tokenize `subsystem` and `log_level` using 16-bit dictionary interning, create a secondary sparse index on `error_code`, and pack messages into sequential byte buffers. Run `/describe-flex` to verify schema and token index offsets."*

#### What the Agent Executes:
1. **Activates Skill:** `metricflex-format` / `logflex-format` to handle token-based string dictionaries and variable-length text offsets.
2. **Runs Command:**
   ```bash
   /generate-flex-ingest source=data/edge_gateway_logs.ndjson format=logflex output_dir=./output/logs/ epoch_interval=3600
   ```
3. **Execution Steps:**
   - Streams NDJSON records without allocating full JSON ASTs in memory.
   - Builds token vocabulary for `subsystem` and `log_level`.
   - Packs raw UTF-8 string messages into a contiguous array with 32-bit line-offset pointers.
   - Writes `logs-w0000.shd4` and creates sparse index headers for sub-millisecond filtering.
4. **Verifies Output:**
   ```bash
   /describe-flex path=./output/logs/logs-w0000.shd4
   ```

**Agent Verification Output:**
```
File: logs-w0000.shd4
Format: SHD4 (LogFlex v1)
Epoch: 0 (2026-09-18T00:00:00Z)
Records: 1,250,000 log events
Columns:
  0: timestamp_ms     [UInt64]    (Delta-encoded, 2.5 MB)
  1: host_id          [DictStr16] (120 hosts, 4 KB)
  2: subsystem        [DictStr16] (18 subsystems, 2 KB)
  3: log_level        [UInt8]     (1.25 MB)
  4: error_code       [UInt32]    (Sparse indexed, 1.8 MB)
  5: message_offsets  [UInt32]    (5.0 MB)
  6: message_bytes    [Utf8Buf]   (Contiguous string slab, 32.4 MB)
Total Binary Size: 42.95 MB (Uncompressed JSON was 480 MB -> 11.2x reduction)
```

---

### Scenario E: Cloud Object Store Batch Backfill (Multi-Partition S3/GCS &rarr; Flex Dataset)

**Context:** Backfilling a 30-day historical time-series directory stored across partitioned S3/GCS buckets into an optimized Flex format repository.

#### The User Prompt to Agent:
> *"We need to backfill 30 days of cellular coverage metrics stored in `s3://telemetry-archive/year=2026/month=08/day=*/data.parquet`. Read the remote Parquet files, detect unique H3 resolution 7 cells to generate a shared `cellular_res7_base.shd4`, and emit daily subdirectories containing 5-minute H3Flex shards (`s3://telemetry-flex/year=2026/month=08/day=*/shard-w{epoch}.shd4`). Run 4 worker threads in parallel, skip already converted epochs if shards exist, and run `/describe-flex` on the first and last generated shards to verify schema consistency."*

#### What the Agent Executes:
1. **Activates Skills:** `h3flex-format` and `env-pointer` (to resolve S3 endpoint and credentials).
2. **Scaffolds Parallel Ingestion Runner:**
   - Instantiates a multi-threaded Rust batch worker using `flex-format` and `object_store`.
   - Emits static `cellular_res7_base.shd4` containing the global hex mesh.
   - Processes each daily partition in parallel, slicing records into 5-minute epoch windows (288 shards per day).
3. **Executes Automated Verification:**
   ```bash
   /describe-flex path=s3://telemetry-flex/year=2026/month=08/day=01/shard-w0000.shd4
   /describe-flex path=s3://telemetry-flex/year=2026/month=08/day=30/shard-w0287.shd4
   ```

---

## 4. Prompt Engineering Cheatsheet for Platform Engineers

When instructing an AI agent to generate Flex data shards, use this prompt structure for maximum precision:

| Prompt Component | Example Directive | Why It Matters |
|---|---|---|
| **1. Source & Schema** | *"Input is `data/traffic.parquet` with columns `timestamp`, `h3_index`, `car_count`, `avg_speed`"* | Enables agent to infer column data types and sort order. |
| **2. Target Format** | *"Convert to `H3Flex` with 60-second SHD4 shards"* | Tells agent which format and shard period to apply. |
| **3. Geometry / Mesh Decoupling** | *"Extract static H3 hexagons into `traffic_base.shd4`"* | Prevents redundant polygon geometry from bloating temporal shards. |
| **4. String / Key Optimization** | *"Intern vehicle `vin` into `dict_string32` and `city_id` into `dict_string16`"* | Eliminates pointer overhead and accelerates SIMD scans. |
| **5. Verification Gate** | *"Run `/describe-flex` and assert 100% row parity against input"* | Forces the agent to perform roundtrip verification before completing. |

---

## 5. Architectural Rules for Agent-Generated Code

When an agent writes or modifies custom ingestion code using `flex-format`, it must adhere to the four platform invariants:

```
┌────────────────────────────────────────────────────────────────────────┐
│               The 4 Mandatory Flex Format Invariants                   │
│                                                                        │
│  1. ZERO DOWNCASTING      Never call downcast_ref in hot loops.       │
│                           Operate directly on ArrayData buffer slices. │
│                                                                        │
│  2. UNIFIED TYPING        Always map fields to FlexDataType.          │
│                           Do not define custom format enums.           │
│                                                                        │
│  3. 64-BYTE ALIGNMENT     Primitive arrays must align to CPU cache     │
│                           lines for direct SIMD / GPU DMA copying.     │
│                                                                        │
│  4. DROP SAFETY           Wrap buffers in Arc<[u8]> or explicit       │
│                           lifetimes. Prevent dangling pointer refs.    │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 6. Programmatic Rust API Reference

For tasks requiring direct Rust library integration, `flex-format` provides encoder and decoder functions that work on Arrow `RecordBatch`es:

### Reading Shards
```rust
use anyhow::Result;
use flex_format::shard::read_flex_base;

fn read_shard(file_path: &str) -> Result<()> {
    let buffer = std::fs::read(file_path)?;

    // `None` decodes every column; pass a list of names to decode only those.
    let shard = read_flex_base(&buffer, None)?;
    println!("Epochs: {}, Entities: {}", shard.epoch_count, shard.entity_count);
    for (name, array) in &shard.arrays {
        println!("{name}: {} ({} rows)", array.data_type(), array.len());
    }
    Ok(())
}
```

For range-read access (fetch the header, then only the columns a query needs), use `shard::read_shard_index` and `shard::load_columns_selective` with an `AsyncShardReader`.

### Writing Shards
```rust
use std::sync::Arc;
use anyhow::Result;
use arrow::array::{Float32Array, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use flex_format::shard::{encode_shard, ShardVersion};

fn write_shard(output_path: &str, entity_ids: Vec<u32>, metrics: Vec<f32>) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity_id", DataType::UInt32, false),
        Field::new("metric_val", DataType::Float32, true),
    ]));
    let rows = entity_ids.len() as u32;
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(UInt32Array::from(entity_ids)),
        Arc::new(Float32Array::from(metrics)),
    ])?;

    // One epoch × `rows` entities, written as an SHD4 shard.
    let payload = encode_shard(&batch, 1, rows, ShardVersion::Shd4)?;
    std::fs::write(output_path, &payload)?;
    Ok(())
}
```

`shard::encode_shard_v4` (with `EncodeOptionsV4` / `CodecPolicy` to control per-buffer compression) is the encoder behind `encode_shard`; `shard::encode_record_batch` writes a batch as a one-epoch shard, and `shard::encode_multi_epoch_shard` transposes a series of per-epoch batches into one shard.

See [SHD4](../architecture/formats/shd4.md) for the layout and codec policy.
