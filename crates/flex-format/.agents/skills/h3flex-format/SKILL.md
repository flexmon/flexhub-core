---
name: h3flex-format
description: H3Flex Binary (H3F) format specification — header layout, mesh, temporal/static columns, dictionary, sharding, and data generation patterns.
---

# H3Flex Binary Format (H3F)

The H3F format stores H3 hexagonal cell data with optional temporal attributes, pre-computed GPU meshes, embedded styles, and dictionary encoding. Supports **two data modes**:

- **Cell-aggregated** (default) — one value per unique H3 cell per epoch. Ideal for heatmaps, simulation data, pre-aggregated metrics.
- **Row-level** (`_cell_index` column + manifest `rowCount`) — multiple data rows per H3 cell per epoch. Ideal for raw telemetry, subscriber-level flows, sensor data.

Designed for zero-copy GPU rendering.

## Architectural Rules
When writing or modifying code that interacts with the H3F format (encoders, decoders, or tests), you MUST adhere to the following strict architectural rules:
1. **No Downcasting**: Never use `downcast_ref` (or upcasting) of any field anywhere in the encoders or decoders. Rely exclusively on native Arrow `ArrayData` buffer slicing.
2. **Shared Type Mapping**: Use the unified `flex_format::shard::FlexDataType` mapping (the in-memory `FlexType` and its Arrow conversion are in `common.rs`) that natively supports all standard database types. Do not invent distinct format-specific type enumerations.
3. **Zero Copy Architecture**: Memory evaluations must be strictly zero-copy. Map Arrow arrays directly to memory explicitly without duplicating intermediate buffer structures.
4. **No Memory Leaks**: Enforce strict memory safety. Bounds must be intrinsically safe and drop guarantees must be explicitly validated without arbitrary references dangling.

## When to use this skill

- Use this when generating H3F binary files from raw data
- Use this when deciding between cell-aggregated and row-level modes
- Use this when debugging H3F decoding or rendering issues
- Use this when building data pipelines that output hexagonal grid data
- Use this when extending the H3FlexDecoder or H3FlexRenderer
- Use this when implementing the global base + per-epoch bin pattern

## How to use it

### File Structure (SHD4)

The H3F format sits on top of the **SHD4** shard container shared by every format. Similar to GFB, it adds no wrapper of its own: H3 data is plain columns (`h3_cell_id` plus attributes) in the common shard layout.

```
┌──────────────────────────────────────────────┐
│ Magic bytes `SHD4` (4 bytes)                 │
├──────────────────────────────────────────────┤
│ header_len (4 bytes, LE u32)                 │
├──────────────────────────────────────────────┤
│ JSON header (UTF-8), zero-padded to 64 bytes │
├──────────────────────────────────────────────┤
│ Column 0: Arrow buffers, 64-byte aligned     │
├──────────────────────────────────────────────┤
│ Column 1: Arrow buffers, 64-byte aligned     │
├──────────────────────────────────────────────┤
│ ...                                          │
└──────────────────────────────────────────────┘
```

> **Note**: The GPU mesh is stored in a **separate file** in a shared directory (`public/meshes/`), not embedded in the base. The shard header has no mesh fields (the Rust reader just sets `mesh_vertex_count = 0` in its in-memory `H3fHeader`); the manifest's `mesh` / `meshTiles` field points to the shared mesh.

Each column buffer is stored uncompressed as a raw, 64-byte aligned Arrow buffer. Column-level compression is not applied to column data in the format to prevent decoder decompression memory inflation, enabling true zero-copy in-place array mapping. Validity bitmaps keep nulls for every type. Columns decode directly to standard Arrow types. Byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md).

- **Read:** `flex_format::shard::read_shard_index`, `load_columns_selective*`, `decode_column_payload`, `read_flex_base`, `AsyncShardReader`. FlexDB, pyflex, flexdb-wasm and Globe Trotter read `.shd4` directly without decompression buffer allocation.
- **Write:** `flex_format::shard::encode_shard(&batch, epoch_count, entity_count, ShardVersion::Shd4)`. Column data is written raw without column-level compression (`CodecPolicy::None`). FlexStream and pyflex (`pyflex.encode_shard(df, epoch_count, entity_count)`) write SHD4.


### Self-Describing JSON Header

H3F uses the universal SHD4 JSON header unchanged — there are no H3F-specific header fields (no `format`, `is_row_level` or mesh counts). The cell IDs are an ordinary `u_int64` column named `h3_cell_id`; the Rust reader (`h3flex.rs`) always includes it and treats every other column as an attribute.

```json
{
  "version": 4,
  "epoch_count": 0,
  "entity_count": 2016842,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 248,
  "columns": [
    { "name": "h3_cell_id", "data_type": "u_int64", "nullable": false,
      "offset": 0, "length": 2400030,
      "node": { "len": 2016842, "buffers": [[0, 2400030, 2, 16134736]] } },
    { "name": "base_supply", "data_type": "float32", "nullable": false,
      "offset": 2400064, "length": 320011,
      "node": { "len": 2016842, "buffers": [[0, 320011, 2, 8067368]] } }
  ]
}
```

- `offset`/`length` give each column's span in the data section, so one range read fetches a column.
- `node` is the column's Arrow `ArrayData` tree: `len`, optional `null_count`/`validity`, `buffers` (`[offset, len]` raw 64-byte aligned Arrow buffers) and `children`.
- Optional header fields: `bloom_filter` (base64) + `bloom_fp_rate`, and `struct_groups`.

### Type Codes

| JSON `data_type` | Size | TypedArray    | Rust Arrow Type |
|------------------|------|---------------|-----------------|
| `float32`        | 4    | Float32Array  | Float32Array    |
| `float64`        | 8    | Float64Array  | Float64Array    |
| `int32`          | 4    | Int32Array    | Int32Array      |
| `u_int32` (manifest: `uint32`) | 4    | Uint32Array   | UInt32Array     |
| `dict_string`    | 2    | Uint16Array   | `Dictionary(UInt16, Utf8)` |
| `dict_string32`  | 4    | Uint32Array   | `Dictionary(UInt32, Utf8)` (>65k terms) |
| `u_int8` (manifest: `uint8`) | 1    | Uint8Array    | UInt8Array      |
| `int64`          | 8    | BigInt64Array | Int64Array      |
| `timestamp_s`    | 8    | BigInt64Array | TimestampSecondArray |
| `u_int64` (manifest: `uint64`) | 8    | BigUint64Array| UInt64Array     |

> [!IMPORTANT]
> **Source of Truth**: Shard header types are `flex_format::shard::FlexDataType`; in-memory `FlexType` codes and Arrow conversion are in `flex-format/src/common.rs`.

> [!NOTE]
> **Header spelling vs manifest spelling.** In the shard header, `data_type` is the serde snake_case name of `flex_format::shard::FlexDataType`. Unsigned types are therefore written `u_int8` / `u_int16` / `u_int32` / `u_int64` (and `list_u_int8`, `list_u_int32`, …), while manifests and `FlexType::from_type_str` (`common.rs`) use `uint8` / `uint32` / …. The full header set also has `int8`, `int16`, `boolean`, `timestamp_ms` / `_us` / `_ns`, `dict_list_float16`, `polygon` and `multi_polygon`. Arrow `Utf8` input is stored as `dict_string32`.

### Repeated / List (Array) Column Types

Any scalar type above can also be a **repeated (list) column** — a variable-length array per row. Declared in manifests as `list_<type>` (alias `<type>[]`), stored natively in the SHD4 shard, and decoded to an Arrow `List<inner>` (i32 offsets, nullable elements).

| `data_type` string | Rust Arrow Type |
|--------------------|-----------------|
| `list_int8` / `int8[]` | List\<Int8\> |
| `list_int16` / `int16[]` | List\<Int16\> |
| `list_int32` / `int32[]` | List\<Int32\> |
| `list_int64` / `int64[]` | List\<Int64\> |
| `list_uint8` / `uint8[]` | List\<UInt8\> |
| `list_uint16` / `uint16[]` | List\<UInt16\> |
| `list_uint32` / `uint32[]` | List\<UInt32\> |
| `list_uint64` / `uint64[]` | List\<UInt64\> |
| `list_float32` / `float32[]` | List\<Float32\> |
| `list_float64` / `float64[]` | List\<Float64\> |
| `list_boolean` / `bool[]` | List\<Boolean\> |
| `list_string` / `string[]` | List\<Utf8\> |
| `list_timestamp_s` / `_ms` / `_us` / `_ns` | List\<Timestamp\<unit\>, UTC\> |

Null lists and null elements are supported. **Not** supported: nested lists (list-of-list), `FixedSizeList`, `LargeList`. Surfaced through all read projections (MFB, GFB, H3F, DGF). Defined in `flex-format/src/common.rs` (`FlexType::List*`) and `flex_format::shard::FlexDataType`.

### Per-Column Dictionaries

> [!CAUTION]
> **Per-column dictionaries are mandatory.** Each `dict_string32` column carries its OWN dictionary inside its column span. There is NO shared global dictionary at the file level. This is critical for supporting high-cardinality columns (e.g. MAC addresses, UUIDs) where different columns have completely disjoint term sets. **Never use `dict_string` (16-bit); always rely on `dict_string32` / `enum32` for production mappings** to avoid 65,000 bounds truncation indexing panics across DataFusion execution blocks.

In SHD4 a dictionary column is an Arrow dictionary array, with nulls marked in the node's validity bitmap:

| Flex type | Arrow type | Node buffers | Child |
|---|---|---|---|
| `dict_string` | `Dictionary(UInt16, Utf8)` | keys (u16) | values: `Utf8` (i32 offsets + data) |
| `dict_string32` (>65k terms; plain Arrow `Utf8` is written as this) | `Dictionary(UInt32, Utf8)` | keys (u32) | values: `Utf8` |

**Decoder output:** `dictionaries` is a `Map<string, string[]|LazyDictionary>` keyed by column name. Each dict column has its own independent dictionary. `dict_string32` uses `LazyDictionary` for zero-copy lazy string resolution.

**Encoder pattern:** Pass dictionary per column via `encoder.addColumn()` or `encoder.setTemporalData()` with a `{ dictionary }` option. The encoder embeds each dictionary in its column automatically.

### Cell Index Extraction (Row-Level Mode Only)

Row-level mode is not a header flag. The JS SDK's `H3FlexEncoder` signals it in the **manifest** (`rowCount`, plus `isRowLevel: true` on static manifests) and adds a `_cell_index` column (`u_int32`, one entry per data row → index into `h3_cell_id`) to the base shard.

**Row-level mode changes:**
- `h3_cell_id` holds the **unique** cells (for mesh/geometry binding); attribute columns hold `rowCount` rows.
- The `_cell_index` column maps each row to its cell. The renderer aggregates row-level data back into cell geometry through it.
- flex-format's Rust H3F reader does not interpret row-level mode: it sets `is_row_level: false` and surfaces `_cell_index` as an ordinary column (`h3flex.rs`). FlexDB parses `isRowLevel` / `rowCount` from the manifest (`catalog/manifest.rs`).

### GPU Mesh (separate file, shared)

The mesh is a **separate file** stored in `public/meshes/` and shared across datasets at the same H3 resolution. It is NOT embedded in the base file. The format supported is **H3M2** (tiled, viewport-selective).

**Shared mesh directory:**
```
public/meshes/
  h3-l5/                          ← Spatially-tiled mesh (122 tiles)
    tiles.manifest.json            ← Tile index with bounds + cell counts
    r000.mesh.h3f.gz               ← Tile 0 (res-0 ancestor 0)
    r001.mesh.h3f.gz               ← Tile 1
    ...                            
#### Tile Mesh Format (H3M2)

Each tile contains the mesh geometry for all L5 cells under one res-0 ancestor, plus embedded cell IDs for dataset remapping.

```
Header (16 bytes):
  char[4]   magic            "H3M2"
  uint32    vertexCount
  uint32    indexCount
  uint32    cellCount
Mesh Body:
  Float32[vertCount * 3]     — positions (x, y, z on unit sphere)
  Float32[vertCount]         — cellIndices (vertex → local cell index, 0..cellCount-1)
  Float32[vertCount]         — extrudeFlags (0.0 = base, 1.0 = top)
  Uint32[idxCount]           — triangle indices
Cell IDs:
  BigUint64[cellCount]       — H3 cell IDs (for dataset cell index remapping)
```

The embedded `cellIds` section enables the browser-side loader to match each tile cell against the dataset's cell ordering without needing `h3-js` at runtime.

#### Tile Manifest Format

```json
{
  "format": "h3-mesh-tiles",
  "version": 1,
  "resolution": 5,
  "tileBy": "res0",
  "totalCells": 2016842,
  "tileCount": 122,
  "totalSizeBytes": 227500000,
  "tiles": [
    {
      "index": 0,
      "parent": "8001fffffffffff",
      "file": "r000.mesh.h3f.gz",
      "cellCount": 16807,
      "globalOffset": 0,
      "bounds": [68.338, -50.673, 89.092, 152.284]
    }
  ]
}
```

Each tile has `bounds` (lat/lon bounding box) used for viewport-distance sorting.

#### Viewport-Selective Loading

The `ShardedH3FlexLoader._loadMeshTiles()` implements progressive tile loading:

1. **Sort** tiles by haversine distance from camera center (from YAML `camera.center`)
2. **Initial batch** (15 tiles, ~28MB) — fetched in parallel, merged, rendered immediately
3. **Background batches** (10 tiles each, 200ms delay between) — progressively expand the mesh
4. Each batch triggers `renderer.updateMesh()` which destroys/recreates GPU buffers
5. **IndexedDB cache** — each tile cached individually with 30-day TTL; repeat visits load from cache (~200ms total)

**Cell ID Remapping**: For each tile cell, the loader looks up the cell's BigUint64 ID in a `Map<BigInt, number>` built from the dataset's `cellIds`. Matched cells get the dataset cell index; unmatched cells map to `cellCount` (reads 0 from data texture → transparent).

#### Manifest mesh fields

```json
{
  "meshTiles": "../../meshes/h3-l5/tiles.manifest.json",
  "mesh": "../../meshes/h3-l5-global.mesh.h3f.gz"
}
```

- `meshTiles` — tiled mesh (preferred, viewport-selective)

**CDN caching**: Tile files: `Cache-Control: public, max-age=604800` (7 days, immutable). Tile manifest: `no-cache` (may be regenerated).

### Attribute Columns

Columns laid out in schema order. Column length depends on mode:
- **Standard mode** (`isRowLevel` not set): columns use `cellCount`
- **Row-level mode** (`isRowLevel` set): columns use `rowCount`

| Mode | Static | Temporal |
|------|--------|----------|
| Standard | `TypedArray[cellCount]` | `TypedArray[epochCount × cellCount]` |
| Row-level | `TypedArray[rowCount]` | `TypedArray[epochCount × rowCount]` |

Layout: `epoch0[row0, row1, ..., rowN], epoch1[row0, ..., rowN], ...`

### GPU Filter Integration

H3F shaders include filter uniforms for GPU-side filtering:
- `v_filterValue` carries non-active-metric column data for filter evaluation
- Filter texture is uploaded alongside the main data textures
- Up to 2 predicates with AND/OR combinator evaluated in the fragment shader
- See `h3hex.frag` for the filter implementation

### Sharding

For large time ranges, H3F supports sharding via a manifest:

```json
{
  "format": "h3flex-sharded",
  "shardFormat": "v4",
  "version": 3,
  "cellCount": 2016842,
  "epochCount": 96,
  "epochInterval": 300,
  "columns": [
    { "name": "base_supply", "type": "float32", "temporal": false },
    { "name": "demand_mbps", "type": "float32", "temporal": true }
  ],
  "base": "supply_metrics_base.h3f.gz",
  "shards": [
    { "epochs": [0, 47], "file": "supply_metrics_e0000-e0047.shard", "epochCount": 48 },
    { "epochs": [48, 95], "file": "supply_metrics_e0048-e0095.shard", "epochCount": 48 }
  ]
}
```

- **Base file** has `epoch_count = 0`. It is an SHD4 shard holding `h3_cell_id` and the static columns, with no temporal data. The mesh is a separate file.
- **Shard files**: the JS SDK names them `{baseName}_eNNNN-eNNNN.shard`; FlexStream names them `{prefix}-w{window_start}.shd4`. Each is an SHD4 shard of the temporal columns for the listed epochs. FlexDB requires `file` on every shard entry. `shardFormat` (`"v4"`) is informational: readers check each file's magic.

### Data Generation with SDK

Use `H3FlexEncoder` from the TypeScript data SDK instead of raw binary manipulation.

#### Cell-Aggregated Mode (default)

1 value per unique H3 cell per epoch — ideal for simulation data and pre-aggregated metrics:

```javascript
import { cellToBoundary } from 'h3-js';
import { H3FlexEncoder } from '../../lib/packages/data-sdk/src/index.js';

const encoder = new H3FlexEncoder({
    epochInterval: 300,
    epochCount: 288,
    gzipLevel: 1,
});

encoder.setCells(cellIds, cellCenters);   // string[], [lat,lon][]
encoder.addColumn('region', regionStrings);           // string[] → dict_string32
encoder.addColumn('demand_mbps', demandFloat32, { temporal: true });
encoder.setStyle({ /* color ramp spec */ });

const { manifest, stats } = await encoder.encode({
    output: './public/data/my_dataset/',
    baseName: 'demand_metrics',
    cellToBoundary,           // h3-js function — builds mesh if not already shared
    sharding: { epochsPerShard: 60 },
    meshDir: './public/meshes/',  // Shared mesh directory — reuses if exists
    meshLevel: 5,                // H3 resolution for mesh naming (h3-l5-global.mesh.h3f.gz)
});
```

> **Shared mesh**: When `meshDir` is set, the encoder checks if `h3-l{level}-global.mesh.h3f.gz` exists. If it does, mesh generation is skipped entirely (~2 min saved for L5 global). If it doesn't exist, the encoder generates the mesh and writes it to `meshDir`. The manifest's `mesh` field uses a relative path (e.g. `../../meshes/h3-l5-global.mesh.h3f.gz`).

#### Row-Level Mode

N data rows per H3 cell — ideal for raw telemetry, subscriber flows, sensor data:

```javascript
import { cellToLatLng } from 'h3-js';
import { H3FlexEncoder } from '../../lib/packages/data-sdk/src/index.js';

const encoder = new H3FlexEncoder({
    epochInterval: 60,
    epochCount: 0,       // static-only (no temporal shards)
    gzipLevel: 6,
});

// Set unique cells (burned once in base)
encoder.setCells(uniqueCellIds, cellCenters);

// Enable row-level mode: cellIndex maps each data row → unique cell
encoder.setRowLevelData(cellIndex, rowCount);  // Uint32Array, number

// Add columns — sized by rowCount, not cellCount
encoder.addColumn('fl_avg_flow_kbps', flowData);       // Float32Array
encoder.addColumn('airline', airlineStrings);           // string[] → dict_string32

const { manifest, stats } = await encoder.encode({
    output: './public/data/traffic/',
    baseName: 'traffic_shaper',
});
```

**Key differences from cell-aggregated:**
- Call `encoder.setRowLevelData(cellIndex, rowCount)` before encoding
- `cellIndex` is a `Uint32Array[rowCount]` mapping each row → cell index
- All column arrays have `rowCount` elements (not `cellCount`)
- The base shard gets a `_cell_index` (`u_int32`) column after `h3_cell_id`
- The manifest gets `rowCount` (and `isRowLevel: true` for static manifests)

### Global Base + Per-Epoch Bin Pattern

For production telemetry pipelines, generate a **universal base** with all cells at a given resolution. Then each epoch's data is a lightweight bin referencing the global base:

```
Global Base (generated once, hosted on CDN):
  2,016,842 res-5 cell IDs → 16.1 MB → 2.3 MB gz
  Optional: GPU mesh for rendering
  No attribute data

Per-Epoch Bin (one per minute):
  cellIndex[rowCount] → indices into global base
  columns[rowCount]   → metrics + dimensions
  93K rows → 7.3 MB → 2.3 MB gz
```

**Benefits:**
- Cell geometry burned **once** across all epochs
- Each bin is a pure data dump — minimal overhead
- CDN-cacheable base, per-epoch bins can be streamed
- Row-level mode: `cellIndex` references global base positions

**Manifest example:**
```json
{
  "format": "h3flex-static",
  "version": 3,
  "cellCount": 223,
  "rowCount": 93924,
  "isRowLevel": true,
  "globalBase": "global_res5_base.h3f.gz",
  "base": "ts_epoch_20260307_2000_base.h3f.gz"
}
```

The SDK handles: header packing, schema encoding, dictionary writing, shared mesh management (with side faces for extrusion), sparse/dense conversion, shard creation, gzip compression, and manifest output. Static-only files (no temporal data) produce a `format: "h3flex-static"` manifest.

**Shared mesh options** (in `encoder.encode()`):
- `meshDir` — directory for shared meshes (e.g. `./public/meshes/`)
- `meshLevel` — H3 resolution (e.g. `5`) → produces `h3-l5-global.mesh.h3f.gz`
- If the mesh file already exists, generation is **skipped** — saving ~2 min for L5 global
- If omitted, legacy behavior: mesh generated per-dataset in the output directory

See `docs/data-sdk-guide.md` for full API reference.

### Decoder Output

`decodeH3Flex(buffer)` returns:

| Field | Type | Description |
|-------|------|-------------|
| `cellCount` | number | Unique H3 cells |
| `cellIds` | BigUint64Array | Cell IDs |
| `isRowLevel` | boolean | Whether row-level mode is active |
| `rowCount` | number | Data rows (= cellCount when not row-level) |
| `dataCount` | number | Column length (= rowCount if row-level, cellCount otherwise) |
| `cellIndex` | Uint32Array\|null | Row → cell mapping (row-level only) |
| `staticColumns` | Object | `{ name: TypedArray }` |
| `temporalColumns` | Object | `{ name: TypedArray }` |
| `dictionaries` | Map\<string, string[]\|LazyDictionary\> | Per-column dictionaries (keyed by column name) |
| `mesh` | Object\|null | GPU mesh (positions, cellIndices, extrudeFlags, indices) |
| `embeddedStyle` | Object\|null | Style spec |

### Key Implementation Files

- **SDK Encoder**: `lib/packages/data-sdk/src/encoders/H3FlexEncoder.js`
- Generator (sim): `scripts/mobile-demand-sim/generate-h3-data.js`
- Generator (row-level): `tools/flex-query-engine/scripts/generate-traffic-shaper-h3f-rowlevel.js`
- Generator (global base): `tools/flex-query-engine/scripts/generate-global-res5-base.js`
- Generator (epoch bin): `tools/flex-query-engine/scripts/generate-traffic-shaper-epoch-bin.js`
- **Tile generator**: `scripts/generate-mesh-tiles.js`
- Decoder: `lib/packages/core/src/layers/H3FlexDecoder.js`
- Renderer (WebGPU): `lib/packages/core/src/layers/H3FlexRendererGPU.js`
- Renderer (WebGL2): `lib/packages/core/src/layers/H3FlexRenderer.js`
- Sharded Loader: `lib/packages/core/src/layers/ShardedH3FlexLoader.js`
- Shaders: `lib/packages/core/src/layers/shaders/h3hex.wgsl`, `h3hex.vert`, `h3hex.frag`
