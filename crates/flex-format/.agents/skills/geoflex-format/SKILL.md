---
name: geoflex-format
description: GeoFlex Binary (GFB) format specification — header, geometry types, temporal positions, altitude, dictionary, sharding, and data generation patterns.
---

# GeoFlex Binary Format (GFB)

The GFB format stores geographic features (points, lines, polygons) with optional temporal positions, altitude, dictionary encoding, and attribute columns. Designed for zero-copy GPU rendering of moving features.

## Architectural Rules
When writing or modifying code that interacts with the GFB format (encoders, decoders, or tests), you MUST adhere to the following strict architectural rules:
1. **No Downcasting**: Never use `downcast_ref` (or upcasting) of any field anywhere in the encoders or decoders. Rely exclusively on native Arrow `ArrayData` buffer slicing.
2. **Shared Type Mapping**: Use the unified `flex_format::shard::FlexDataType` mapping (the in-memory `FlexType` and its Arrow conversion are in `common.rs`) that natively supports all standard database types. Do not invent distinct format-specific type enumerations.
3. **Zero Copy Architecture**: Memory evaluations must be strictly zero-copy. Map Arrow arrays directly to memory explicitly without duplicating intermediate buffer structures.
4. **No Memory Leaks**: Enforce strict memory safety. Bounds must be intrinsically safe and drop guarantees must be explicitly validated without arbitrary references dangling.

## When to use this skill

- Use this when generating GFB binary files from raw geospatial data
- Use this when debugging GFB decoding or rendering issues
- Use this when building data pipelines for point trajectories, routes, or polygons
- Use this when extending GFB renderers or adding new geometry types

## How to use it

### File Structure (SHD4)

The GFB format is a spatial projection over the **SHD4** shard container shared by every format. GFB data shares the exact same memory map as MFB format, with spatial fields explicitly mapped to entities.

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

Each column buffer is stored uncompressed as a raw, 64-byte aligned Arrow buffer. Column-level compression is not applied to column data in the format to prevent decoder decompression memory inflation, enabling true zero-copy in-place array mapping. Validity bitmaps keep nulls for every type. Columns decode directly to standard Arrow types. Byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md).

- **Read:** `flex_format::shard::read_shard_index`, `load_columns_selective*`, `decode_column_payload`, `read_flex_base`, `AsyncShardReader`. FlexDB, pyflex, flexdb-wasm and Globe Trotter read `.shd4` directly without decompression buffer allocation.
- **Write:** `flex_format::shard::encode_shard(&batch, epoch_count, entity_count, ShardVersion::Shd4)`. Column data is written raw without column-level compression (`CodecPolicy::None`). FlexStream and pyflex (`pyflex.encode_shard(df, epoch_count, entity_count)`) write SHD4.

### Self-Describing JSON Header

GFB uses the universal SHD4 JSON header unchanged — there are no GFB-specific header fields. Geometry is stored as ordinary columns named `longitude`, `latitude` and optional `altitude` (float32); the reader requires the first two and infers altitude from the presence of the `altitude` column (`gfb.rs`). Geometry type, bbox and similar metadata live in the manifest, not the shard.

```json
{
  "version": 4,
  "epoch_count": 1440,
  "entity_count": 50000,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 296,
  "columns": [
    { "name": "longitude", "data_type": "float32", "nullable": false,
      "offset": 0, "length": 444322,
      "node": { "len": 72000000, "buffers": [[0, 444322]] } },
    { "name": "latitude", "data_type": "float32", "nullable": false,
      "offset": 444352, "length": 431877,
      "node": { "len": 72000000, "buffers": [[0, 431877]] } },
    { "name": "demand_mbps", "data_type": "float32", "nullable": false,
      "offset": 876288, "length": 110432,
      "node": { "len": 72000000, "buffers": [[0, 110432]] } }
  ]
}
```

- `offset`/`length` give each column's span in the data section, so one range read fetches a column.
- `node` is the column's Arrow `ArrayData` tree: `len`, optional `null_count`/`validity`, `buffers` (`[offset, len]` raw 64-byte aligned Arrow buffers) and `children`.
- Optional header fields: `bloom_filter` (base64) + `bloom_fp_rate`, and `struct_groups`.

Rows are `epoch_count × entity_count`; the bulk layout mirrors MFB and is decoded by the shared base reader (`flex_format::shard::read_flex_base`).


### Unified *Flex Type Codes

Canonical type codes shared across ALL *Flex formats (MFB, GFB, H3F). Implementations in Rust, JS, and Python MUST use these exact codes:

| Code | Type     | Size (bytes) | TypedArray     | Rust Arrow Type |
|------|----------|-------------|----------------|----------------|
| `float32`        | 4           | Float32Array   | Float32Array   |
| `float64`        | 8           | Float64Array   | Float64Array   |
| `int32`          | 4           | Int32Array     | Int32Array     |
| `u_int32` (manifest: `uint32`) | 4           | Uint32Array    | UInt32Array    |
| `dict_string`    | 2           | Uint16Array    | `Dictionary(UInt16, Utf8)` |
| `dict_string32`  | 4           | Uint32Array    | `Dictionary(UInt32, Utf8)` (>65k terms) |
| `u_int8` (manifest: `uint8`) | 1           | Uint8Array     | UInt8Array     |
| `int64`          | 8           | BigInt64Array  | Int64Array     |
| `timestamp_s`    | 8           | BigInt64Array  | TimestampSecondArray |
| `u_int64` (manifest: `uint64`) | 8           | BigUint64Array | UInt64Array    |

> [!IMPORTANT]
> **Source of Truth**: Shard header types are `flex_format::shard::FlexDataType` (SHD4 encode/decode in `flex-format/src/shard_v4.rs`); in-memory `FlexType` codes and Arrow conversion are in `flex-format/src/common.rs`. All format decoders (Rust, Python) MUST delegate to these centralized helpers.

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

**Geometry Types:**

| Code | Type | Renderer |
|------|------|----------|
| 1 | Point | `GFBRenderer` (instanced billboards) |
| 2 | MultiPoint | `GFBRenderer` |
| 3 | Line | `GFBLineRenderer` (thick lines) |
| 4 | MultiLine | `GFBLineRenderer` |
| 5 | Polygon | `GFBPolygonRenderer` (triangulated) |
| 6 | MultiPolygon | `GFBPolygonRenderer` |

### Coordinate Convention

- `floatsPerPos` (fpp) = 3 when `hasAltitude`, else 2
- Order: `(longitude, latitude, altitude_feet)`
- Altitude in **feet** (shader converts via `FEET_TO_GLOBE = 1/20925525`)
- **Auto-discovery**: When GFB data is decoded from a shard, `floatsPerPos` is 3 if the shard has an `altitude` column, else 2 (`gfb.rs`). Streaming manifests also state it as `hasAltitude`.

### Geometry Layouts

The `geomIsTemporal` flag (`0x20`) controls whether geometry positions are **static** (one position per feature) or **temporal** (one position per feature per epoch). This is the fundamental distinction between rendering fixed geometry (routes, boundaries) and moving features (aircraft, ships).

| Flag State | Meaning | Position Array Size |
|-----------|---------|-------------------|
| `geomIsTemporal = false` | Static — features don't move | `featureCount × fpp` floats |
| `geomIsTemporal = true` | Temporal — features move each epoch | `epochCount × featureCount × fpp` floats |

> **fpp** = floats per position: 3 if `hasAltitude` (lon, lat, alt_ft), else 2 (lon, lat)

**Points — Static** (`geomType=1, geomIsTemporal=false`):
```
Float32[featureCount * fpp]           — one position per feature
```
Decoder output: `{ type: 'point', coordinates }`. Rendered as fixed billboards.

**Points — Temporal** (`geomType=1, geomIsTemporal=true`):
```
Float32[epochCount * featureCount * fpp]   — epoch-major layout
```
Decoder output: `{ type: 'temporal_point', positions, epochCount }`. Renderer uses dual RGBA32F data textures and interpolates between epochs in the vertex shader via `mix()`.

**Points — Sharded Temporal** (`geomType=1, geomIsTemporal=true, epochCount=0`):
The base file contains no geometry — positions are loaded from shard files on demand. Each shard contains `shardEpochCount × featureCount × fpp` floats.

**Lines** (`geomType=3`):
```
Uint32[featureCount]        — vertCounts per feature
Float32[totalVerts * fpp]   — coordinates
```
Lines are always static geometry (routes, cables). If `geomIsTemporal`, the positions would change per epoch (rare use case).

**Polygons** (`geomType=5`):
```
Uint32[featureCount]        — ringCounts per polygon
Uint32[totalRings]          — vertCounts per ring
Float32[totalVerts * fpp]   — coordinates
```
Polygons are always static. CPU triangulation with earcut + adaptive edge subdivision.

### Per-Column Dictionaries

> [!CAUTION]
> **Per-column dictionaries are mandatory.** Each `dict_string` or `dict_string32` column carries its OWN dictionary inside its column span. There is NO shared global dictionary at the file level. This is essential for high-cardinality columns (e.g. MAC addresses, UUIDs, tail numbers) where different columns have completely disjoint term sets.

In SHD4 a dictionary column is an Arrow dictionary array, with nulls marked in the node's validity bitmap:

| Flex type | Arrow type | Node buffers | Child |
|---|---|---|---|
| `dict_string` | `Dictionary(UInt16, Utf8)` | keys (u16) | values: `Utf8` (i32 offsets + data) |
| `dict_string32` (>65k terms; plain Arrow `Utf8` is written as this) | `Dictionary(UInt32, Utf8)` | keys (u32) | values: `Utf8` |

**Decoder output:** `dictionaries` is a `Map<string, string[]|LazyDictionary>` keyed by column name. Each dict column has its own independent dictionary. `dict_string32` uses `LazyDictionary` for zero-copy lazy string resolution.

> [!WARNING]
> **Legacy pattern deprecated:** The `encoder.setDictionary(strings[])` API on `GeoFlexEncoder` sets a single shared dictionary and is **deprecated**. Use per-column dictionaries via `addStaticColumn(name, 'enum16', indices, dictionary)` instead.

### Entity Definitions

### Attribute Column Alignment

> **CRITICAL:** Alignment rules are managed transparently within `shard_v4.rs` (every buffer 64-byte aligned). Memory padding guarantees are enforced natively downstream by Arrow buffers! No manual byte offsets are required across decoders mapping these layouts.

### Cross-Language Encoding Requirements

> [!WARNING]
> This table describes the **legacy GFB2** binary (64-byte header, magic `GFB2`). flex-format no longer reads it (`gfb.rs`). New GFB data is an SHD4 shard as described above.

| Aspect | Requirement |
|--------|---------------|
| Header size | 64 bytes |
| Magic | `GFB2` |
| floatsPerPos | Explicit byte 13 |
| Section layout | Section index + 8-byte aligned sections |
| Column padding | Packed within sections |
| Dictionary count | `u_int32` (manifest: `uint32`) |
| Dictionary entries | `uint16 strLen` + `char[] str` |
| Null sentinel | String columns: maximum integer for indices |
| Position order | `(longitude, latitude [, altitude_feet])` |
| Epoch layout | epoch-major |

### Rendering Details

**Point renderer** (`GFBRenderer`) features:
- RGBA32F data textures for GPU-side temporal interpolation (dual textures, `mix()` in vertex shader)
- 4 SDF symbol types via `u_symbolType`: circle+chevron (0), arrow (1), diamond (2), circle (3)
- 3 color modes via `u_colorMode`: fallback (0), ramp (1), categorical LUT (2)
- Grounded aircraft detection: `alt > 0 && alt < 100` feet → plain circle with pulsing animation. When altitude data is absent (`alt == 0`), features are treated as airborne at the extrusion-scaled altitude.
- Altitude-based glow: additive blending on outer ring for airborne features
- Chevron V-cutout hard-discard: fragments inside the V-notch AND inside the circle body are discarded to prevent additive glow from flooding the arrow notch
- Interactive symbology editing via `SymbologyDialog` (calls `requestRender()` to wake stationary frame detection)

**Polygon renderer** (`GFBPolygonRenderer`) features:
- CPU triangle subdivision: edges >2° adaptively subdivided to prevent chord-through-sphere artifacts
- Vertex shader sphere normalization: `normalize()` projects interpolated vertices onto the sphere surface
- Supports earcut triangulation for complex polygons with holes

### Sharding

Manifest pattern for sharded GFB:
```json
{
  "format": "gfb-sharded",
  "shardFormat": "v4",
  "version": 3,
  "featureCount": 60000,
  "epochCount": 1440,
  "epochInterval": 60,
  "temporalAttributes": ["demand_mbps", "ewvelocity", "nsvelocity"],
  "bbox": { "minLon": -180, "minLat": -89, "maxLon": 180, "maxLat": 90 },
  "base": "aircraft_tracks_base.gfb.gz",
  "shards": [
    { "epochs": [0, 59], "file": "aircraft_tracks_e0000-e0059.shard", "epochCount": 60 }
  ]
}
```

`shardFormat` is informational (`"v4"`); readers check each file's magic. FlexDB requires `file` and reads `epochs`/`epochCount` on each shard entry. FlexStream's GFB streaming output instead writes a `gfb-streaming` manifest whose `live.filePattern` ends in `.shd4`.

### Data Generation with SDK

Use `GeoFlexEncoder` from the TypeScript data SDK instead of raw binary manipulation:

```javascript
import { GeoFlexEncoder } from '../../lib/packages/data-sdk/src/index.js';

const encoder = new GeoFlexEncoder({
    featureCount: 50000,
    epochCount: 1440,
    epochInterval: 60,
    geometryType: 'point',   // 'point' | 'line' | 'polygon'
    hasAltitude: true,
});

// Per-column dictionaries — each column carries its own dictionary
encoder.addStaticColumn('airline', 'enum16', airlineIndices, airlineDictionary);       // Uint16Array + string[]
encoder.addStaticColumn('tail_number', 'enum16', tailIndices, tailDictionary);         // Uint16Array + string[]

// Temporal position data (epoch-major: lon, lat, alt × features × epochs)
encoder.setPositions(positionsFloat32);  // Float32Array[epochCount × featureCount × 3]

// Temporal attribute data (epoch-major: features × epochs)
encoder.setTemporalData('demand_mbps', demandFloat32);  // Float32Array[epochCount × featureCount]

const { manifest, stats } = await encoder.encode({
    output: './public/data/fleet/',
    baseName: 'fleet_tracks',
    sharding: { epochsPerShard: 60 },
    manifest: { startTimestamp: Math.floor(Date.now() / 1000) },
});
```

**Key methods:**
- `addStaticColumn(name, type, typedArray, dictionary?)` — static per-feature column (pass per-column dictionary for enum types)
- `setPositions(Float32Array, bbox?)` — temporal lon/lat/alt (auto-computes bbox)
- `setTemporalData(name, Float32Array)` — temporal attribute per epoch
- `encode(options)` → `{ manifest, stats }` — writes base + shards + manifest

> [!WARNING]
> **Do NOT use `setDictionary()`** — this is a legacy API that sets a single shared dictionary. Always pass dictionaries per-column via `addStaticColumn()`.

See `docs/data-sdk-guide.md` for full API reference.

### Key Implementation Files

- **SDK Encoder**: `lib/packages/data-sdk/src/encoders/GeoFlexEncoder.js`
- Generator: `scripts/mobile-demand-sim/generate-gfb-data.js`
- Decoder: `lib/packages/core/src/layers/GFBDecoder.js`
- Point Renderer: `lib/packages/core/src/layers/GFBRenderer.js`
- Line Renderer: `lib/packages/core/src/layers/GFBLineRenderer.js`
- Polygon Renderer: `lib/packages/core/src/layers/GFBPolygonRenderer.js`
- Sharded Loader: `lib/packages/core/src/layers/ShardedGFBLoader.js`
- Point Shaders: `lib/packages/core/src/layers/shaders/gfbpoint.wgsl`, `gfbpoint.vert`, `gfbpoint.frag`
- Line Shaders: `lib/packages/core/src/layers/shaders/gfbline.vert`, `gfbline.frag`
- Polygon Shaders: `lib/packages/core/src/layers/shaders/gfbpoly.vert`, `gfbpoly.frag`
- Symbology Dialog: `lib/packages/core/src/ui/SymbologyDialog.js`
