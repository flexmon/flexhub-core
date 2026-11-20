---
name: dgflex-format
description: DGFlex Binary (DGF) format specification — arbitrary polygon grid cells (DGGRID, admin boundaries, custom polygons) with earcut mesh generation, temporal/static columns, per-column dictionaries, sharding, and data generation patterns.
---

# DGFlex Binary Format (DGF)

The DGF format stores **arbitrary polygon grid cells** (DGGRID, administrative boundaries, custom polygons) with optional temporal attributes, per-column dictionaries, GPU meshes via earcut triangulation, embedded styles, and 3D pillar extrusion. Designed for zero-copy GPU rendering of non-hexagonal grid data.

**Key difference from H3F:** H3F uses regular H3 hexagons with shared pre-tiled meshes. DGF supports **any polygon geometry** — irregular cells, mixed sizes, variable vertex counts — with per-dataset earcut-generated meshes.

## Architectural Rules
When writing or modifying code that interacts with the DGF format (encoders, decoders, or tests), you MUST adhere to the following strict architectural rules:
1. **No Downcasting**: Never use `downcast_ref` (or upcasting) of any field anywhere in the encoders or decoders. Rely exclusively on native Arrow `ArrayData` buffer slicing.
2. **Shared Type Mapping**: Use the unified `flex_format::shard::FlexDataType` mapping (the in-memory `FlexType` and its Arrow conversion are in `common.rs`) that natively supports all standard database types. Do not invent distinct format-specific type enumerations.
3. **Zero Copy Architecture**: Memory evaluations must be strictly zero-copy. Map Arrow arrays directly to memory explicitly without duplicating intermediate buffer structures.
4. **No Memory Leaks**: Enforce strict memory safety. Bounds must be intrinsically safe and drop guarantees must be explicitly validated without arbitrary references dangling.

## When to use this skill

- Use this when generating DGF binary files from GeoJSON polygon data (DGGRID, admin regions, custom grids)
- Use this when debugging DGF decoding or rendering issues
- Use this when building data pipelines for non-hexagonal grid data
- Use this when extending the DGFlexDecoder or DGFlexRendererGPU
- Use this when integrating DGFlex layers into the LayerManager render pipeline

## How to use it

### File Structure (SHD4)

The DGF format is built on the universal **SHD4** shard container, sharing the exact same memory map as GFB, MFB, and H3F formats.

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

The mesh is stored in a **separate file** (DGM1 format) in a shared mesh directory. The manifest's `mesh` field points to the mesh file via a relative path. The shard header has no DGF-specific fields; cell IDs are the `_dg_cell_id` (`u_int64`) column, which the Rust reader always includes (`dgflex.rs`). Gzip-wrapped bases (`.dgf.gz`) are gunzipped transparently.

Each column buffer is stored uncompressed as a raw, 64-byte aligned Arrow buffer. Column-level compression is not applied to column data in the format to prevent decoder decompression memory inflation, enabling true zero-copy in-place array mapping. Validity bitmaps keep nulls for every type. Columns decode directly to standard Arrow types. Byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md).

- **Read:** `flex_format::shard::read_shard_index`, `load_columns_selective*`, `decode_column_payload`, `read_flex_base`, `AsyncShardReader`. FlexDB, pyflex, flexdb-wasm and Globe Trotter read `.shd4` directly without decompression buffer allocation.
- **Write:** `flex_format::shard::encode_shard(&batch, epoch_count, entity_count, ShardVersion::Shd4)`. Column data is written raw without column-level compression (`CodecPolicy::None`). FlexStream and pyflex (`pyflex.encode_shard(df, epoch_count, entity_count)`) write SHD4.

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
> **Source of Truth**: Shard header types are `flex_format::shard::FlexDataType`; in-memory `FlexType` codes and Arrow conversion are in `flex-format/src/common.rs`. Polygon geometry columns use `polygon` / `multi_polygon` (GeoArrow nested lists, `geometry.rs`).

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
> **Per-column dictionaries are mandatory.** Each `dict_string` or `dict_string32` column carries its OWN dictionary inside its column span. There is NO shared global dictionary at the file level. This is critical for supporting high-cardinality columns (e.g. satellite IDs, region names) where different columns have completely disjoint term sets.

In SHD4 a dictionary column is an Arrow dictionary array, with nulls marked in the node's validity bitmap:

| Flex type | Arrow type | Node buffers | Child |
|---|---|---|---|
| `dict_string` | `Dictionary(UInt16, Utf8)` | keys (u16) | values: `Utf8` (i32 offsets + data) |
| `dict_string32` (>65k terms; plain Arrow `Utf8` is written as this) | `Dictionary(UInt32, Utf8)` | keys (u32) | values: `Utf8` |

**Decoder output:** `dictionaries` is a `Map<string, string[]|LazyDictionary>` keyed by column name. Each dict column has its own independent dictionary.

### DGM1 Mesh Format

The DGFlex mesh is a separate file using the **DGM1** (DGFlex Mesh v1) binary format. Unlike H3F which uses shared pre-tiled hexagonal meshes, DGFlex meshes are **per-dataset** because each dataset has unique polygon geometries.

```
Header (16 bytes):
  char[4]   magic            "DGM1"
  uint32    vertexCount
  uint32    indexCount
  uint32    cellCount
Cell IDs:
  BigUint64[cellCount]       — numerical cell IDs for dataset remapping
Mesh Body:
  Float32[vertCount × 3]     — positions (x, y, z on unit sphere)
  Float32[vertCount]         — cellIndices (vertex → cell index, 0..cellCount-1)
  Float32[vertCount]         — extrudeFlags (0.0 = base, 1.0 = top)
  Uint32[idxCount]           — triangle indices
```

**Mesh generation** uses `earcut` triangulation on GeoJSON Polygons/MultiPolygons with:
- **Centroid fan** for simple polygons (no holes) — triangle fan from centroid to boundary vertices
- **Earcut** for complex polygons with holes
- **Side walls** — quad strips connecting top and base rings for 3D extrusion
- Each vertex has `extrudeFlag`: 1.0 for top vertices (extruded by data value), 0.0 for base vertices (pinned to globe surface)

**Shared mesh directory**: When `meshDir` is set in encoder options, the mesh is written to a shared directory (e.g. `public/meshes/`). If the mesh file already exists, generation is skipped.

**IndexedDB caching**: The `ShardedDGFlexLoader` caches decompressed mesh ArrayBuffers in IndexedDB with a 30-day TTL, eliminating re-download on repeat visits.

### Attribute Columns

Columns laid out in shard schema order. The `_dg_cell_id` column (`u_int64`, BigUint64Array) is written first by the JS SDK, mapping each cell to its numerical ID. In row-level mode the SDK adds a `_cell_index` (`u_int32`) column mapping each row to a cell.

| Mode | Static | Temporal |
|------|--------|----------|
| Standard | `TypedArray[cellCount]` | `TypedArray[epochCount × cellCount]` |
| Row-level | `TypedArray[rowCount]` | `TypedArray[epochCount × rowCount]` |

Layout: `epoch0[cell0, cell1, ..., cellN], epoch1[cell0, ..., cellN], ...`

### GPU Rendering

The `DGFlexRendererGPU` mirrors the `H3FlexRendererGPU` architecture:

- **Dual R32F data textures** for ping-pong temporal interpolation
- **Direct CPU→texture writes** per epoch (~5.7 MB for 40k cells)
- **3D pillar extrusion** via vertex shader (`extrudeFlag × dataValue × extrusionScale`)
- **GPU compute histogram** for on-demand distribution calculation
- **GPU filter support** — up to 2 predicates with AND/OR combinator in fragment shader
- **Color ramp texture** — 256×1 RGBA8 via StyleEngine

> [!IMPORTANT]
> **LayerManager integration**: DGFlex layers use type `'dgf'` (or `'dgflex-sharded'` in manifests). The following LayerManager paths MUST include `dgf` alongside `h3f`:
> - Shard dirty checks
> - Boundary dirty checks
> - Compute dispatch (`prepareH3Compute()`)
> - Render loop (`render()`)
> - WebGPU `instanceof` checks

### Sharding

For large time ranges, DGF supports sharding via a manifest:

**Sharded manifest** (`format: "dgflex-sharded"`):
```json
{
  "format": "dgflex-sharded",
  "shardFormat": "v4",
  "version": 3,
  "cellCount": 39932,
  "epochCount": 60,
  "epochInterval": 300,
  "columns": [
    { "name": "population", "type": "float32", "temporal": true },
    { "name": "desired_demand_mbps", "type": "float32", "temporal": true },
    { "name": "served_mbps", "type": "float32", "temporal": true },
    { "name": "satellite_id", "type": "dict_string", "temporal": true }
  ],
  "base": "exclusion_zone_dg_base.dgf.gz",
  "mesh": "../../meshes/exclusion_zone_dg_grid.mesh.dgf.gz",
  "activeMetric": "served_mbps",
  "temporalAttributes": [{ "name": "population" }, { "name": "desired_demand_mbps" }, { "name": "served_mbps" }],
  "shards": [
    { "epochs": [0, 59], "file": "exclusion_zone_dg_e0000-e0059.shard", "epochCount": 60 }
  ]
}
```

`shardFormat` is informational (`"v4"`); readers check each file's magic.

**Static manifest** (`format: "dgflex-static"`):
```json
{
  "format": "dgflex-static",
  "version": 2,
  "cellCount": 39932,
  "epochCount": 0,
  "epochInterval": 300,
  "columns": [
    { "name": "name", "type": "dict_string", "temporal": false },
    { "name": "custom_region", "type": "dict_string", "temporal": false }
  ],
  "base": "exclusion_zone_dg_base.dgf.gz",
  "mesh": "../../meshes/exclusion_zone_dg_grid.mesh.dgf.gz"
}
```

- **Base file** (`_base.dgf.gz`): SHD4 shard with `epoch_count = 0` — contains `_dg_cell_id`, static columns, and schema. No geometry — mesh is separate.
- **Shard files** (`_eNNNN-eNNNN.shard`): SHD4 shards of temporal data for listed epochs. Includes `_dg_cell_id` for verification.

### Data Generation with SDK

Use `DGFlexEncoder` from the TypeScript data SDK instead of raw binary manipulation:

```javascript
import { DGFlexEncoder } from '../../lib/packages/data-sdk/src/encoders/index.js';

const encoder = new DGFlexEncoder({
    epochInterval: 300,         // 5 minutes
    epochCount: 60,
    gzipLevel: 1,
});

// Set GeoJSON features (triggers mesh generation via earcut)
const geojson = JSON.parse(readFileSync('dg_grid.geojson', 'utf8'));
encoder.setFeatures(geojson.features);

// Static columns (per-column dictionaries embedded automatically)
encoder.addColumn('name', cellNames);                                   // string[] → auto dict_string
encoder.addColumn('custom_region', regionStrings);                      // string[] → auto dict_string
encoder.addColumn('demand_cell_uid', new Uint32Array(cellUids));        // Uint32Array

// Temporal data (flat arrays: epochCount × cellCount)
encoder.setTemporalData('population', popFloat32);                      // Float32Array
encoder.setTemporalData('desired_demand_mbps', desFloat32);             // Float32Array
encoder.setTemporalData('served_mbps', srvFloat32);                     // Float32Array
encoder.setTemporalData('satellite_id', satUint16, {                    // Enum16 with per-column dict
    dictionary: satelliteIdStrings,
    typeCode: 6,  // TYPE_ENUM16
});

// Embedded style spec (per-metric color ramps)
encoder.setStyle({
    format: 'dgflex',
    version: 1,
    layers: [
        {
            id: 'served-demand',
            attribute: 'served_mbps',
            style: {
                type: 'color-ramp',
                domain: [0, 5000],
                stops: [
                    { value: 0, color: '#000000' },
                    { value: 100, color: '#0D73BF' },
                    { value: 5000, color: '#F23319' },
                ],
                opacityStops: [
                    { value: 0, opacity: 0.0 },
                    { value: 5000, opacity: 0.95 },
                ],
            },
        },
    ],
});

const { manifest, stats } = await encoder.encode({
    output: './public/data/my_dataset/',
    baseName: 'my_grid',
    sharding: { epochsPerShard: 60 },
    meshDir: './public/meshes/',  // Shared mesh directory — reuses if exists
});
```

**Key methods:**
- `setFeatures(features[])` — set GeoJSON features (Polygon/MultiPolygon), extracts cell IDs from `properties.id`
- `addColumn(name, data)` — static column (string[] auto-detected as dict_string, TypedArray used directly)
- `setTemporalData(name, data, options?)` — temporal column, options: `{ dictionary, typeCode, epochCount }`
- `setStyle(spec)` — embedded style spec with per-metric color ramps and opacity stops
- `buildMesh(globeRadius?)` — generates GPU mesh from features via earcut triangulation
- `encode(options)` → `{ manifest, stats }` — writes base + mesh + shards + manifest

### YAML Config

In `globe-config.yaml`, DGFlex layers use `type: dgflex-sharded` or `dgflex-static`:

```yaml
layers:
  - name: DGGRID Cells
    type: dgflex-sharded
    url: ./exclusion_zone_dg.manifest.json
    visible: true
    activeMetric: served_mbps
    metricsMap:
      served_mbps:
        label: Served Demand (Mbps)
        style:
          domain: [0, 5000]
          stops:
            - { value: 0, color: '#000000' }
            - { value: 5000, color: '#F23319' }

charts:
  - name: Served Mbps Histogram
    type: histogram
    source: DGGRID Cells        # matches layer name
    attribute: served_mbps
    position: bottom-right
    size: [440, 180]
```

### Decoder Output

`decodeDGFlex(buffer, manifest)` returns:

| Field | Type | Description |
|-------|------|-------------|
| `cellCount` | number | Number of unique grid cells |
| `cellIds` | BigUint64Array | Cell IDs from `_dg_cell_id` column |
| `isRowLevel` | boolean | Whether row-level mode is active |
| `rowCount` | number | Data rows (= cellCount when not row-level) |
| `dataCount` | number | Column length (= rowCount if row-level, cellCount otherwise) |
| `cellIndex` | Uint32Array\|null | Row → cell mapping (row-level only) |
| `staticColumns` | Object | `{ name: TypedArray }` |
| `temporalColumns` | Object | `{ name: TypedArray }` |
| `dictionaries` | Map\<string, string[]\|LazyDictionary\> | Per-column dictionaries (keyed by column name) |
| `mesh` | Object\|null | GPU mesh (positions, cellIndices, extrudeFlags, indices) |
| `embeddedStyle` | Object\|null | Style spec from encoder |

`decodeDGFMesh(buffer)` returns:

| Field | Type | Description |
|-------|------|-------------|
| `positions` | Float32Array | Vertex positions (x, y, z on unit sphere) |
| `cellIndices` | Float32Array | Vertex → cell index mapping |
| `extrudeFlags` | Float32Array | 0.0 = base, 1.0 = top |
| `indices` | Uint32Array | Triangle indices |
| `vertexCount` | number | Total vertices |
| `indexCount` | number | Total indices |
| `cellCount` | number | Number of cells in mesh |
| `cellIds` | BigUint64Array | Cell IDs for dataset remapping |

### Key Implementation Files

- **SDK Encoder**: `lib/packages/data-sdk/src/encoders/DGFlexEncoder.js`
- Generator: `scripts/exclusion-zone-sim-dg/generate-data.js`
- Decoder: `lib/packages/core/src/layers/DGFlexDecoder.js`
- Renderer (WebGPU): `lib/packages/core/src/layers/DGFlexRendererGPU.js`
- Renderer (WebGL2): `lib/packages/core/src/layers/DGFlexRenderer.js`
- Sharded Loader: `lib/packages/core/src/layers/ShardedDGFlexLoader.js`
- Shaders: `lib/packages/core/src/layers/shaders/dgflex.wgsl`, `dgflex.vert`, `dgflex.frag`
- Layer Integration: `lib/packages/core/src/layers/LayerManager.js` (type `'dgf'`)
- Symbology: `lib/packages/core/src/ui/H3SymbologyDialog.js` (shared with H3F)
