---
name: metricflex-format
description: MetricFlex Binary (MFB) format specification — geometry-free columnar metric data for real-time charting and tabular visualization, with entity tracking, dictionary encoding, manifest-based loading, and live streaming via FlexStream.
---

# MetricFlex Binary Format (MFB)

The MFB format stores **geometry-free** columnar metric data with optional entity tracking, dictionary encoding, and temporal attributes. Designed for streaming time-series metrics (revenue, efficiency, utilization) to charts and tables without geographic rendering overhead.

## Architectural Rules
When writing or modifying code that interacts with the MFB format (encoders, decoders, or tests), you MUST adhere to the following strict architectural rules:
1. **No Downcasting**: Never use `downcast_ref` (or upcasting) of any field anywhere in the encoders or decoders. Rely exclusively on native Arrow `ArrayData` buffer slicing.
2. **Shared Type Mapping**: Use the unified `flex_format::shard::FlexDataType` mapping (the in-memory `FlexType` and its Arrow conversion are in `common.rs`) that natively supports all standard database types. Do not invent distinct format-specific type enumerations.
3. **Zero Copy Architecture**: Memory evaluations must be strictly zero-copy. Map Arrow arrays directly to memory explicitly without duplicating intermediate buffer structures.
4. **No Memory Leaks**: Enforce strict memory safety. Bounds must be intrinsically safe and drop guarantees must be explicitly validated without arbitrary references dangling.

## When to use this skill

- Use this when generating MFB binary files for metric-only time-series data
- Use this when building streaming metric pipelines via FlexStream (Kafka → MFB → GCS)
- Use this when adding new chart data sources that don't need geographic rendering
- Use this when debugging MFB decoding or chart data adapter issues
- Use this when extending the MFBDecoder or MFBDataSource
- Use this when working with MFB streaming manifests and FlexDB schema discovery

## How to use it

### File Structure (SHD4)

MetricFlex is stored in the **SHD4** shard container, shared by every format (MFB, GFB, H3F, DGF). Byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md).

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

Each column buffer is stored uncompressed as a raw, 64-byte aligned Arrow buffer. Column-level compression is not applied to column data in the format to prevent decoder decompression memory inflation, enabling true zero-copy in-place array mapping. Validity bitmaps keep nulls for every type. Columns decode directly to standard Arrow types.

- **Read:** `flex_format::shard::read_shard_index`, `load_columns_selective*`, `decode_column_payload`, `read_flex_base`, `AsyncShardReader`. FlexDB, pyflex, flexdb-wasm and Globe Trotter read `.shd4` directly without decompression buffer allocation.
- **Write:** `flex_format::shard::encode_shard(&batch, epoch_count, entity_count, ShardVersion::Shd4)`. Column data is written raw without column-level compression (`CodecPolicy::None`). FlexStream and pyflex (`pyflex.encode_shard(df, epoch_count, entity_count)`) write SHD4.

### Self-Describing JSON Header

Unlike earlier binary formats (MFB1, MFB2) that relied on opaque byte structures and external manifests to discover column schemas, an SHD4 shard is **fully self-describing**:

```json
{
  "version": 4,
  "epoch_count": 1440,
  "entity_count": 83000,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 312,
  "columns": [
    { "name": "tail_id", "data_type": "u_int32", "nullable": false,
      "offset": 0, "length": 332000,
      "node": { "len": 83000, "buffers": [[0, 332000]] } },
    { "name": "revenue_usd", "data_type": "float32", "nullable": true,
      "offset": 332032, "length": 1289110,
      "node": { "len": 119520000, "buffers": [[0, 1289110]] } }
  ]
}
```

- `offset`/`length` give each column's span in the data section, so one range read fetches a column.
- `node` is the column's Arrow `ArrayData` tree: `len`, optional `null_count`/`validity`, `buffers` (`[offset, len]` raw 64-byte aligned Arrow buffers) and `children`.
- `arrow_schema` (base64 LZ4-compressed Arrow IPC schema) gives each column's exact Arrow type.
- Optional header fields: `bloom_filter` (base64) + `bloom_fp_rate`, and `struct_groups`.
- Columns may differ in length (a per-entity id next to per-epoch values).

### Standard vs Streaming Vocabulary

- **Global Base Shards**: Containing stationary schemas, global string dictionaries, entity identifiers (`entity_id`), and structural statics. The `epoch_count` is 0.
- **Temporal Epoch Streams**: Lightweight, high-frequency `.shd4` delta shards containing pure numeric attribute measurements aligned strictly index-to-index with a Global Base Shard (`entity_count` matches exactly).

### Type Codes

Canonical `data_type` strings parsed by the shard JSON header are shared across ALL formats (MFB, GFB, H3F, DGF):

| JSON `data_type` | Size (bytes) | TypedArray     | Rust Arrow Type |
|------------------|-------------|----------------|----------------|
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

Null lists and null elements are supported. Surfaced through all read projections (MFB, GFB, H3F, DGF). Defined in `flex-format/src/common.rs` (`FlexType::List*`) and `flex_format::shard::FlexDataType`.

`List<Struct<..>>` is supported and stored *shredded*: one ordinary `list_<type>`
column per struct member, named `{parent}.{member}`, plus a `struct_groups` entry
in the shard header recording the grouping. Readers that predate struct support
ignore `struct_groups` and see the flat member columns, which remain fully valid.
Struct members must themselves be flat list-encodable types, and a NULL struct
*element* inside an array is rejected at encode time.

In a streaming manifest a struct column is declared with `type: list_struct` and
a `fields` array listing each member:

```json
{
  "name": "metrics",
  "type": "list_struct",
  "temporal": true,
  "fields": [
    { "name": "sym_rate",  "type": "float32" },
    { "name": "band",      "type": "string"  },
    { "name": "slot_id",   "type": "int32"   }
  ]
}
```

FlexDB reads struct columns transparently: `load_columns_selective_with_index`
expands the wanted-hash set to include all member columns, loads them, and calls
`regroup_structs` to reassemble the shredded members back into a `List<Struct>`
Arrow array before returning. No schema changes are needed in FlexDB queries.

**Not** supported: nested lists (list-of-list), `FixedSizeList`, `LargeList`,
`STRUCT` outside an `ARRAY`, struct nested in struct.

### Per-Column Dictionaries

> [!CAUTION]
> **Per-column dictionaries are mandatory.** Each `dict_string` or `dict_string32` column carries its OWN dictionary inside its column span. There is NO shared global dictionary at the file level. This is essential for high-cardinality columns (e.g. MAC addresses, UUIDs) where different columns have completely disjoint term sets.

In SHD4 a dictionary column is an Arrow dictionary array:

| Flex type | Arrow type | Node buffers | Child |
|---|---|---|---|
| `dict_string` | `Dictionary(UInt16, Utf8)` | keys (u16) | values: `Utf8` (i32 offsets + data) |
| `dict_string32` (>65k terms; plain Arrow `Utf8` is written as this) | `Dictionary(UInt32, Utf8)` | keys (u32) | values: `Utf8` |

Null entries are marked in the node's validity bitmap.

**Decoder output:** `dictionaries` is a `Map<string, string[]|LazyDictionary>` keyed by column name. Each dict column has its own independent dictionary. `dict_string32` uses `LazyDictionary` for zero-copy lazy string resolution.

**Encoder pattern:** Pass dictionary per column via `encoder.addColumn(name, stringArray)` (auto-detects string arrays and builds per-column dictionary) or use `{ dictionary }` option for temporal enum data. The encoder embeds each dictionary in its column automatically.

### Attribute Columns

All columns generated by the shard encoders are directly extracted from the Arrow data layouts; SHD4 stores each Arrow buffer uncompressed and 64-byte aligned to ensure zero-copy in-place access without decoder memory inflation.

**Static columns:** `Float32Array[entityCount]`
**Temporal columns:** `Float32Array[epochCount × entityCount]` — epoch-major layout natively handled sequentially via the decoder mapping bounds.

### Manifest

Every MFB dataset requires a `*.manifest.json`.

**Single-file manifest:**
```json
{
  "format": "mfb",
  "version": 1,
  "entityCount": 76163,
  "epochCount": 1440,
  "epochInterval": 60,
  "startTimestamp": 1772496000,
  "columns": [
    { "name": "revenue_usd", "type": "float32", "temporal": true },
    { "name": "airline", "type": "enum32", "temporal": false }
  ],
  "entityKey": { "name": "tail_id", "type": "uint32" },
  "data": "airline_revenue.mfb"
}
```

**Sharded manifest** (FlexDB treats any `format` starting with `metricflex` or `mfb` as MFB):
```json
{
  "format": "metricflex-sharded",
  "shardFormat": "v4",
  "entityCount": 76163,
  "epochCount": 1440,
  "epochInterval": 60,
  "startTimestamp": 1772496000,
  "columns": [
    { "name": "revenue_usd", "type": "float32", "temporal": true },
    { "name": "airline", "type": "enum32", "temporal": false }
  ],
  "entityKey": { "name": "tail_id", "type": "uint32" },
  "base": "airline_revenue_base.mfb.gz",
  "shards": [
    { "epochs": [0, 59], "file": "airline_revenue_e0000-e0059.shard", "epochCount": 60 },
    { "epochs": [60, 119], "file": "airline_revenue_e0060-e0119.shard", "epochCount": 60 }
  ]
}
```

Manifest `type` strings go through `FlexType::from_type_str` (`common.rs`) when FlexDB builds a schema from manifest columns. Use `enum32` / `dict_string32` / `string` for strings: `from_type_str` does not know `enum`, and an unknown string falls back to `float32` with only a log warning. FlexDB reads the schema from `columns` (there is no `attributes` key). `shardFormat` is informational (`"v4"`); readers check each file's magic.

**Streaming manifest** (`format: "mfb-streaming"`) — written by FlexStream:
```json
{
  "format": "mfb-streaming",
  "version": 2,
  "pipeline": "level2-ipfix-usage-metrics-us",
  "table": "level2-ipfix-usage-metrics-us",
  "live": {
    "epochInterval": 60,
    "ttl": "1h",
    "filePattern": "level2-ipfix-usage-metrics-us-w{window_start}.shd4"
  },
  "merged": {
    "epochInterval": 3600,
    "ttl": "24h",
    "filePattern": "level2-ipfix-usage-metrics-us-merged-w{window_start}.shd4"
  },
  "columns": [
    { "name": "mt_mac", "type": "string", "temporal": false },
    { "name": "incoming_octets", "type": "int64", "temporal": true }
  ],
  "createdAt": "...",
  "updatedAt": "..."
}
```

The `columns` array provides the full schema with name, type, and temporal flag, enabling FlexDB `.schema` discovery without parsing binary files. The file-pattern prefix is the literal `{pipeline}-{table}` (just `{pipeline}` when the two are equal); `{window_start}` is the only placeholder. Files are SHD4 (`.shd4`). FlexStream does not write `shardFormat` into streaming manifests; FlexDB takes the file names from `live.filePattern`.

- **Base file**: Contains header, schema, dictionary, entity IDs, static columns (no temporal data, `epochCount = 0`)
- **Shard files**: Each contains temporal column data for a range of epochs

### YAML Config

In `globe-config.yaml`, MFB layers use `type: mfb` and point to the manifest:

```yaml
layers:
  - name: Airline Revenue
    type: mfb
    url: ./airline_revenue.manifest.json
    visible: true

charts:
  - name: Revenue by Airline
    type: barplot
    source: Airline Revenue        # matches layer name
    attribute: revenue_usd         # temporal column to aggregate
    groupBy: airline               # static ENUM16 column for categories
    aggregation: sum
    topN: 10
    position: top-right
    size: [420, 180]
    style:
      title: "Revenue (USD) by Airline — Top 10"
      xLabel: "Airline"
      yLabel: "Revenue (USD)"
      yScale: linear
      background: "rgba(4, 6, 12, 0.88)"
```

### MFBDataSource (Non-Rendering Layer Surrogate)

MFB layers don't render geometry — they provide data to charts. `MFBDataSource` acts as a renderer surrogate that exposes the same data shape (`temporalColumns`, `staticColumns`, `dictionary`, `featureCount`) that `ChartDataAdapter` expects.

```javascript
class MFBDataSource {
    constructor(decoded) {
        this.data = {
            ...decoded,
            cellCount: decoded.entityCount,
            featureCount: decoded.entityCount,
        };
    }
}
```

### Loading Flow

1. the rendering engine’s `loadConfig()` detects `type: 'mfb'` in config
2. Routes to `LayerManager.addMFBLayer(name, manifestUrl)`
3. `addMFBLayer` fetches manifest JSON, resolves `data`/`base` URL relative to manifest
4. **Single-file** (`format: "mfb"`):
   - Fetches binary (auto-decompresses `.gz` via `DecompressionStream`)
   - Decodes via `decodeMFB()` — two-pass column read (statics first, temporals second)
   - Creates `MFBDataSource` wrapper and registers as a layer
5. **Sharded** (`format: "metricflex-sharded"`):
   - Fetches and decodes base file (static columns only)
   - Instantiates `ShardedMFBLoader` for adaptive shard loading
   - Registers `shardedLoader` on the layer (same interface as GFB/H3F shard loaders)
   - The render loop calls `shardedLoader.updateForTime()` each frame
6. `ChartDataAdapter` reads the layer's data for chart rendering

### ShardedMFBLoader (Adaptive Shard Loading)

Mirrors `ShardedGFBLoader` — keeps only current + next shard in memory, evicts previous:

```javascript
class ShardedMFBLoader {
    constructor(baseData, manifest, shards, baseUrl)
    updateForTime(normalizedTime)  // Called per frame from render loop
    getCurrentData()               // Returns merged base + current shard data
    dispose()                      // Frees all shard data
}
```

**Key behaviors:**
- Loads shards on-demand as time advances
- Pre-fetches next shard for zero-stall transitions
- Evicts previous shard to maintain constant memory: `2 × shardSize + baseSize`
- Auto-decompresses `.gz` shard files via `DecompressionStream`

### Data Generation with SDK

Use `MetricFlexEncoder` from the TypeScript data SDK instead of raw binary manipulation:

```javascript
import { MetricFlexEncoder } from '../../lib/packages/data-sdk/src/index.js';

const encoder = new MetricFlexEncoder({
    entityCount: 83000,
    epochCount: 1440,
    epochInterval: 60,
    startTimestamp: Math.floor(new Date().setUTCHours(0, 0, 0, 0) / 1000),
});

encoder.setEntityIds('tail_id', entityIdUint32);
encoder.addColumn('airline', airlineStrings);                    // string[] → auto enum
encoder.addColumn('revenue_usd', revenueFloat32, { temporal: true }); // Float32Array

const { manifest, stats } = await encoder.encode({
    output: './public/data/revenue/',
    baseName: 'airline_revenue',
});
```

The SDK handles: header packing, schema encoding, dictionary writing, entity key encoding, column alignment, and manifest output.

See `docs/data-sdk-guide.md` for full API reference.

### Streaming Architecture (Live via FlexStream)

MFB streaming is live in production via FlexStream (Rust Kafka-to-MFB engine):

- **FlexStream writes 1-minute MFB shards** (`.shd4`) to GCS from Kafka topics
- **Streaming manifest** (`mfb-streaming` format): declares live/merged time grains, TTL, file patterns, and column schema
- **`flex-merge` binary** compacts 1-minute live shards into 1-hour merged files
- **TTL-based lifecycle**: live files expected within 1h, merged within 24h
- **FlexDB discovers streaming tables** by scanning `*.manifest.json` files with `mfb-streaming` format
- **Column schema in manifest**: `columns` array avoids needing to parse binary files for schema introspection

See the FlexStream README (`crates/flexstream/README.md`) for pipeline configuration details.

### Key Implementation Files

- **SDK Encoder**: `lib/packages/data-sdk/src/encoders/MetricFlexEncoder.js`
- Generator: `scripts/mobile-demand-sim/generate-mfb-data.js`
- Decoder: `lib/packages/core/src/layers/MFBDecoder.js`
- Data Source: `lib/packages/core/src/layers/MFBDataSource.js`
- **Sharded Loader**: `lib/packages/core/src/layers/ShardedMFBLoader.js`
- Layer Loading: `lib/packages/core/src/layers/LayerManager.js` (`addMFBLayer`)
- Config Routing: the rendering engine’s config router (`loadConfig` → `type: 'mfb'`)
- Chart Adapter: `lib/packages/core/src/charts/ChartDataAdapter.js` (`getBarPlotData`)
- Public API: `lib/packages/core/src/index.js` (exports `decodeMFB`, `MFBDataSource`)
