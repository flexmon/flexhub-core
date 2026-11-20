# Flex Format Family: Common Technical Architecture & Foundations

The Flex binary format family is a unified suite of open columnar data formats engineered for high-velocity streaming ingestion, coordinatorless analytical SQL queries, zero-copy data science workflows, and real-time GPU-accelerated visualization. Rather than relying on separate data models for storage, computation, and network transport, all Flex formats share an identical underlying foundation: Apache Arrow in-memory arrays, framed on disk within a self-describing binary shard container — **`SHD4`** ([shd4.md](shd4.md)), which stores the Arrow buffers themselves, 64-byte aligned — and addressed deterministically via lightweight manifest contracts.

---

## 1. System Overview & The Contiguous Arrow Memory Model

The Flex format family is designed around a single architectural constraint: maintaining an identical, 64-byte cache-aligned Apache Arrow memory layout across streaming ingestion, persistence storage, query execution, and client visualization.

By preserving this in-memory columnar structure across all pipeline stages, data moves directly between network buffers, storage, CPU vector registers, and GPU pipelines without intermediate row materialization or serialization:

```
┌─────────────────────────────────────────────────────────────────────────────────────────────┐
│                              The Unified Flex Memory Bus                                    │
│                                                                                             │
│  [Network Ingestion]           [Analytical Database]            [Client / WebGPU]           │
│   FlexStream Engine             FlexDB Query Engine              PyFlex / Browser UI        │
│          │                               │                               │                  │
│          ▼                               ▼                               ▼                  │
│  ┌───────────────────────────────────────────────────────────────────────────────────────┐  │
│  │                    Contiguous 64-Byte Aligned Apache Arrow Slab                       │  │
│  │                                                                                       │  │
│  │  ┌───────────────┬───────────────┬───────────────────────────────┬─────────────────┐  │  │
│  │  │  Epoch Array  │ Entity Indices│  Dictionary Codes (UInt32)    │ Metrics (Float) │  │  │
│  │  │  (Int64 / s)  │  (UInt64 H3)  │  (Zero-copy interned strings) │ (SIMD Aligned)  │  │  │
│  │  └───────────────┴───────────────┴───────────────────────────────┴─────────────────┘  │  │
│  └───────────────────────────────────────┬───────────────────────────────────────────────┘  │
│                                          │                                                  │
│                                          ▼ Encode / range-read                              │
│  ┌───────────────────────────────────────────────────────────────────────────────────────┐  │
│  │                         SHD4 Columnar Binary Shard (.shd4)                            │  │
│  │                     Commodity Cloud Storage (S3 / GCS / NVMe)                         │  │
│  └───────────────────────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────────────────┘
```

1. **Streaming Ingestion:** Inbound wire payloads are decoded once by `FlexStream` into 64-byte cache-aligned Arrow columnar arrays.
2. **Storage Persistence:** The shard writer serializes each Arrow column into one shard file per window. `SHD4` writes the column's Arrow buffers (validity, offsets, values, children), each 64-byte aligned and stored uncompressed without column-level compression, so the on-disk bytes match the in-memory Arrow layout directly.
3. **Analytical Execution:** Analytical engines (`FlexDB`), embedded libraries (`PyFlex`) and the browser engine (`flexdb-wasm`) range-read only the columns a query needs and decode them straight into Arrow arrays without intermediate row reconstruction or decompression memory inflation. Raw buffers are used directly in place; nothing is re-encoded.
4. **Client Visualization:** Contiguous coordinate and attribute buffers are transferred directly over PCIe into GPU vertex and texture buffers via DMA, enabling 60 FPS interactive rendering without client-side CPU geometry triangulation.

---

## 2. The `SHD4` Binary Shard Container & Header Specification

All formats in the Flex family are packaged inside the **`SHD4`** binary shard container. This section summarises the container and how engines use it; the byte-level specification (buffer order per type, codec rules, reading and writing) is [shd4.md](shd4.md). The format design reflects three deliberate systems choices:

1. **Self-Describing Schema at Offset Zero:** A central design decision in any file format is where to place metadata. Placing metadata at the end of a file (in a trailer) requires writers to buffer column offsets until all data pages are flushed, and forces readers on high-latency cloud storage to issue an extra request to locate the trailer. `SHD4` instead positions its header at offset `0x00`. Because a streaming engine flushes batches of a predetermined row count and column structure, it can write the schema upfront. A reader can therefore fetch the magic preamble, the full schema, and the column catalog from the start of the file before touching any column data (flex-format's reader does this with two small range reads; see §2.4).
2. **Explicit, Relative Offsets:** Every column records its span (`offset`, `length`) relative to the data section, and every buffer its position relative to its column. Offsets do not depend on the header's own length, so a writer can lay out the data section first and emit the header in front of it, and one range read fetches a whole column.
3. **Arrow Buffers, Not a Custom Encoding:** Each column is stored as the buffers of its Arrow array — validity bitmap, offsets, values, children (a dictionary's values are its child) — each starting on a 64-byte boundary and stored uncompressed without column-level compression. Storing column data raw eliminates decoder memory inflation, allowing direct in-place zero-copy slicing. A validity bitmap is stored whenever a node has nulls, so nulls survive for every type.

---

### 2.1 Preamble & File Layout

Every `.shd4` file begins with an 8-byte fixed binary preamble, followed by the JSON header, zero padding to the next 64-byte boundary, and the data section:

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       'S'     |      'H'      |      'D'      |      '4'      | Magic (4 bytes)
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          header_len                           | Little-Endian u32
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
:              UTF-8 JSON Header (header_len bytes)             : Variable Length
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
:            Zero padding to the next multiple of 64            :
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
:     Data section: columns, each buffer 64-byte aligned        : Remaining Bytes
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

#### Field-Level Preamble Specification

| Byte Range | Field Name | Data Type | Encoding / Byte Order | Valid Values / Constraints | Systems Description |
|:---:|:---|:---:|:---:|:---|:---|
| `0x00 .. 0x03` | `magic` | `[u8; 4]` | ASCII | `[0x53, 0x48, 0x44, 0x34]` (`b"SHD4"`) | Container identifier. Readers identify a shard by its magic and header `version`, never by its file name or manifest. |
| `0x04 .. 0x07` | `header_len` | `u32` | 32-bit Little-Endian Integer | Any `u32` | The exact byte length of the UTF-8 JSON header immediately following the preamble. |

The data section starts at $\text{data\_start} = \lceil (8 + \text{header\_len}) / 64 \rceil \times 64$.

---

### 2.2 Embedded Header Specification

Immediately following the preamble, the container embeds a UTF-8 JSON header, deserialized into `shard_v4::ShardV4Header` (`crates/flex-format/src/shard_v4.rs`). The optional fields (`bloom_filter`, `bloom_fp_rate`, `struct_groups`) are omitted from the JSON when unset; inside a node, `null_count` is omitted when 0, `validity` when the node has no nulls, and `buffers`/`children` when empty:

```json
{
  "version": 4,
  "epoch_count": 60,
  "entity_count": 48200,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 312,
  "columns": [
    {
      "name": "entity_id",
      "data_type": "u_int64",
      "nullable": false,
      "offset": 0,
      "length": 385600,
      "node": { "len": 48200, "buffers": [[0, 385600]] }
    },
    {
      "name": "throughput_mbps",
      "data_type": "float32",
      "nullable": true,
      "offset": 385600,
      "length": 7911232,
      "node": { "len": 2892000, "null_count": 1740,
                "validity": [0, 66816, 1, 361500],
                "buffers": [[66816, 7844416, 1, 11568000]] }
    }
  ]
}
```

#### Header Field Reference (`ShardV4Header`)

| Field | JSON Type | Rust Type | Optionality / Default | Systems Rationale & Description |
|:---|:---:|:---:|:---:|:---|
| `version` | `number` (u32) | `u32` | Mandatory | Always `4`. Readers reject other values, so a future layout change bumps it. |
| `epoch_count` | `number` (u32) | `u32` | Mandatory | The number of discrete temporal epochs contained in the shard; `0` for a base (static) shard. |
| `entity_count` | `number` (u32) | `u32` | Mandatory | Entities per epoch. A temporal column holds `epoch_count × entity_count` rows, epoch-major: row `e × entity_count + i` is entity `i` in epoch `e`. |
| `arrow_schema` | `string` | `String` | Mandatory | Base64 of the LZ4 block-compressed Arrow IPC `Schema` flatbuffer: one field per physical column, in column order, giving each column's exact Arrow type. |
| `arrow_schema_len` | `number` (u64) | `u64` | Mandatory | Decompressed size of that flatbuffer. |
| `columns` | `array` | `Vec<ColumnV4Header>` | Mandatory | One entry per physical column, in file order. |
| `bloom_filter` | `string` | `Option<String>` | Optional (`skip_serializing_if = "Option::is_none"`) | Base64-encoded Bloom filter bitset of message tokens, written by `LogFlex` (`encode_shard_v4_with_bloom`). Intended for skipping whole shards during token-containment queries (`CONTAINS "FATAL"`) without reading column data; no reader in this repository consults it yet. |
| `bloom_fp_rate` | `number` | `Option<f64>` | Optional (`skip_serializing_if = "Option::is_none"`) | Designed false-positive probability of the embedded Bloom filter (typically $0.01$). |
| `struct_groups` | `array` | `Vec<StructGroup>` | Optional (`default, skip_serializing_if = "Vec::is_empty"`) | Structural mapping rules for shredded nested structures (`List<Struct<..>>`), allowing parallel flat list columns to be reconstituted into logical struct arrays. |

#### Column Field Reference (`ColumnV4Header`)

| Field | JSON Type | Rust Type | Description |
|:---|:---:|:---:|:---|
| `name` | `string` | `String` | Physical column identifier (e.g., `_epoch`, `h3_index`, `signal_noise_ratio`, `message.template_id`). |
| `data_type` | `string` | `FlexDataType` | Flex type name (e.g., `float32`, `u_int64`, `dict_string32`, `list_float32`, `polygon`; §3), so tools and non-Arrow readers can decode without `arrow_schema`. |
| `nullable` | `boolean` | `bool` | The source Arrow field's nullability flag, as declared by the writer. |
| `offset`, `length` | `number` (u64) | `u64` | The column's span, relative to the data section. One range read fetches the whole column. |
| `node` | `object` | `NodeV4` | The column's Arrow `ArrayData` tree: `len`, `null_count`, `validity`, `buffers`, `children`. Columns may have different lengths (e.g. a per-entity id next to per-epoch values); each node records its own `len`. |

Each buffer is standardly `[offset, len]` (stored raw/uncompressed); its `offset` is relative to the column and lands on a 64-byte boundary in the file. (The extended form `[offset, len, codec, raw_len]` is reserved for legacy format compatibility).

#### Struct Group Field Reference (`StructGroup`)

| Field | JSON Type | Rust Type | Description |
|:---|:---:|:---:|:---|
| `name` | `string` | `String` | Logical struct column name (e.g., `metrics`). |
| `members` | `array` of `string` | `Vec<String>` | Ordered array of physical flat list columns comprising the struct (e.g., `["metrics.sym_rate", "metrics.band"]`). |

---

### 2.3 Column Offset Math & In-Memory Index Compilation

A column's absolute position is its header `offset` plus the start of the data section, and each buffer's absolute position adds the buffer's own offset:

$$\text{ColumnStart}_i = \text{data\_start} + \text{offset}_i \qquad \text{BufferStart} = \text{ColumnStart}_i + \text{buffer.offset}$$

```
Byte Offset
0x00        ┌────────────────────────────────────────────────────────┐
            │ Magic: b"SHD4" (4 bytes)                               │
0x04        ├────────────────────────────────────────────────────────┤
            │ header_len (4 bytes, Little-Endian)                    │
0x08        ├────────────────────────────────────────────────────────┤
            │ UTF-8 JSON Header (header_len bytes) + zero padding    │
data_start  ├────────────────────────────────────────────────────────┤ ◄── 64-byte boundary
            │ Column 0: validity? │ buffers… │ children…             │ ◄── data_start + offset_0
            ├────────────────────────────────────────────────────────┤
            │ Column 1: each buffer on a 64-byte boundary            │ ◄── data_start + offset_1
            ├────────────────────────────────────────────────────────┤
            │ ...                                                    │
EOF         └────────────────────────────────────────────────────────┘
```

When an engine parses the header via `flex_format::shard::read_shard_index()`, it compiles it into an in-memory `ShardIndex`, whose columns carry absolute offsets and the Arrow field and buffer tree each needs to decode:

```rust
pub struct ShardIndex {
    pub version: u32,          // 4
    pub epoch_count: u32,
    pub entity_count: u32,
    pub header_size: usize,    // data_start
    pub columns: Vec<ShardColumnInfo>,
    pub struct_groups: Vec<StructGroup>,
}

pub struct ShardColumnInfo {
    pub name: String,
    pub data_type: FlexDataType,
    pub nullable: bool,
    pub offset: u64,                           // absolute start of the column's span
    pub compressed_len: u32,                   // span length (stored bytes)
    pub decompressed_len: u32,                 // sum of the decoded buffer sizes
    pub v4: Option<Arc<shard_v4::ColumnV4>>,   // Arrow field + buffer tree
}
```

---

### 2.4 Cloud Object Storage Selective Fetching Protocol

Because every column's span is fully established after reading the header, readers can retrieve individual columns via standard **HTTP `Range` requests** without downloading the entire shard.

#### Header Read
`read_shard_index()` reads the header with two range requests:
1. **Preamble:** `Range: bytes=0-7`. The reader checks bytes `0..4` for `b"SHD4"` and reads `header_len` from bytes `4..8`.
2. **Header:** `Range: bytes=8-{7 + header_len}` fetches the JSON header; the reader decompresses `arrow_schema` and computes the column index.

FlexDB caches parsed indexes (`cache.rs` `read_shard_index`), so repeated queries against a shard skip both reads. Because the header sits at offset zero, a reader could instead fetch a speculative prefix (e.g. `Range: bytes=0-4095`) and parse the header in one round trip whenever it fits; the flex-format reader does not do this today.

#### Selective Column Fetching
Once the index is built, queries requesting a projection of columns (e.g., `SELECT entity_id, throughput_mbps`) issue one byte-range request per wanted column (`load_columns_selective_with_index`):

$$\text{HTTP GET } \text{Range: bytes}=\text{offset} - (\text{offset} + \text{length} - 1)$$

`decode_column_payload` then rebuilds the column's Arrow array from its span: compressed buffers are decompressed into new buffers of `raw_len` bytes; raw buffers are zero-copy slices of the span when the whole column is stored raw (if any buffer is compressed, the raw ones are copied too, so the decoded array doesn't keep the compressed span alive).

FlexDB's storage layer has a helper that coalesces adjacent ranges (`FlexStore::read_ranges_coalesced`), but the shard column loaders do not use it; each column is its own request.

---

### 2.5 Header Invariants and Schema Evolution Rules

1. **Fixed Preamble:** The preamble is exactly 8 bytes; the JSON header follows it directly, and zero padding after the header brings the data section to a 64-byte boundary.
2. **Deterministic Endianness:** `header_len` and all binary buffers are Little-Endian (IEEE 754 / LE integer standard).
3. **64-Byte Alignment:** Every buffer starts on a 64-byte boundary in the file (`data_start + column.offset + buffer.offset` is a multiple of 64), which satisfies Arrow's alignment requirement for every element type.
4. **Graceful Schema Evolution via `Unknown` Fallback:** If a newer encoder introduces a new `data_type` name, older readers match the unknown string against `FlexDataType::Unknown` (`#[serde(other)]`) instead of failing to parse the header. The column itself is decoded from its Arrow type in `arrow_schema`.
5. **Additive Metadata:** Optional header fields (`struct_groups`, `bloom_filter`, `bloom_fp_rate`) use Serde skipping annotations (`skip_serializing_if`), so shards that do not use these features omit them entirely.
6. **Bounds Checking:** The whole-file reader (`read_flex_base`) checks each wanted column's span against the buffer length and rejects truncated files. The range-read path (`read_shard_index`) does not check the file length up front; a truncated column surfaces when that column is read and decoded (short range read, or a buffer extending past the column's span).

---

### 2.6 Reading and Writing Shards

**Reading.** The format-neutral reader API is `flex_format::shard`: `read_shard_index`, `load_column(s)_selective` and their `_with_index` variants, `decode_column_payload`, and `read_flex_base` (a whole in-memory shard, optionally projected — used for base files and local files). FlexDB, PyFlex, flexdb-wasm and the MFB/H3F/GFB/DGF base readers are built on these. Globe Trotter's data-sdk has its own JS reader (`ShardV4Decoder.js`) that works from each column's `data_type` and node tree without decoding `arrow_schema`.

**Writing.** `flex_format::shard::encode_shard(batch, epoch_count, entity_count, ShardVersion::default())`, `encode_record_batch(batch, declared_columns)` (coerce to declared types, one-epoch shard) and `encode_multi_epoch_shard` (transpose per-epoch batches into one multi-epoch shard) write SHD4 with uncompressed raw column buffers, and `ShardVersion::default().extension()` and `FlexFormat::extension()` return `"shd4"`. For codec control, call `encode_shard_v4`, `encode_shard_v4_with_bloom` or `encode_shard_v4_columns` (columns of different lengths) with `EncodeOptionsV4 { codec: CodecPolicy, zstd_level }`: `CodecPolicy::None` stores column buffers uncompressed without column-level compression, which is the standard production setting to eliminate decoder memory inflation. FlexStream writes `.shd4` shards (`output.shard_format` defaults to `shd4`) and names its live, merged and late shard files `*.shd4` in the manifest `filePattern`s; LogFlex writes `{pipeline}-w{window_start}.shd4`.

---

## 3. The Universal Columnar Type System (`FlexDataType`)

The Flex format family supports a standardized type system (`FlexDataType`) that maps directly to primitive Apache Arrow array structures:

| Category | Type Identifier | Physical Bit-Width | In-Memory Arrow Representation | Description |
|---|---|:---:|---|---|
| **Scalar Primitives** | `float32`, `float64` | 32 / 64 bits | `Float32Array`, `Float64Array` | IEEE 754 floating-point metrics (speed, latency, power). |
| | `int8` .. `int64` | 8–64 bits | `Int8Array` .. `Int64Array` | Signed two's complement integers. |
| | `u_int8` .. `u_int64` | 8–64 bits | `UInt8Array` .. `UInt64Array` | Unsigned integers (including 64-bit H3 cell indices). |
| | `boolean` | 1 bit | `BooleanArray` | Bit-packed boolean values. |
| | `utf8` | Variable | — | Reserved. The encoder writes Arrow `Utf8` columns as `dict_string32`. |
| **Categorical Dictionaries** | `dict_string` | 16 bits | `DictionaryArray<UInt16Type, StringArray>` | Low-cardinality categorical strings (up to 65,535 entries). |
| | `dict_string32` | 32 bits | `DictionaryArray<UInt32Type, StringArray>` | High-cardinality strings (callsigns, URLs, message templates). |
| | `dict_list_float16` | 32 bits | `DictionaryArray<UInt32Type, FixedSizeList<Float16, 384>>` | Fixed-size 384-dimensional $f16$ neural vector embeddings. |
| **Temporal Types** | `timestamp_s`, `_ms`, `_us`, `_ns` | 64 bits | `Timestamp(TimeUnit, Some("UTC"))` | Epoch timestamps at second, millisecond, microsecond and nanosecond precision. |
| **Repeated Lists** | `list_int8` .. `list_float64`, `list_boolean`, `list_string`, `list_timestamp_s` .. `_ns` | Variable | `ListArray` | Contiguous child arrays indexed via 32-bit offset buffers. |
| **GeoArrow Geometry** | `polygon` | Variable | `List<List<FixedSizeList<Float64, 2>>>` | OGC-compliant GeoArrow polygon geometries. |
| | `multi_polygon` | Variable | `List<List<List<FixedSizeList<Float64, 2>>>>` | Multi-part polygon geometries. |

### Shredded Struct Representation (`StructGroup`)
To maintain zero-copy compatibility without introducing complex nested structures into physical disk blocks, complex `List<Struct<A, B>>` types are shredded into parallel flat list columns sharing identical offset buffers:
- A logical struct `metrics: List<{rate: Float32, band: String}>` is physically serialized as two flat list columns: `metrics.rate` and `metrics.band`.
- The `struct_groups` header attribute records the parent-child relationship:
  ```json
  { "name": "metrics", "members": ["metrics.rate", "metrics.band"] }
  ```
- Downstream readers reconstruct the logical struct array in memory in $O(1)$ time by binding the existing Arrow array pointers to a parent struct descriptor.

---

## 4. The Base / Shard Separation Pattern

A foundational design invariant across the spatial and entity-tracking formats (`H3Flex`, `GeoFlex`, `DGFlex`) is the physical separation of **invariant spatial geometry** from **dynamic temporal observations**:

$$\text{Dataset} = \text{Base File } (\text{Invariant Reference Frame}) \;+\; \sum_{t=1}^{T} \text{Shard Files } (\text{Dynamic Metric Observations})$$

```
Base File (.base) ── Written ONCE at pipeline initialization
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  - Spatial Geometry: Hexagon coordinates, polygon vertices, boundary meshes            │
│  - Entity Identifiers: Sorted list of active H3 indices, MAC addresses, device IDs     │
│  - Pre-Computed GPU Meshes: Triangle index buffers (12 triangles per H3 cell)          │
└────────────────────────────────────────────────────────────────────────────────────────┘

Temporal Shard (.shd4) ── Emitted continuously by FlexStream (every 60 s by default)
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  - Temporal Bounds: [window_start_epoch, window_end_epoch]                             │
│  - Metric Arrays: Dense, aligned arrays of float/int metrics ordered by entity ID      │
│  - State Flags: Dynamic presence bitmasks, status codes, delta-packed coordinates      │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

### 4.1 Structural Decoupling & Lifecycle Mechanics
Spatial reference coordinates, polygon boundary vertices, and pre-tessellated mesh indices are statically defined at initialization time and persisted once in `{table}.base`, itself an SHD4 shard file with `epoch_count: 0` (optionally whole-file gzipped with a `.gz` suffix, e.g. `{name}_base.mfb.gz`, which readers unwrap). Subsequent temporal shards omit coordinate structures entirely:
- **Topology Isolation:** Shards record strictly scalar telemetry values, status bitmasks, and presence flags indexed by the sorted entity identifiers established in the base mesh.
- **Client Cache Lifecycle:** Visualizers and query engines load and cache the base geometry once in GPU VRAM or host memory. Temporal epoch transitions stream only the compact numeric shards (~6–18 bytes per entity), enabling sub-50 ms temporal scrubbing across multi-epoch ranges.

---

## 5. Deterministic Temporal Addressing & The Manifest Contract

In distributed data architectures, discovering which files fall within a query's time range commonly requires either querying a centralized catalog database or scanning storage prefixes with directory listing operations. In high-velocity streaming environments, both approaches introduce operational friction: centralized catalogs become contention bottlenecks under continuous concurrent commits, while cloud object store listing operations introduce multi-second latencies.

Flex datasets eliminate these discovery bottlenecks through a self-contained, lightweight contract: `{table}.manifest.json`.

```json
{
  "format": "mfb-streaming",
  "version": 2,
  "pipeline": "network-telemetry",
  "table": "interface_metrics",
  "entityCount": 48200,
  "entityKey": { "name": "interface_id", "type": "uint64" },
  "base": "interface_topology.base",
  "live": {
    "epochInterval": 60,
    "ttl": "168h",
    "filePattern": "interface_metrics-w{window_start}.shd4"
  },
  "columns": [
    { "name": "octets_rx", "type": "uint64", "temporal": true },
    { "name": "octets_tx", "type": "uint64", "temporal": true },
    { "name": "errors", "type": "uint32", "temporal": true }
  ]
}
```

Readers do not use the `filePattern` extension to pick a decoder — they identify a shard by its magic and header `version` (§2.1). See [flex-manifest-architecture.md](flex-manifest-architecture.md) for the full manifest contract.

### Deterministic $O(1)$ Partition Pruning
Given an analytical query filtering on a time window $[t_{\text{start}}, t_{\text{end}}]$, any query engine or client runtime evaluates the manifest's `epochInterval` and calculates the exact list of required shard files mathematically:

$$\text{ShardID}(t) = \left\lfloor \frac{t}{\text{epochInterval}} \right\rfloor \times \text{epochInterval}$$

$$\text{ShardList} = \left\{ \text{filePattern}(w) \;\middle|\; w = \text{ShardID}(t_{\text{start}}), \dots, \text{ShardID}(t_{\text{end}}) \right\}$$

This mathematical mapping yields two significant operational properties:
1. **Decoupled Autonomous Commits:** Ingestion engines (`FlexStream`) commit new shard files continuously using deterministic file paths without acquiring catalog write locks or coordinating through a centralized metastore.
2. **Zero Storage Directory Scans:** Query engines (`FlexDB`, `PyFlex`) compute shard URLs in $O(1)$ time directly from the query bounds, issuing targeted `GET` requests without ever calling slow object storage prefix listings (`list_objects`).

---

## 6. MetricFlex (`.mfb`): The Foundational Baseline Format

**MetricFlex (MFB)** is the pure, geometry-free columnar time-series format that serves as the baseline archetype for the entire Flex family. All other formats (`H3Flex`, `GeoFlex`, `DGFlex`, `LogFlex`) inherit MFB's physical memory layout, `SHD4` container framing, and manifest addressing, extending it with domain-specific spatial or neural topologies.

### 6.1 Characteristics of MetricFlex
- **Pure Metric Storage:** Strips all spatial geometry and coordinate overhead, maximizing storage density for dense scalar telemetry (network counters, server hardware metrics, financial tickers).
- **Contiguous Column Alignment:** Slices of time-series observations are laid out as contiguous primitive arrays ordered by `[epoch × entityCount]`.
- **Hardware SIMD Utilization:** Decoded column arrays are Arrow buffers aligned to CPU cache lines (64 bytes; the stored SHD4 buffers are 64-byte aligned on disk too), allowing compiler auto-vectorization and hand-tuned SIMD kernels to evaluate filter predicates and aggregations at register speeds.

---

## 7. The Flex Format Family: Architectural Derivations

The specialized formats in the Flex family build upon the foundational `MetricFlex` architecture by adding domain-specific spatial indexing, trajectory kinematics, or neural vector semantics:

```
                              ┌────────────────────────────────────────┐
                              │           MetricFlex (.mfb)            │
                              │     The Foundational Base Format       │
                              │ - SHD4 Shard Container                 │
                              │ - Apache Arrow 64-Byte Aligned Slabs   │
                              │ - Deterministic Manifest Addressing    │
                              │ - Inline Dictionary Compression        │
                              └───────────────────┬────────────────────┘
                                                  │
                ┌─────────────────────────────────┼─────────────────────────────────┐
                │                                 │                                 │
                ▼                                 ▼                                 ▼
   ┌─────────────────────────┐       ┌─────────────────────────┐       ┌─────────────────────────┐
   │     H3Flex (.h3f)       │       │      GeoFlex (.gfb)     │       │      DGFlex (.dgf)      │
   │ Hexagonal Grid System   │       │ Dynamic Entity Tracks   │       │ Arbitrary Polygonal Mesh│
   │ - 64-Bit H3 Cell Index  │       │ - Delta Packing (dX,dY) │       │ - DGGRID / ISEA Grids   │
   │ - Bit-Shift Hierarchy   │       │ - Kinematic Vectors     │       │ - Icosahedral Projection│
   │ - Pre-Computed GPU Mesh │       │ - GeoArrow Boundaries   │       │ - 3D Pillar Extrusions  │
   └─────────────────────────┘       └─────────────────────────┘       └─────────────────────────┘
                                                  │
                                                  ▼
                                     ┌─────────────────────────┐
                                     │      LogFlex (.shd4)    │
                                     │ Structured Log Telecom  │
                                     │ - AST Structural Masking│
                                     │ - dict_string32 Intern  │
                                     │ - R^384 ONNX Embeddings │
                                     │ - Embedded Bloom Filter │
                                     └─────────────────────────┘
```

### Derivation Summary Matrix

All recurring time-series shards across all five formats use the **`.shd4`** binary container. Formats declare their data model in manifests, with optional external reference bases (`.base`) and GPU meshes (`.h3f.gz`, `.dgf.gz`) for spatial workloads:

| Format | Shard Container | Manifest Code | Domain Specialization & Structural Extensions | Primary Use Cases | Reference Specification |
|---|:---:|:---:|---|---|---|
| **`MetricFlex`** | `.shd4` | `mfb-streaming` | Pure scalar columnar metrics; SIMD-aligned contiguous primitive arrays; zero geometry. | Server telemetry, network interface stats, IoT metrics. | [**MetricFlex Guide**](metricflex-binary-architecture.md) |
| **`H3Flex`** | `.shd4` | `h3f` / `h3flex-sharded` | Binds metric arrays to 64-bit Uber H3 cell indices (`u_int64`); optional pre-tessellated meshes in `.mesh` (`.h3f.gz`). | Cellular coverage heatmaps, ride-sharing demand, global gridded analytics. | [**H3Flex Specification**](h3flex-binary-architecture.md) |
| **`GeoFlex`** | `.shd4` | `gfb-streaming` | Coordinate delta packing ($dX, dY, dZ$); dynamic trajectory kinematics; GeoArrow native polygons. | Aircraft flight tracking, vehicle fleet telematics, dynamic geofences. | [**GeoFlex Specification**](geoflex-binary-architecture.md) |
| **`DGFlex`** | `.shd4` | `dgf` / `dgflex` | Equal-area discrete global grids (DGGRID / ISEA); arbitrary polygon mesh topologies; 3D extrusion buffers. | Atmospheric simulation models, environmental sensor grids, Voronoi parcels. | [**DGFlex Specification**](dgflex-binary-architecture.md) |
| **`LogFlex`** | `.shd4` | `logflex-streaming` | Structural AST template masking; `dict_string32` infinite interning; 384-dimensional $f16$ ONNX vector slots; embedded Bloom filters. | Cloud-native system logs, edge observability, sub-millisecond root-cause analysis. | [**LogFlex Specification**](logflex-binary-architecture.md) |
