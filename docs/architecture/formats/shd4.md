# SHD4 — Flex Shard Format

**Status:** implemented in `crates/flex-format` (`shard_v4.rs`). Every Flex writer produces it (FlexStream, FlexLog, pyflex, flex-format's encoders) and every reader reads it (FlexDB, pyflex, flexdb-wasm, Globe Trotter). 2026-10-10.

An SHD4 file holds one shard: a block of rows for one or more epochs, stored column by column. Its design in one table:

| | SHD4 |
|---|---|
| Layout | Header first: an 8-byte preamble, a JSON header, then the column data |
| Column bytes | Arrow buffers (validity, offsets, values, children), so a decoded column is a standard Arrow array |
| Nulls | A validity bitmap whenever a column has nulls, for every type; float null slots hold NaN |
| Compression | None for column data: raw 64-byte aligned Arrow buffers (column-level compression eliminated to prevent decoder memory inflation) |
| Alignment | Every buffer starts on a 64-byte boundary |
| Decode | Direct in-place pointer/slice at the bytes (zero-copy); no decompression buffer allocation |
| Selective reads | Each column is one contiguous span, so one range read fetches a column |

## 1. Why these choices

All measurements are native, single-threaded, Apple M-series.

| Shard | Rows | Size | Decode |
|---|---|---|---|
| airline revenue (sample) | 3.6M | 0.65 MB | 2.4 ms |
| aircraft tracks (sample, GFB) | 3.6M | 9.60 MB | 30 ms |
| Demand (sample, H3F) | 91.5M | 56.8 MB | 87 ms |

What decided the design:

- **Arrow buffers as the column bytes.** Decoding is then "point at the bytes", with no conversion or re-encoding step. A dictionary column is a child array of unique values plus integer keys, which is about as compact as a custom dictionary encoding.
- **Elimination of column-level compression.** Earlier format revisions supported per-buffer LZ4/ZSTD compression. However, decompressing column data in the decoder requires allocating separate, uncompressed destination buffers for every column. This caused substantial memory inflation in readers (FlexDB, PyFlex, Globe Trotter, flexdb-wasm) and defeated the true zero-copy promise. Column data buffers are therefore stored uncompressed as raw, 64-byte aligned Arrow buffers. Readers memory-map (`mmap`) or slice directly into the raw buffer, achieving true zero-copy execution with zero allocation overhead.
- **Wire and storage compression handled externally.** Where network transfer size matters (e.g., HTTP transfer to browser clients), standard transport-level compression (HTTP `Content-Encoding: gzip` or `br`) or cloud storage compression handles wire efficiency without forcing persistent in-memory decompression inflation.
- **Rejected options:**
  - *Column-level compression (LZ4/ZSTD)*: Inflated resident decoder memory and required intermediate buffer allocations.
  - *Byte shuffle* (Blosc-style): made files larger and decoding slower on this data.
  - *Arrow IPC per column*: a schema message per column (+19% on small shards), and cannot control buffer alignment directly.
  - *A plain Arrow IPC file*: reading one column needs custom footer parsing.
- **In the browser,** flexdb-wasm and Globe Trotter map or slice raw column buffers directly into WebAssembly memory and WebGPU vertex/texture buffers without CPU decompression loops.

## 2. File layout

```
offset 0   "SHD4"                      4 bytes
offset 4   header_len                  u32 little-endian
offset 8   header                      header_len bytes of UTF-8 JSON
           zero padding                to the next multiple of 64
data_start data section                columns, each starting on a 64-byte boundary
```

`data_start = ceil((8 + header_len) / 64) * 64`. Column offsets are relative to the data section and buffer offsets to their column, so writers can emit the header first.

A reader that only needs `epoch_count` or `entity_count` reads the preamble and the JSON header and stops.

## 3. Header

```json
{
  "version": 4,
  "epoch_count": 60,
  "entity_count": 1525828,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 512,
  "columns": [
    { "name": "demand_mbps", "data_type": "float32", "nullable": true,
      "offset": 0, "length": 53091904,
      "node": { "len": 91549680, "null_count": 12,
                "validity": [0, 2861056, 1, 11443710],
                "buffers": [[2861056, 50230848, 1, 366198720]] } }
  ],
  "bloom_filter": "<base64>", "bloom_fp_rate": 0.01,
  "struct_groups": [ { "name": "metrics", "members": ["metrics.sym_rate", "metrics.band"] } ]
}
```

| Field | Meaning |
|---|---|
| `version` | Always `4`. Readers reject other values. |
| `epoch_count` | Number of epochs in the shard; `0` for a base (static) shard. |
| `entity_count` | Entities per epoch. A temporal column holds `epoch_count × entity_count` rows, epoch-major: row `e × entity_count + i` is entity `i` in epoch `e`. |
| `arrow_schema` | Base64 of the LZ4 block-compressed Arrow IPC `Schema` flatbuffer: one field per physical column, in column order. It gives each column's exact Arrow type. |
| `arrow_schema_len` | Decompressed size of that flatbuffer. |
| `columns[]` | One per physical column, in file order. |
| `bloom_filter`, `bloom_fp_rate` | Optional. Base64 Bloom filter bytes and their false-positive rate (FlexLog writes one over message tokens). Omitted when absent. |
| `struct_groups` | Optional. A `List<Struct>` column is stored as one list column per member (`<column>.<member>`) and regrouped on read. Omitted when empty. |

### Column

| Field | Meaning |
|---|---|
| `name` | Physical column name. |
| `data_type` | Flex type name (`float32`, `u_int32`, `dict_string32`, `list_float64`, `polygon`, …; section 4), so tools and non-Arrow readers can decode without `arrow_schema`. |
| `nullable` | As declared by the writer. |
| `offset`, `length` | The column's span in the data section. One range read fetches the whole column. |
| `node` | The column's Arrow `ArrayData` tree. |

Columns may have different lengths, for example a per-entity `h3_cell_id` next to per-epoch values. Each node records its own `len`.

### Node

| Field | Meaning |
|---|---|
| `len` | Number of slots. |
| `null_count` | Omitted when 0. |
| `validity` | Buffer holding an LSB-first bitmap of `ceil(len/8)` bytes. Omitted when the node has no nulls. |
| `buffers` | The node's own buffers, in Arrow order (below). Offsets inside them start at 0. |
| `children` | Child nodes, in Arrow order. A dictionary's values are its single child. |

`buffers` and `children` are omitted when empty.

### Buffer

A buffer is a JSON array, standardly `[offset, len]` (stored raw):

- `offset` is relative to the column's `offset`, and `data_start + column.offset + offset` is a multiple of 64.
- The standard form `[offset, len]` means stored raw (`raw_len == len`). Column data is stored raw to avoid decoder decompression memory inflation.
- The extended form `[offset, len, codec, raw_len]` (codec `1` = LZ4 block format, codec `2` = ZSTD frame) exists for backwards compatibility with legacy compressed shards, but is avoided for column data in production pipelines.

## 4. Buffers per type

The column's Arrow type comes from `arrow_schema`; each flex type always decodes to the Arrow type below. Writers cast to that type before writing, keeping nulls.

| Flex type | Arrow type | Node buffers | Children |
|---|---|---|---|
| `int8`…`u_int64`, `float32`, `float64` | primitive | values (`len × width`) | — |
| `timestamp_s/ms/us/ns` | `Timestamp(unit, "UTC")` | values (i64) | — |
| `boolean` | `Boolean` | values bitmap (`ceil(len/8)`) | — |
| `dict_string` | `Dictionary(UInt16, Utf8)` | keys (u16) | values: `Utf8` (offsets i32, data) |
| `dict_string32` (plain Arrow `Utf8` is written as this) | `Dictionary(UInt32, Utf8)` | keys (u32) | values: `Utf8` |
| `dict_list_float16` | `Dictionary(UInt32, FixedSizeList(Float16, 384))` | keys (u32) | values → child `Float16` |
| `list_<t>` | `List(t)` | offsets (i32, `len + 1`) | one child of type `t` |
| `list_string` | `List(Utf8)` | offsets | `Utf8` child (offsets i32, data) |
| `polygon` | `List(List(FixedSizeList(Float64, 2)))` | offsets per level | nested lists, then `Float64` coordinates |
| `multi_polygon` | one more list level | offsets per level | as polygon |

Each node's validity, if present, comes before its buffers. Buffers appear in the order the node lists them, and children follow depth-first. Readers must use the offsets in the header, not assume adjacency.

**Float null slots hold NaN.** In a `float32` or `float64` column, writers put NaN in the values buffer at every null row; the validity bitmap is unchanged. Nulls are still defined by the validity bitmap, but a reader that looks only at the values (a zero-copy typed-array view, as Globe Trotter does) then sees "no data" instead of whatever the slot held. flex-format's encoder does this. Files from older writers may hold 0 in those slots, so a reader that exposes raw float values should fill NaN at null rows itself (flexdb-wasm does on ingest). Integer, boolean, timestamp and dictionary columns are unchanged: their null slots have no defined value.

## 5. Reading

1. Read 8 bytes. Check the magic is `SHD4`, then read `header_len` bytes of JSON.
2. Parse the header. Decompress and parse `arrow_schema`.
3. For each wanted column, range-read `data_start + offset` for `length` bytes.
4. Rebuild the node tree:
   - A raw buffer is a direct slice of the span. That is strictly zero-copy when the span is held in an aligned buffer; Arrow requires each buffer to be aligned for its element type, which the 64-byte layout guarantees. Because column data is stored raw, decoders point directly at the buffer slice without allocating decompression destination buffers or inflating memory.
   - For backwards compatibility, if a legacy shard buffer specifies a codec, it is decompressed into an allocated buffer of `raw_len` bytes.

In flex-format, the reader API is `flex_format::shard`:

- `read_shard_index` reads the preamble and header into a `ShardIndex`.
- `load_column_selective`, `load_columns_selective` (and their `_with_index` variants) range-read and decode columns; `decode_column_payload` decodes one column's span.
- `read_flex_base` decodes a whole in-memory shard, optionally projecting columns (base files, local files).

FlexDB, pyflex, flexdb-wasm and the H3F/GFB/MFB/DGF readers are built on these.

A reader without Arrow can skip `arrow_schema`: the column's `data_type` and node tree are enough. Globe Trotter's JS reader (`data-sdk/src/decoders/ShardV4Decoder.js`) works this way, mapping raw buffers directly into typed arrays plus a validity bitmap.

## 6. Writing

`flex_format::shard` has the writers:

- `encode_shard(batch, epoch_count, entity_count, ShardVersion::default())` encodes one shard with uncompressed raw column buffers.
- `encode_record_batch(batch, declared_columns)` coerces a batch to the declared column types and writes a one-epoch shard.
- `encode_multi_epoch_shard(epoch_batches, schema, cache)` transposes per-epoch batches into one multi-epoch shard.

`ShardVersion::default().extension()` is `"shd4"`, the file extension every writer uses. FlexStream writes `.shd4` shards (`output.shard_format` defaults to `shd4`), FlexLog writes `{pipeline}-w{window_start}.shd4`, and pyflex's `encode_shard(df, epoch_count, entity_count)` returns SHD4 bytes.

For codec control, call the SHD4 encoder directly:

- `encode_shard_v4(batch, epoch_count, entity_count, &EncodeOptionsV4::default())`
- `encode_shard_v4_with_bloom(batch, epoch_count, entity_count, bloom_bytes, fp_rate, &opts)`
- `encode_shard_v4_columns(columns, epoch_count, entity_count, bloom, &opts)` for columns of different lengths.

`EncodeOptionsV4 { codec: CodecPolicy::{None, Auto, Lz4, Zstd}, zstd_level: 1 }`:

- `None` stores column buffers raw and uncompressed. This is the production standard, eliminating decoder decompression memory inflation and enabling true zero-copy slicing.
- `List<Struct>` columns are split into one column per member and listed in `struct_groups`.

### Known size trade-off

`list_string` columns store their strings as `List(Utf8)`, so repeated strings inside lists are left to the codec to compress, and fast codecs compress tiny buffers less well than gzip. Small shards with many list-string columns are therefore larger than they could be. If that matters, a dictionary-encoded on-disk layout for list strings could be added as a new buffer layout without changing the decoded type.

## 7. Manifests and versioning

- Readers identify a shard by its magic and header `version`, never by its file name or manifest. A future layout change bumps `version`; readers reject versions they don't know.
- FlexStream's manifests carry no format field; the `.shd4` extension in `file_pattern` shows the format.
- Sharded base+shard manifests may set `"shardFormat": "v4"`. It doesn't choose the decoder, but Globe Trotter's MFB loader only treats `manifest.shards` as single-file shards when `shardFormat` is set.
