# LogFlex Binary Specification (Columnar Structured Logs & Neural Embeddings)

LogFlex (`.shd4`) is the columnar log telemetry and neural embedding derivation of the Flex format family. Engineered for high-velocity machine logs, container infrastructure telemetry, and autonomous root-cause analysis (RCA), LogFlex replaces centralized, disk-heavy inverted full-text search indexes with structural template masking, inline dictionary interning (`dict_string32`), on-device quantized neural vector embeddings, and header-embedded Bloom filters. It uses the **[`SHD4`](shd4.md)** shard container, the Apache Arrow column model, and manifest contracts defined in the [Flex Format Architecture](flex-format-architecture.md).

---

## 1. Columnar Structured Log Architecture

LogFlex treats machine and infrastructure log streams as strongly typed, columnar Arrow batches enriched with structural dictionary interning and high-dimensional neural vector embeddings:
- **Structural AST Masking & Template Interning:** Dynamic variable tokens (IPs, MACs, UUIDs, numbers) are masked at the edge into structural templates interned into an append-only dictionary array (`dict_string32`), achieving extreme token deduplication.
- **Embedded Dense Vector Semantics:** Generates 384-dimensional $f16$ embeddings for unique message templates via quantized local ONNX models, enabling semantic similarity and root-cause clustering without text indexing.
- **Header-Embedded Probabilistic Filters:** Embeds Base64-encoded Bloom filters directly in the `SHD4` header for sub-microsecond partition skipping during token containment searches (`CONTAINS`).
- **Decoupled Local Durability:** Employs an append-only Write-Ahead Log (`WalWriter`) to decouple synchronous edge ingestion from downstream neural inference and Arrow batch materialization.

> **Implementation status.** The FlexLog shard writer (`crates/flexlog/src/shard/mod.rs`, called from `pipeline.rs` and `agent.rs`) writes one SHD4 file per window, named `{pipeline}-w{window_start}.shd4`, with `epoch_count: 1` and `entity_count` equal to the row count. Its columns are fixed by `LogBatchBuilder::schema` (`batch/mod.rs`): `timestamp_ns`, `severity`, `host`, `process`, `namespace`, `pod`, `container`, `stream`, `message`, `signature` and `mask_args`. Two features described below are not in the shards it writes today:
> - **Embeddings:** there is no embedding column. The RCA daemon (`rca/daemon.rs`) embeds unique severity ≤ 3 signatures at analysis time, with BGE-small-en-v1.5 as `float32[384]` vectors by default (`embedding_method: bge`; a Jaccard bag-of-words embedder is the alternative). flex-format can store a `dict_list_float16` column, but FlexLog does not write one.
> - **Bloom filters:** the pipeline calls `encode_logflex_shard`, not `encode_logflex_shard_with_bloom`, so headers carry no `bloom_filter`. No FlexDB or PyFlex code reads `bloom_filter` to prune shards. Substring search uses FlexDB's dictionary-optimized `log_contains(message, term)` UDF.

---

## 2. Format Inheritance & Architecture

LogFlex directly inherits the shared foundation documented in [Flex Format Architecture](flex-format-architecture.md):

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          Common Foundation Inheritance                          │
│                                                                                 │
│  Inherited from flex-format-architecture.md:                                    │
│  - SHD4 Container: b"SHD4" magic, LE u32 header len, JSON header, 64-byte       │
│    aligned Arrow buffers stored uncompressed without column compression         │
│  - Manifest Addressing: O(1) mathematical partition pruning via manifest.json   │
│  - Selective I/O: HTTP Range requests from per-column offsets in the header     │
│  - MetricFlex Foundation: Contiguous scalar telemetry arrays                    │
│                                                                                 │
│  LogFlex Specializations:                                                       │
│  1. AST Structural Template Masking & Infinite Dictionary Interning (dict_string32)
│  2. On-Device Quantized ONNX Neural Vector Embeddings (DictListFloat16 in R^384)│
│  3. Embedded Bloom Filters in the SHD4 Header for Sub-Microsecond Skipping      │
│  4. Decoupled Ingest Pipeline with Local Write-Ahead Log (WAL) Coordination     │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Structural Masking & Infinite Dictionary Interning

Within any single time window, system logs exhibit extreme structural repetition. High-cardinality dynamic fields (timestamps, IP addresses, MAC addresses, port numbers, UUIDs) are embedded inside invariant static message templates.

### 3.1 Regex AST Tokenization & Masking
As raw log lines enter the ingestion agent (`flexlog-agent`), dynamic variable tokens are structurally masked when a masking engine is configured (`crates/flexlog/src/parser/masking.rs`):
- Numerical values $\to$ `<NUM>`
- IP addresses $\to$ `<IP>`
- MAC addresses $\to$ `<MAC>`
- UUID strings $\to$ `<UUID>`
- Timestamp strings $\to$ `<DATE>`

For example, the raw log line:
```
2026-03-15T12:00:01Z [ERROR] Failed to establish BGP peering session with 192.168.1.1 on port 179: connection reset
```
is structurally normalized to:
```
<DATE> [ERROR] Failed to establish BGP peering session with <IP> on port <NUM>: connection reset
```

### 3.2 In-Memory Dictionary Table (`dict_string32`)
The normalized template string is stored once in an in-memory dictionary table. In the underlying Arrow `RecordBatch`, the message column is encoded as a 32-bit unsigned integer pointer (`dict_string32`). 

- **Storage Compression:** When an identical error recurs 50,000 times during an incident, it consumes a single string allocation in the dictionary and 50,000 4-byte integers in the columnar array, yielding an immediate **6× to 15× compression ratio** in memory before secondary compression.
- **SIMD Filter Execution:** Analytical queries filtering on a message template (e.g., `WHERE message = '...'`) resolve the string against the dictionary table once. The physical scan kernel then executes branchless SIMD integer comparisons directly against the `UInt32Array` column.

---

## 4. On-Device Quantized Neural Vector Embeddings

Rather than shipping raw text logs to cloud inference APIs, LogFlex embeds a quantized transformer model directly into the edge ingestion daemon:

```
[Normalized Message Template]
             │
             ▼
[Severity Gate: Severity <= 3 (Warning / Error / Fatal)]
             │
             ├── Passed: Run BGE-small-en-v1.5 ONNX Model
             │           (Computed ONCE per unique template string)
             │           Produces: 384-dimensional f16 vector in R^384
             │
             └── Bypassed (Info / Debug): Populate Null Vector Slot (0 Compute Cost)
```

### 4.1 Dictionary-Level Inference Mechanics
1. **Severity Gating:** Routine operational logs (`INFO`, `DEBUG`) bypass neural inference entirely, populating a null vector slot at zero compute overhead. Only warning and error logs (`Severity <= 3`) trigger vector embedding.
2. **Dictionary-Level Reuse:** Neural forward inference runs **exclusively against the unique masked message templates** in the window's dictionary table. Even if an error signature recurs 50,000 times, the ONNX model executes forward inference **exactly once**.
3. **Columnar Vector Representation (`DictListFloat16`):** The resulting 384-dimensional $f16$ vectors are stored in a contiguous dictionary block and referenced by 32-bit unsigned keys across all matching row entries.

In `FlexDB` and the autonomous RCA agent (`flexlog-rca-agent`), error correlation evaluates cosine similarity via hardware SIMD dot products:
$$\text{Similarity}(\mathbf{u}, \mathbf{v}) = \mathbf{u} \cdot \mathbf{v} = \sum_{i=1}^{384} u_i v_i$$
Cascading error storms within a semantic bounding sphere ($||\mathbf{v} - \mathbf{C}|| \le r$) are absorbed into a single root-cause incident cluster, suppressing alert fatigue.

---

## 5. Header-Embedded Bloom Filters

To accelerate ad-hoc string and substring searches across thousands of historical shards without scanning disk blocks, LogFlex embeds a probabilistic Bloom filter directly within the `SHD4` JSON header:

```json
{
  "version": 4,
  "epoch_count": 1,
  "entity_count": 250000,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 864,
  "columns": [ ... ],
  "bloom_filter": "mQAAAAAAAABAAAAAQAAAAAAA...",
  "bloom_fp_rate": 0.01
}
```

### 5.1 Sub-Microsecond Shard Pruning
When a shard is written with `encode_logflex_shard_with_bloom`, the message tokens (split on whitespace and punctuation, lowercased, at least 3 characters) are hashed across $k$ hash functions (double hashing) into a compact bit-vector (`crates/flexlog/src/bloom.rs`). It is serialized as three u32 LE values (`num_bits`, `num_hashes`, `item_count`) followed by the bit array, Base64-encoded, and stored in the `bloom_filter` header field, with the target rate in `bloom_fp_rate`.

The intended read path is below. It is not implemented: no FlexDB or PyFlex code reads `bloom_filter` yet. When a query engine executes a substring filter:
```sql
SELECT * FROM system_logs WHERE message LIKE '%DiskFull%' AND _epoch >= 1710000000;
```
1. The engine fetches the lightweight JSON header via an initial HTTP range read ($< 4\text{ KB}$).
2. It tests the hash bits of `'DiskFull'` against `bloom_filter`.
3. If the bits are absent, the shard is guaranteed not to contain the token. The entire multi-megabyte shard is pruned in **$< 1\,\mu\text{s}$**, completely bypassing column payload retrieval and decompression.

---

## 6. Physical Shard Encoding Example

Below is the `SHD4` header the FlexLog writer produces for one window of container logs (`encode_logflex_shard`, 250,000 log lines):

```json
{
  "version": 4,
  "epoch_count": 1,
  "entity_count": 250000,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 864,
  "columns": [
    { "name": "timestamp_ns", "data_type": "int64", "nullable": false, "offset": 0, "length": 98213,
      "node": {"len": 250000, "buffers": [[0, 98213, 2, 2000000]]} },
    { "name": "severity", "data_type": "u_int8", "nullable": false, "offset": 98240, "length": 15102,
      "node": {"len": 250000, "buffers": [[0, 15102, 1, 250000]]} },
    { "name": "host", "data_type": "dict_string32", "nullable": false, "offset": 113344, "length": 10810,
      "node": {"len": 250000, "buffers": [[0, 8810, 2, 1000000]], "children": [{"len": 100, "buffers": [[8832, 404], [9280, 1530]]}]} },
    { "name": "process", "data_type": "dict_string32", "nullable": false, "offset": 124160, "length": 10260,
      "node": {"len": 250000, "buffers": [[0, 8920, 2, 1000000]], "children": [{"len": 75, "buffers": [[8960, 304], [9280, 980]]}]} },
    { "name": "namespace", "data_type": "dict_string32", "nullable": false, "offset": 134464, "length": 1590,
      "node": {"len": 250000, "buffers": [[0, 1140, 2, 1000000]], "children": [{"len": 25, "buffers": [[1152, 104], [1280, 310]]}]} },
    { "name": "pod", "data_type": "dict_string32", "nullable": false, "offset": 136064, "length": 79941,
      "node": {"len": 250000, "buffers": [[0, 41870, 2, 1000000]], "children": [{"len": 5000, "buffers": [[41920, 6120, 1, 20004], [48064, 31877, 1, 160000]]}]} },
    { "name": "container", "data_type": "dict_string32", "nullable": false, "offset": 216064, "length": 8368,
      "node": {"len": 250000, "buffers": [[0, 5960, 2, 1000000]], "children": [{"len": 125, "buffers": [[6016, 504], [6528, 1840]]}]} },
    { "name": "stream", "data_type": "u_int8", "nullable": false, "offset": 224448, "length": 402,
      "node": {"len": 250000, "buffers": [[0, 402, 1, 250000]]} },
    { "name": "message", "data_type": "dict_string32", "nullable": false, "offset": 224896, "length": 187202,
      "node": {"len": 250000, "buffers": [[0, 148320, 2, 1000000]], "children": [{"len": 1500, "buffers": [[148352, 2210, 1, 6004], [150592, 36610, 1, 400000]]}]} },
    { "name": "signature", "data_type": "dict_string32", "nullable": false, "offset": 412160, "length": 75154,
      "node": {"len": 250000, "buffers": [[0, 58340, 2, 1000000]], "children": [{"len": 1200, "buffers": [[58368, 1820, 1, 4804], [60224, 14930, 1, 95000]]}]} },
    { "name": "mask_args", "data_type": "dict_string32", "nullable": false, "offset": 487360, "length": 579151,
      "node": {"len": 250000, "buffers": [[0, 176400, 2, 1000000]], "children": [{"len": 62500, "buffers": [[176448, 101230, 1, 250004], [277696, 301455, 2, 2250000]]}]} }
  ]
}
```

Each `dict_string32` column stores its `u32` keys as the node's buffer and its unique strings as a `Utf8` child (offsets, then data); buffers are stored raw (`[offset, len]`) on their own 64-byte boundaries without column-level compression. `message` and `signature` hold masked templates, and `mask_args` holds the extracted values as a JSON array (e.g. `["<NUM>:42"]`), from which `reconstruct_masked_string` (`crates/flexlog/src/parser/masking.rs`) rebuilds the original text. `mask_args` is a plain `Utf8` column in the batch; the encoder stores every `Utf8` column as `dict_string32`. A shard written with `encode_logflex_shard_with_bloom` (which calls `flex_format::shard::encode_shard_v4_with_bloom`) also carries `"bloom_filter": "<base64>"` and `"bloom_fp_rate": 0.01`. `struct_groups` is omitted when unused. The manifest's `filePattern` is `{pipeline}-w{window_start}.shd4`. See [shd4.md](shd4.md) for the byte-level layout.

By unifying structural template interning, on-device neural embeddings, and header-embedded Bloom filters inside the open Flex shard container, LogFlex enables compact storage of repetitive machine logs alongside semantic vector clustering for automated root-cause analysis.
