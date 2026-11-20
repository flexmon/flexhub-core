# MetricFlex Binary Specification (Scalar Time-Series Telemetry)

MetricFlex (`.mfb`) is the foundational, geometry-free columnar time-series format of the Flex family. Engineered for high-frequency scalar telemetry (such as network interface counters, server hardware metrics, IoT sensor readings, and financial time-series), MetricFlex strips all spatial geometry and coordinate overhead, maximizing storage density and computational throughput. It directly realizes the Flex shard container (**[`SHD4`](shd4.md)**), the Apache Arrow column model, and self-describing manifest contracts defined in the [Flex Format Architecture](flex-format-architecture.md).

---

## 1. Architectural Scope & Systems Role

MetricFlex serves as the **canonical baseline format** from which all other Flex formats derive their core columnar layout, dictionary encoding, and shard container mechanics:
- **Geometry-Free Scalar Telemetry:** Dedicated strictly to numeric observations and categorical state without coordinate or polygonal metadata.
- **Independent Ingestion Cadence:** Ingests and persists dense metric series independent of spatial position updates.
- **Direct Vectorized Computation:** Provides contiguous primitive memory arrays designed for SIMD evaluation in analytical query engines and client dashboards.

---

## 2. Format Inheritance & Architecture

MetricFlex directly embodies the shared foundation documented in [Flex Format Architecture](flex-format-architecture.md):

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                          Common Foundation Realization                          │
│                                                                                 │
│  Inherited from flex-format-architecture.md:                                    │
│  - SHD4 Container: b"SHD4" magic, LE u32 header len, JSON header, 64-byte       │
│    aligned Arrow buffers stored uncompressed without column compression         │
│  - Manifest Addressing: O(1) mathematical partition pruning via manifest.json   │
│  - Selective I/O: HTTP Range requests from per-column offsets in the header     │
│                                                                                 │
│  MetricFlex Characteristics:                                                    │
│  1. Pure Geometry-Free Columnar Layout                                          │
│  2. Contiguous 1D Epoch-Major Array Ordering ([epoch × entityCount])            │
│  3. Hardware SIMD Vectorization Alignment (AVX-512, NEON)                       │
│  4. In-Memory String Interning via dict_string and dict_string32                │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. In-Memory Layout & Hardware Vectorization

### 3.1 1D Epoch-Major Array Ordering
Within a MetricFlex shard, numeric metric values are arranged contiguously in epoch-major order:

$$\text{Offset}(e, i) = (e \times N + i) \times \text{SizeOf}(\text{Type})$$

where:
- $e \in [0, \text{epoch\_count}-1]$ is the temporal epoch index.
- $i \in [0, N-1]$ is the entity identifier slot.
- $N$ is the total entity count.

```
Metric Array Memory Slab (e.g., throughput_mbps: Float32Array)
┌───────────────────────────────────────────────────────────────┬───────────────────────────────────────────────────────────────┐
│ Epoch 0: Entity 0 .. Entity N-1                               │ Epoch 1: Entity 0 .. Entity N-1                               │
│ [ float32, float32, float32, ... float32 ]                    │ [ float32, float32, float32, ... float32 ]                    │
└───────────────────────────────────────────────────────────────┴───────────────────────────────────────────────────────────────┘
 ◄────────────────────── N × 4 bytes ──────────────────────────► ◄────────────────────── N × 4 bytes ──────────────────────────►
```

### 3.2 Cache-Line Alignment & SIMD Execution
In memory, Arrow buffers are allocated on cache-line boundaries (SHD4 also stores each buffer on a 64-byte boundary in the file, so an uncompressed buffer can be used in place and a compressed one decompresses straight into an aligned buffer). Because arrays are aligned to 64-byte boundaries, a single CPU instruction (AVX-512 on x86_64 or NEON on ARM64) evaluates filter predicates or aggregation sums across 16 `Float32` or 8 `Float64` values per clock cycle without unaligned memory access penalties. In `FlexDB`, scanning and aggregating 50,000,000 metric observations completes in **$< 15\text{ milliseconds}$** per core.

---

## 4. Physical Shard Encoding Example

Below is the complete `SHD4` header for a MetricFlex dataset tracking network interface metrics across enterprise routers:

```json
{
  "version": 4,
  "epoch_count": 60,
  "entity_count": 48200,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 400,
  "columns": [
    { "name": "device_id", "data_type": "u_int64", "nullable": false,
      "offset": 0, "length": 184211,
      "node": { "len": 2892000, "buffers": [[0, 184211, 2, 23136000]] } },
    { "name": "interface_name", "data_type": "dict_string", "nullable": false,
      "offset": 184256, "length": 19292,
      "node": { "len": 2892000, "buffers": [[0, 12377, 2, 5784000]],
                "children": [{ "len": 2410,
                               "buffers": [[12416, 1604, 1, 9644], [14080, 5212, 1, 18930]] }] } },
    { "name": "octets_rx", "data_type": "u_int64", "nullable": true,
      "offset": 203584, "length": 515056,
      "node": { "len": 2892000, "null_count": 1820,
                "validity": [0, 3105, 1, 361500],
                "buffers": [[3136, 511920, 2, 23136000]] } },
    { "name": "octets_tx", "data_type": "u_int64", "nullable": true,
      "offset": 718656, "length": 537013,
      "node": { "len": 2892000, "null_count": 1820,
                "validity": [0, 3105, 1, 361500],
                "buffers": [[3136, 533877, 2, 23136000]] } },
    { "name": "utilization_pct", "data_type": "float32", "nullable": true,
      "offset": 1255680, "length": 388960,
      "node": { "len": 2892000, "buffers": [[0, 388960, 1, 11568000]] } }
  ]
}
```

`bloom_filter`, `bloom_fp_rate` and `struct_groups` are omitted from the header when unused, as are a node's `null_count` and `validity` when it has no nulls. Unsigned types are spelled `u_int8` … `u_int64` (`FlexDataType` serializes in snake case). Each buffer is stored raw (`[offset, len]`) on its own 64-byte boundary without column-level compression, and `octets_rx`/`octets_tx` keep their nulls in a validity bitmap. See [shd4.md](shd4.md) for the byte-level layout.

### 4.1 Selective Fetching via HTTP Range Requests
In this example, if an analytical query in `FlexDB` or `PyFlex` evaluates:
```sql
SELECT device_id, AVG(utilization_pct) 
FROM interface_metrics 
WHERE _epoch >= 1710000000 
GROUP BY device_id;
```
The query engine reads the JSON header ($< 2\text{ KB}$), takes the spans of `device_id` and `utilization_pct` straight from it (`utilization_pct` starts $1,255,680$ bytes into the data section, which begins on the first 64-byte boundary after the header), and issues targeted HTTP `Range` requests fetching only those two columns. The unreferenced `octets_rx` and `octets_tx` spans remain unread in object storage, saving significant network egress and CPU decode time.

---

## 5. Specification Cross-References

For the comprehensive specification of the shared container framing, manifest contracts, and sister derivations:
- [**Common Flex Format Architecture**](flex-format-architecture.md): The overarching specification for the `SHD4` container, type system, and memory bus.
- [**SHD4 Shard Format**](shd4.md): Byte-level specification of the shard container: 64-byte aligned Arrow buffers stored uncompressed without column-level compression, validity bitmaps for every type.
- [**Flex Manifest Architecture**](flex-manifest-architecture.md): Deep specification of the `{table}.manifest.json` schema and contract.
- [**H3Flex Binary Specification**](h3flex-binary-architecture.md): Derivation for hexagonal discrete global grids.
- [**GeoFlex Binary Specification**](geoflex-binary-architecture.md): Derivation for moving entity trajectory kinematics.
- [**DGFlex Binary Specification**](dgflex-binary-architecture.md): Derivation for discrete global grid meshes (DGGRID / ISEA).
- [**LogFlex Binary Specification**](logflex-binary-architecture.md): Derivation for structured log telemetry and neural vector embeddings.
