# H3Flex Binary Specification (Hexagonal Discrete Global Grids)

H3Flex (`.h3f`) is the hexagonal discrete global grid derivation of the Flex format family. It binds continuous time-series metrics directly to Uber H3 hexagonal spatial cells. Inheriting the Flex shard container (**[`SHD4`](shd4.md)**), the Apache Arrow column model, and self-describing manifest contracts defined in the [Flex Format Architecture](flex-format-architecture.md), H3Flex specializes in multi-epoch spatial analytics, register-level resolution hierarchy traversal, and zero-copy WebGPU hardware-accelerated rendering.

---

## 1. Hexagonal Discrete Global Grid Architecture

H3Flex builds upon the fundamental mathematical invariant of the **Uber H3 Discrete Global Grid System**:

$$\text{Geometry} = f(\text{Index}_{64})$$

An individual H3 cell's boundary, area, and centroid are purely deterministic functions of its 64-bit integer identifier. Because cell geometries are invariant across time:
- **Index-Centric Addressing:** Metric arrays are keyed directly to 64-bit unsigned integers (`u_int64`), removing boundary coordinate storage from temporal observations.
- **Topological Decoupling:** Invariant cell IDs and static attributes live in a static base file, hexagon vertex meshes in a separate mesh file, and dynamic observations stream into temporal shards (`.shd4`).
- **Register-Level Traversal:** Hierarchical aggregation and parent-child navigation operate via CPU bit-shift operations without spatial join computation.

---

## 2. Format Inheritance & Architectural Foundation

H3Flex directly inherits the shared infrastructure documented in [Flex Format Architecture](flex-format-architecture.md):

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
│  H3Flex Specializations:                                                        │
│  1. 64-Bit H3 Cell Index Binding (UInt64)                                       │
│  2. Register-Level Spatial Bit-Shift Traversal                                  │
│  3. Pre-Tessellated GPU Vertex Meshes (separate H3M1 mesh file)                 │
│  4. Temporal Attribute Sharding with Dynamic Presence Masking                  │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Mathematical Anatomy of the 64-Bit H3 Index

H3 encodes geographic position, hierarchy level, and cell orientation into an unsigned 64-bit integer (`UInt64`):

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
┌─┬───────┬───┬───────┬───────────────┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
│R│ Mode  │Rsv│ Res   │ Base Cell     │D1 │D2 │D3 │D4 │D5 │D6 │D7 │D8 │D9 │D10│D11│D12│D13│D14│D15│
└─┴───────┴───┴───────┴───────────────┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘
 1   4      3    4           7          3   3   3   3   3   3   3   3   3   3   3   3   3   3   3
```

- **Bit 63 (Reserved):** Unused (set to 0).
- **Bits 59–62 (Mode):** Indicates cell index mode (`1` represents an ordinary H3 cell).
- **Bits 56–58 (Reserved):** Mode-dependent; `0` for an ordinary cell.
- **Bits 52–55 (Resolution):** Integer from 0 to 15 defining the cell's hierarchical depth.
- **Bits 45–51 (Base Cell):** Number from 0 to 121 identifying one of the 122 base icosahedral cells.
- **Bits 0–44 (Directional Digits):** Fifteen 3-bit values (0–6) encoding the child cell traversal path from resolution 1 down to resolution 15. Unused resolution digits are padded with `7` (`111_2`).

### Register-Level Resolution Traversal
Because hierarchical relationships are encoded directly within the integer bits, spatial parent rollups require zero disk I/O, hash table lookups, or trigonometric evaluations. The parent of an H3 cell at target resolution $R_{\text{target}}$ is computed entirely within CPU registers using bitwise operations:

```rust
#[inline(always)]
pub fn h3_to_parent(h3_index: u64, target_res: u8) -> u64 {
    let current_res = ((h3_index >> 52) & 0x0F) as u8;
    if target_res >= current_res {
        return h3_index;
    }
    // Update resolution field (bits 52-55)
    let mut parent = (h3_index & !(0x0F << 52)) | ((target_res as u64) << 52);
    // Mask unused child directional digits to 7 (binary 111)
    for res in (target_res + 1)..=current_res {
        let shift = (15 - res) * 3;
        parent |= 0b111 << shift;
    }
    parent
}
```

In `FlexDB`, analytical queries containing `GROUP BY h3_parent(h3_cell_id, 6)` execute via register bit-masks over Arrow `UInt64Array` columns at over **100 million rows per second per core**.

---

## 4. Base / Shard Separation for H3 Datasets

H3Flex physically decouples datasets into a static reference base, a GPU mesh, and temporal metric shards:

```
[Dataset Root: gs://telemetry-analytics/cellular_coverage/]
  ├── cellular_coverage.manifest.json      <── Schema, epoch interval, base and mesh paths
  ├── cellular_coverage_base.h3f.gz        <── SHD4: h3_cell_id + static attribute columns
  ├── cellular_coverage_mesh.h3f.gz        <── H3M1: pre-tessellated WebGPU vertex mesh
  ├── cellular_coverage-w1710460800.shd4   <── Epoch 0..59 metric columns
  └── cellular_coverage-w1710464400.shd4   <── Epoch 60..119 metric columns
```

File names come from the manifest (`base`, `mesh`, and the shard `filePattern`). The names above follow Globe Trotter's data-sdk `H3FlexEncoder` for the base and mesh (a gzip-wrapped file, or a shared `h3-l{level}-global.mesh.h3f.gz`), and FlexStream's `{prefix}-w{window_start}.shd4` for shards.

### 4.1 The Static Base File
The base file is generated once during dataset initialization or topology updates. It is a standard SHD4 shard file with `epoch_count: 0` (here whole-file gzipped, which readers unwrap), and contains:
1. **H3 Cell ID Array (`h3_cell_id`):** A contiguous `u_int64` column of all monitored cells, in the order supplied to the encoder. Position in this array is the stable row identity index $[0, 1, \dots, N-1]$. Row-level datasets add a `_cell_index` (`u_int32`) column mapping each row to its cell.
2. **Static Attribute Columns:** Every non-temporal column declared for the dataset.

### 4.2 The Mesh File (`H3M1`)
To eliminate client-side polygon triangulation in WebGPU renderers, the mesh is pre-built into a separate binary file (not a shard container): a 16-byte header (`"H3M1"`, then u32 LE `vertex_count`, `index_count`, `cell_count`) followed by raw arrays on a sphere of radius `globeRadius` (default 1.0):
   - **positions:** `Float32[vertex_count × 3]`, contiguous $(X, Y, Z)$ Cartesian coordinates.
   - **cell indices:** `Float32[vertex_count]`, mapping each vertex to its cell's row index.
   - **extrude flags:** `Float32[vertex_count]`, `1.0` for top-face vertices and `0.0` for base vertices, so the shader can extrude cells.
   - **triangle indices:** `UInt32[index_count]`, index buffer ready for immediate binding to GPU element buffers.

   Each cell is a triangle fan from its centroid (one triangle per boundary edge: 6 for a hexagon, 5 for a pentagon) plus two side-wall triangles per edge. Globe Trotter's decoder also accepts `H3M2`, which appends the cell IDs (`BigUint64[cell_count]`) after the arrays.

### 4.3 The Temporal Shards (`.shd4`)
Emitted continuously by stream processing engines (`FlexStream`), each shard file covers a defined temporal window (e.g., 60 seconds or 1 hour).
- **Schema:** Contains `h3_cell_id` and the columns declared in `{table}.manifest.json` (e.g., `throughput_mbps`, `packet_loss_ratio`, `active_ue_count`).
- **Memory Layout:** Laid out in epoch-major order:
  $$\text{RowIndex}(e, i) = e \times N + i$$
  where $e$ is the epoch index within the shard, $i$ is the entity index, and $N$ is the total entity count.
- **Absent Cells:** Bursty spatial datasets (where only a subset of cells emit telemetry in any given minute) still get a slot for every cell in every epoch. A cell that reported nothing in an epoch has null values there. They are kept as nulls in each column's validity bitmap; there is no separate presence column.

---

## 5. Zero-Copy GPU Rendering Pipeline

In browser and desktop visualization platforms, H3Flex achieves 60 FPS interactive rendering across millions of dynamic cells through a direct-to-texture pipeline:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          GPU Memory Architecture                            │
│                                                                             │
│  [One-Time Mesh Load]                                                       │
│  cellular_coverage_mesh.h3f.gz ──▶ GPU Vertex Buffer (STATIC_DRAW)          │
│                             - vertex_positions: Float32Array (3D coords)    │
│                             - vertex_cell_indices: Float32Array (Row IDs)   │
│                             - triangle_indices: UInt32Array                 │
│                                                                             │
│  [Per-Epoch Streaming Update]                                               │
│  cellular_coverage-w{ts}.shd4 ──▶ GPU Data Texture (DYNAMIC_DRAW)           │
│                             - 2D Data Texture: Width=4096, Height=Ceil(N/4096)│
│                             - Texel (u,v) = Metric value for Cell ID        │
│                                                                             │
│  [Vertex Shader Execution]                                                  │
│  1. Read vertex_positions (X, Y, Z).                                        │
│  2. Sample GPU Data Texture at vertex_cell_indices to fetch active metric.  │
│  3. Evaluate Color Ramp shader logic in hardware registers.                 │
│  4. Emit colored vertex to rasterizer in a single drawElements() call.      │
└─────────────────────────────────────────────────────────────────────────────┘
```

- **Zero Client Triangulation:** The client issues zero polygon parsing or earcut triangulation calls.
- **Sub-50ms Epoch Scrubbing:** Advancing time playback requires uploading a single 2D texture slice containing numeric floats, executing in $< 50\text{ milliseconds}$ over WebGPU DMA.

---

## 6. Physical Shard Encoding Example

Below is the complete `SHD4` header for an H3Flex shard monitoring cellular demand metrics:

```json
{
  "version": 4,
  "epoch_count": 60,
  "entity_count": 1470000,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 376,
  "columns": [
    { "name": "h3_cell_id", "data_type": "u_int64", "nullable": false,
      "offset": 0, "length": 398112,
      "node": { "len": 88200000, "buffers": [[0, 398112, 2, 705600000]] } },
    { "name": "min_demand_mbps", "data_type": "float32", "nullable": true,
      "offset": 398144, "length": 184194190,
      "node": { "len": 88200000, "null_count": 6120400,
                "validity": [0, 171833, 1, 11025000],
                "buffers": [[171840, 184022350, 1, 352800000]] } },
    { "name": "max_demand_mbps", "data_type": "float32", "nullable": true,
      "offset": 184592384, "length": 209482511,
      "node": { "len": 88200000, "null_count": 6120400,
                "validity": [0, 171833, 1, 11025000],
                "buffers": [[171840, 209310671, 1, 352800000]] } },
    { "name": "channel_quality", "data_type": "dict_string", "nullable": false,
      "offset": 394074944, "length": 86695,
      "node": { "len": 88200000, "buffers": [[0, 86541, 2, 176400000]],
                "children": [{ "len": 9, "buffers": [[86592, 41], [86656, 39]] }] } }
  ]
}
```

`bloom_filter`, `bloom_fp_rate` and `struct_groups` are omitted from the header when unused. Each buffer is stored raw (`[offset, len]`) on its own 64-byte boundary without column-level compression; `h3_cell_id` decodes to `UInt64`, and null metric slots stay null through the validity bitmaps. Unsigned types are spelled `u_int8` … `u_int64` in the header (`FlexDataType` serializes in snake case); an unrecognized `data_type` string such as `uint64` parses as `FlexDataType::Unknown`. See [shd4.md](shd4.md) for the byte-level layout.

By inheriting the Flex shard container and decoupling static spherical geometry from dynamic metric observations, H3Flex delivers sub-second analytical scans across hundreds of millions of hexagonal records while maintaining full zero-copy compatibility with Apache Arrow and WebGPU runtimes.
