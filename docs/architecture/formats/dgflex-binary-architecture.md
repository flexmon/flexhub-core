# DGFlex Binary Specification (Discrete Global Grid Systems & Arbitrary Meshes)

DGFlex (`.dgf`) is the discrete global grid system (DGGS) and arbitrary polygon derivation of the Flex format family. Engineered for equal-area geodesic simulations (such as Icosahedral Snyder Equal Area / ISEA aperture grids), administrative boundary analytics, and custom polygonal tessellations (e.g., Voronoi diagrams), DGFlex specializes in pre-computed spherical mesh topologies and 3D volumetric pillar extrusion. It inherits the Flex shard container (**[`SHD4`](shd4.md)**), the Apache Arrow column model, and self-describing manifest contracts defined in the [Flex Format Architecture](flex-format-architecture.md).

---

## 1. Discrete Global Grid & Arbitrary Mesh Architecture

DGFlex extends the Flex architecture to support equal-area geodesic simulations and arbitrary administrative or environmental polygonal meshes through three core capabilities:
- **Equal-Area Geodesic Indexing:** Supports aperture grids based on the Icosahedral Snyder Equal Area (ISEA) projection (such as DGGRID ISEA4T, ISEA4D, and ISEA3H), ensuring every discrete cell shares identical surface area ($m^2$) globally.
- **Pre-Tessellated Mesh Topologies (`DGM1` mesh file):** Polygon boundaries (including interior holes and multi-vertex administrative borders) are triangulated once at pipeline initialization via an Earcut kernel into planar triangle index buffers.
- **Volumetric 3D Pillar Extrusions:** Extrudes 2D surface cells into 3D volumetric columnar primitives across atmospheric, elevation, or marine depth layers.

---

## 2. Format Inheritance & Architecture

DGFlex builds directly upon the shared foundation documented in [Flex Format Architecture](flex-format-architecture.md):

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
│  DGFlex Specializations:                                                        │
│  1. Discrete Global Grid Indexing (DGGRID / ISEA Equal-Area Sequences)          │
│  2. Pre-Tessellated Polygon Mesh Topology (DGM1 Mesh File)                      │
│  3. Volumetric 3D Pillar Extrusions (Atmospheric & Depth Strata)                │
│  4. Arbitrary Polygonal Boundary Binding                                        │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. The Static Base and Mesh Topology (`.base` + `DGM1`)

In DGFlex, spatial geometry is completely detached from temporal telemetry. Two static files sit beside the shards, both named in `{table}.manifest.json`:
- **Base file** (manifest `base`): a standard SHD4 shard file with `epoch_count: 0` holding the `_dg_cell_id` (`u_int64`) column and the static attribute columns, usually whole-file gzipped (`{name}_base.dgf.gz`). `read_dgf_base` (`dgflex.rs`) unwraps the gzip wrapper before decoding.
- **Mesh file** (manifest `mesh`): an immutable `DGM1` binary (not a shard container), e.g. `{name}_grid.mesh.dgf.gz`. flex-format's DGF reader skips it; it exists for renderers.

### 3.1 Pre-Computed Earcut Triangulation
During dataset compilation (or upon topology change), polygon boundaries are processed through an **Earcut triangulation kernel**:
- Exterior boundary rings and interior holes are resolved into a non-overlapping triangle mesh.
- Vertices are transformed into 3D Cartesian coordinates $(X, Y, Z)$ on a sphere of radius `globeRadius` (default 1.0, i.e. the unit sphere).
- Triangle index arrays are compiled and aligned for direct GPU element buffer uploads (`gl.drawElements` / WebGPU `renderPass.drawIndexed`).

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                              DGM1 Mesh File Physical Layout                            │
│                                                                                        │
│  ┌──────────────────────────────────────────────────────────────────────────────────┐  │
│  │ Header (16 bytes): "DGM1" │ vertex_count u32 │ index_count u32 │ cell_count u32  │  │
│  ├──────────────────────────────────────────────────────────────────────────────────┤  │
│  │ cell_ids: UInt64[cell_count] (cell ID of each row index)                         │  │
│  ├───────────────────────────┬───────────────────────────┬──────────────────────────┤  │
│  │ positions                 │ cell_indices              │ extrude_flags            │  │
│  │ Float32[V × 3]            │ Float32[V]                │ Float32[V]               │  │
│  │ 3D Cartesian coordinates  │ Row index in metric table │ 1 = top, 0 = base vertex │  │
│  ├───────────────────────────┴───────────────────────────┴──────────────────────────┤  │
│  │ triangle_indices: UInt32[IndexCount] (Pre-triangulated element buffer)           │  │
│  └──────────────────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

All integers are little-endian. There are no normal or centroid arrays.

### 3.2 Cell Identity & Addressing
Each polygon in the dataset receives a stable integer identifier $i \in [0, N-1]$:
- **DGGRID Datasets:** Cell sequences follow standard icosahedral aperture orderings (e.g., ISEA4T sequence integers).
- **Custom Polygon Datasets:** Polygons are assigned sequential indices mapped to their primary key (e.g., `county_fips`, `postal_code`, `parcel_id`) declared in `{table}.manifest.json`.

---

## 4. Volumetric 3D Pillar Extrusions

For atmospheric simulations, oceanic depth modeling, and 3D urban environments, DGFlex provides native structural support for **volumetric 3D pillar extrusions**:

```
                       ┌─────────────────────────┐
                       │ Top Cap: Polygon Mesh   │
                       ├─────────────────────────┤
                       │ Side Walls: Quad Strips │ ── Height driven by temporal metric
                       │ (Pre-indexed quads)     │    (e.g., temperature, pressure, density)
                       ├─────────────────────────┤
                       │ Bottom Cap: Base Floor  │
                       └─────────────────────────┘
```

### 4.1 Vertex Extrusion Mechanics
The `DGM1` mesh marks each vertex with an extrude flag:
- **Base Footprint:** Vertices with flag `0.0`, left on the surface.
- **Roof Footprint:** Vertices with flag `1.0`, which the shader displaces outward along the surface normal by the extrusion height.
- **Side Walls:** The mesh index buffer includes two triangles per exterior ring edge, connecting base vertices to their roof counterparts.

In WebGPU rendering passes, the vertex shader reads the dynamic temporal metric (e.g., `air_quality_aqi` or `barometric_pressure_hpa`) from the shard's metric buffer and dynamically extrudes the 3D pillar height in hardware registers without modifying CPU memory.

---

## 5. Physical Shard Encoding Example

Below is the complete `SHD4` header for a DGFlex shard monitoring atmospheric carbon flux across an ISEA4T global equal-area grid:

```json
{
  "version": 4,
  "epoch_count": 24,
  "entity_count": 40962,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 352,
  "columns": [
    { "name": "_dg_cell_id", "data_type": "u_int64", "nullable": false,
      "offset": 0, "length": 47712,
      "node": { "len": 983088, "buffers": [[0, 47712, 2, 7864704]] } },
    { "name": "co2_flux_ppm", "data_type": "float32", "nullable": true,
      "offset": 47744, "length": 1982650,
      "node": { "len": 983088, "null_count": 3120,
                "validity": [0, 2187, 1, 122886],
                "buffers": [[2240, 1980410, 1, 3932352]] } },
    { "name": "surface_temp_k", "data_type": "float32", "nullable": false,
      "offset": 2030400, "length": 2051333,
      "node": { "len": 983088, "buffers": [[0, 2051333, 1, 3932352]] } },
    { "name": "vegetation_index", "data_type": "float32", "nullable": true,
      "offset": 4081792, "length": 1623951,
      "node": { "len": 983088, "null_count": 2210,
                "validity": [0, 1840, 1, 122886],
                "buffers": [[1856, 1622095, 1, 3932352]] } }
  ]
}
```

`_dg_cell_id` is the identity column every DGF reader looks up (`dgflex.rs`), and it decodes to `UInt64`. `bloom_filter`, `bloom_fp_rate` and `struct_groups` are omitted from the header when unused. Each buffer is stored raw (`[offset, len]`) on its own 64-byte boundary without column-level compression, and null `co2_flux_ppm` or `vegetation_index` slots stay null through their validity bitmaps. See [shd4.md](shd4.md) for the byte-level layout.

DGF shards are written with `flex_format::shard::encode_shard(batch, epoch_count, entity_count, ShardVersion::default())`, or `encode_shard_v4` for codec control. The `DGM1` mesh file is a separate binary and is not a shard.

### 5.1 Streaming DGF (FlexStream)

FlexStream writes DGF streaming datasets with `output.format: dgf`: one SHD4 file per window, `{prefix}-w{window_start}.shd4`, holding `shardEpochs` epochs (1 unless the multi-epoch assembler is active) of the cells seen in that window, epoch-major, with `entity_count` = cells in that file and the cell order the file's own. `_dg_cell_id` (UInt64) repeats per epoch; static columns repeat per epoch; a missing sample is null. FlexStream does not compute DGGRID cells: the id comes from an input column (`output.dgf.cell_id_column`, default `_dg_cell_id`). It writes no base or mesh file; the `dgf-streaming` manifest names the cells' geometry dataset in `grid` (`output.dgf.grid`) and the key in `entityKey: {"name": "_dg_cell_id", "type": "uint64"}`. See [flex-manifest-architecture.md](flex-manifest-architecture.md#streaming-timing-and-multi-epoch-files) and the FlexStream skill doc for the configuration.

By decoupling pre-tessellated spherical mesh topologies from dynamic temporal observation shards, DGFlex enables high-dimensional scientific simulations and irregular boundary analytics to achieve instant zero-copy analytical scans in `FlexDB` and smooth 60 FPS hardware-accelerated 3D rendering in WebGPU applications.
