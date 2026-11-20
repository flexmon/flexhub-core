# GeoFlex Binary Specification (Moving Entity Trajectories & Dynamic Vectors)

GeoFlex (`.gfb`) is the kinematic trajectory and moving entity derivation of the Flex format family. Engineered for continuous spatial-temporal tracking of mobile assets (such as commercial aircraft, maritime vessels, vehicle fleets, and connected mobile devices), GeoFlex specializes in per-epoch entity position tracking, dynamic entity identity governance, and native GeoArrow polygon geometry integration. It inherits the Flex shard container (**[`SHD4`](shd4.md)**), the Apache Arrow column model, and manifest contracts established in the [Flex Format Architecture](flex-format-architecture.md).

---

## 1. Dynamic Kinematic Trajectory Architecture

GeoFlex specializes in the continuous spatial-temporal observation of mobile assets (aircraft, maritime vessels, vehicle fleets, connected devices) through three architectural pillars:
- **Fixed-Point Coordinate Delta Packing:** High-frequency spatial observations exhibit high autocorrelation. Storing scaled integer offsets ($\Delta X, \Delta Y, \Delta Z$) relative to reference base positions eliminates redundant high-order floating-point mantissa bits.
- **Continuous Entity Identity Governance:** Binds dynamic kinematic observations across discrete temporal epochs to persistent entity keys (`entity_key`), enabling $O(1)$ trajectory reconstruction without geometry concatenation.
- **Native GeoArrow Buffer Alignment:** Ingests dynamic polygons and airspace corridors directly into OGC-compliant GeoArrow memory layouts, enabling SIMD spatial predicates and direct PCIe DMA transfers to WebGPU shaders.

---

## 2. Format Inheritance & Architecture

GeoFlex builds upon the common Flex foundation documented in [Flex Format Architecture](flex-format-architecture.md):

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
│  GeoFlex Specializations:                                                       │
│  1. Coordinate Delta Packing (Fixed-Point Integer Differences)                  │
│  2. Entity Lifecycle Tracking across Epochs (entity_key)                        │
│  3. Pre-Aligned Kinematic Vector Channels (Velocity, Heading, Climb Rate)       │
│  4. Native GeoArrow Polygon & MultiPolygon Ingestion                            │
└─────────────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Kinematic Coordinate Delta Packing

Physical mobile assets (aircraft, ships, ground vehicles) obey physical laws: their positions change continuously and smoothly between high-frequency observation intervals. 

> **Implementation status.** The flex-format encoders do not delta-pack coordinates. FlexStream's GFB transposer writes absolute positions as `float32` columns named `longitude`, `latitude` and (optionally) `altitude`, plus the entity key column, one value per (epoch, entity) slot (`crates/flex-format/src/encode_transposer.rs`). Every reader looks up those exact names (`gfb.rs`). Nothing in the readers rebuilds absolute positions from deltas, so the scheme below is a design option, not part of the current format.

### 3.1 Fixed-Point Delta Mathematics
Rather than storing raw 64-bit IEEE 754 floats $(X_t, Y_t, Z_t)$ at every time step, GeoFlex projects coordinates into scaled fixed-point integers relative to an initial anchor or prior observation:

$$\Delta X_t = \text{round}\left( (X_t - X_{t-1}) \times 10^7 \right)$$
$$\Delta Y_t = \text{round}\left( (Y_t - Y_{t-1}) \times 10^7 \right)$$
$$\Delta Z_t = \text{round}\left( (Z_t - Z_{t-1}) \times 10^2 \right)$$

- **Scale Factors:** $10^7$ preserves sub-centimeter horizontal resolution ($0.011\text{ m}$ at the equator); $10^2$ preserves centimeter-level altitude accuracy.
- **Bit-Width Reduction:** In an observation interval of 5–10 seconds, commercial aircraft or vehicle movements translate to small integer deltas that pack into signed 16-bit or 32-bit integer arrays (`Int16`, `Int32`).
- **Compression Locality:** Consecutive delta values cluster closely around velocity vectors, producing low information entropy that compresses exceptionally well under standard LZ4 or ZSTD block compression.

### 3.2 Reference Frame Anchors
1. **Global Anchor Mode:** Position deltas are measured relative to a static base origin defined in `{table}.manifest.json` (used for regional vehicle fleets or localized sensor grids).
2. **Track Anchor Mode:** Each active entity maintains an initial anchor position $(X_0, Y_0, Z_0)$ recorded upon its first appearance in the dataset. Subsequent observations record sequential deltas along the track.

---

## 4. Entity Lifecycle & Kinematic Channels

GeoFlex binds trajectory telemetry to unique physical entities through an explicit `entity_key` contract declared in the dataset manifest.

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                               GeoFlex Shard Memory Layout                              │
│                                                                                        │
│  ┌───────────────────────────┬───────────────────────────┬──────────────────────────┐  │
│  │ entity_id (UInt64)        │ _epoch (Int64)            │ presence_flag (UInt8)    │  │
│  │ Stable row index 0..N-1   │ Aligned unix epoch        │ 1 = Active, 0 = Inactive │  │
│  ├───────────────────────────┼───────────────────────────┼──────────────────────────┤  │
│  │ delta_lat (Int32)         │ delta_lon (Int32)         │ delta_alt_m (Int16)      │  │
│  │ Scaled latitude offset    │ Scaled longitude offset   │ Centimeter altitude delta│  │
│  ├───────────────────────────┼───────────────────────────┼──────────────────────────┤  │
│  │ ground_speed_kts (Float32)│ true_heading_deg (Float32)│ vertical_rate_fps(Int16) │  │
│  │ Instantaneous speed       │ 0.0 .. 359.9 degrees      │ Signed climb/descent rate│  │
│  └───────────────────────────┴───────────────────────────┴──────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

The layout above is illustrative. In a shard written by FlexStream, the stored columns are `longitude`, `latitude`, optional `altitude`, the entity key (for example `flight_id`) and the declared static and temporal columns. `_entity_id` (`UInt32`, `0..N-1`) and the virtual `_epoch` (`UInt32`), `_epoch_start` and `_epoch_end` columns are generated by the reader, not stored (`gfb.rs` `gfb_arrow_schema`, `common.rs`). There is no `presence_flag` column and no built-in kinematic channel. Speed or heading are ordinary declared columns.

### 4.1 Temporal Entity State Governance
- **Stable Row Indexing:** When `entity_count` is declared, entities are mapped to contiguous integer slots $[0, \dots, N-1]$.
- **Absent Entities:** For fleets where assets enter and exit coverage (e.g., aircraft moving outside ground receiver range), a multi-epoch shard still has a slot for every entity in every epoch. In an epoch where an entity reported nothing, the transposer carries its last known position forward (seeded from earlier shards, or back-filled from its first observation in the shard), and its other temporal columns are null. Those nulls are kept in each column's validity bitmap.

### 4.2 Kinematic Vector Fields
To enable sub-second spatial queries in `FlexDB` and smooth hardware interpolation in WebGPU visualizers, GeoFlex provides native support for pre-aligned physical motion vectors:
- **`ground_speed_kts`:** `Float32`, horizontal velocity over ground.
- **`true_heading_deg`:** `Float32`, orientation angle relative to true north ($[0.0, 360.0)$).
- **`vertical_rate_fps`:** `Int16`, rate of climb or descent.

GPU vertex shaders consume these vectors directly, performing client-side dead-reckoning interpolation between streaming network updates to animate hundreds of thousands of moving craft at continuous 60 FPS without server interpolation requests.

---

## 5. Native GeoArrow Geometry Integration

In addition to point and kinematic vector tracks, GeoFlex natively supports dynamic vector boundaries (such as terminal airspace sectors, temporary flight restrictions, dynamic weather polygons, and maritime safety corridors) using the **GeoArrow native specification**:

### 5.1 GeoArrow Column Layout
GeoFlex embeds complex polygonal geometries directly within the columnar Arrow schema using standardized nested list layouts:

- **`polygon`:** `List<List<FixedSizeList<Float64, 2>>>`
  - One polygon per row. Outer list: rings (first ring = exterior boundary, subsequent rings = interior holes).
  - Inner list: the ring's vertices.
  - Fixed-size list: one pair of 64-bit WGS84 coordinates $(X, Y)$.
- **`multi_polygon`:** `List<List<List<FixedSizeList<Float64, 2>>>>`
  - One more list level (polygons): multi-part geometries sharing identical attribute metadata.

These are the `polygon` and `multi_polygon` shard types (the shard stores the list offsets and `Float64` coordinates as Arrow buffers). `FlexDB` tests containment against a stored GeoArrow column with `st_point_in_geom(lat, lng, geometry)` without parsing WKB or WKT. The point predicates `st_point_in_bbox` and `st_distance_m` work on the `latitude`/`longitude` columns.

---

## 6. Physical Shard Encoding Example

Below is the `SHD4` header for a GeoFlex shard of 60 epochs tracking commercial flights, as FlexStream writes it (positions, then the entity key, then the declared columns):

```json
{
  "version": 4,
  "epoch_count": 60,
  "entity_count": 50000,
  "arrow_schema": "<base64>",
  "arrow_schema_len": 448,
  "columns": [
    { "name": "longitude", "data_type": "float32", "nullable": false,
      "offset": 0, "length": 7413211,
      "node": { "len": 3000000, "buffers": [[0, 7413211, 1, 12000000]] } },
    { "name": "latitude", "data_type": "float32", "nullable": false,
      "offset": 7413248, "length": 7398740,
      "node": { "len": 3000000, "buffers": [[0, 7398740, 1, 12000000]] } },
    { "name": "altitude", "data_type": "float32", "nullable": false,
      "offset": 14812032, "length": 3120577,
      "node": { "len": 3000000, "buffers": [[0, 3120577, 2, 12000000]] } },
    { "name": "flight_id", "data_type": "dict_string32", "nullable": false,
      "offset": 17932672, "length": 312513,
      "node": { "len": 3000000, "buffers": [[0, 118342, 2, 12000000]],
                "children": [{ "len": 50000,
                               "buffers": [[118400, 41250, 1, 200004], [159680, 152833, 1, 350000]] }] } },
    { "name": "ground_speed_kts", "data_type": "float32", "nullable": true,
      "offset": 18245248, "length": 4554604,
      "node": { "len": 3000000, "null_count": 412300,
                "validity": [0, 52411, 1, 375000],
                "buffers": [[52416, 4502188, 1, 12000000]] } },
    { "name": "true_heading_deg", "data_type": "float32", "nullable": true,
      "offset": 22799872, "length": 6062858,
      "node": { "len": 3000000, "null_count": 412300,
                "validity": [0, 52411, 1, 375000],
                "buffers": [[52416, 6010442, 1, 12000000]] } }
  ]
}
```

`bloom_filter`, `bloom_fp_rate` and `struct_groups` are omitted from the header when unused. Each column's span starts at `data_start + offset` (the data section begins on the first 64-byte boundary after the header), and each buffer inside it is stored raw (`[offset, len]`) on its own 64-byte boundary without column-level compression; a dictionary column's string values are its child node. Each temporal column holds `epoch_count × entity_count` values, laid out epoch by epoch. See [shd4.md](shd4.md) for the byte-level layout.

### 6.1 Base Files

A GFB base file (the manifest's `base`) is an SHD4 shard file with `epoch_count: 0` (optionally whole-file gzipped, which readers unwrap) holding `longitude`, `latitude`, optional `altitude` and optional `entity_id` columns plus static attribute columns. `read_gfb_base` reads it through `flex_format::shard::read_flex_base` (`gfb.rs`).

Through stable entity slots with position carry-over, entity lifecycle governance, and native GeoArrow support, GeoFlex provides compact physical serialization for high-frequency moving entities, while maintaining direct zero-copy execution paths into CPU vector registers and GPU shaders.
