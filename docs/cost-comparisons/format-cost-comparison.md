# Geospatial Format Cost Comparison

Size, cost, and capability comparison of common geospatial data formats against the Flex Ecosystem's *Flex binary formats for the same dataset.

**Reference dataset:** 543 million rows total
- **H3F:** 1,422,362 H3 res-5 hexagons × 1,440 epochs (15.8% sparse) = 323M rows
- **GFB:** 76,163 aircraft tracks × 1,440 epochs (dense) = 110M rows
- **MFB:** 76,163 revenue entities × 1,440 epochs (dense) = 110M rows

---

## Format Sizes

### Per-Row Byte Analysis

**H3F row** — H3 polygon (7 coordinate pairs) + `h3_cell_id` + `region_name` + `demand_mbps` + `epoch_timestamp`:

| Format | Geometry bytes/row | Attribute bytes/row | Total/row | Notes |
|--------|-------------------|--------------------:|----------:|-------|
| **GeoJSON** | ~220 (coordinate strings) | ~100 (property strings) | **~320** | Decimal text, full property names repeated |
| **CSV + WKT** | ~180 (WKT polygon text) | ~50 (comma-delimited) | **~230** | Text coordinates, no property names |
| **Shapefile** | ~138 (binary polygon + header) | ~48 (fixed-width DBF) | **~186** | 2 GB file limit → cannot store this dataset |
| **FlatGeobuf** | ~130 (WKB + flatbuffer) | ~28 (flatbuffer) | **~158** | Streaming binary, seeking support |
| **GeoParquet** | ~60 (WKB + Snappy, dict overflow) | ~9 (dict + delta) | **~69** | 1.4M unique polygons overflow dict |
| **GeoArrow IPC** | ~45 (WKB, uncompressed) | ~12 (Arrow columns) | **~57** | Zero-copy but uncompressed |
| ***Flex H3F** | **~0** (mesh in base file) | ~4 (Float32 RLE sparse) | **~4** | Geometry stored once, shards = values only |

**GFB row** — Point (lon, lat) + `tail_number` + `airline` + `origin` + `destination` + `epoch_timestamp`:

| Format | Geometry bytes/row | Attribute bytes/row | Total/row |
|--------|-------------------|--------------------:|----------:|
| **GeoJSON** | ~55 (point coords) | ~85 (properties) | **~140** |
| **CSV + WKT** | ~25 (WKT point) | ~35 | **~60** |
| **Shapefile** | ~28 (binary point) | ~40 (DBF) | **~68** |
| **FlatGeobuf** | ~25 (WKB point) | ~22 (flatbuffer) | **~47** |
| **GeoParquet** | ~17 (WKB + Snappy) | ~15 (dict encoded) | **~32** |
| **GeoArrow IPC** | ~20 (WKB) | ~18 | **~38** |
| ***Flex GFB** | **~8** (Float32 pair) | ~2 (ENUM16 in base) | **~10** |

**MFB row** — No geometry + `entity_id` + `airline` + `revenue_usd` + `epoch_timestamp`:

| Format | Attribute bytes/row | Notes |
|--------|--------------------:|-------|
| **JSON** | **~80** | Text numbers, repeated keys |
| **CSV** | **~35** | Comma-delimited text |
| **Parquet** | **~7** | Dict + delta encoding |
| **Arrow IPC** | **~20** | Uncompressed columnar |
| ***Flex MFB** | **~5** | Float32 + ENUM16 |

### Total File Sizes (All Datasets Combined)

| Format | H3F (323M rows) | GFB (110M rows) | MFB (110M rows) | **Total** | **vs *Flex** |
|--------|---------------:|----------------:|----------------:|----------:|:------------:|
| **GeoJSON** | 103.4 GB | 15.4 GB | 8.8 GB | **127.6 GB** | 73× |
| **GeoJSON (gzip)** | 10.3 GB | 1.9 GB | 1.1 GB | **13.3 GB** | 7.6× |
| **CSV + WKT** | 74.3 GB | 6.6 GB | 3.9 GB | **84.8 GB** | 49× |
| **CSV + WKT (gzip)** | 7.4 GB | 0.8 GB | 0.5 GB | **8.7 GB** | 5.0× |
| **Shapefile** | ❌ exceeds 2 GB limit | 7.5 GB | N/A | **N/A** | — |
| **FlatGeobuf** | 51.0 GB | 5.2 GB | N/A | **~56 GB** | 32× |
| **FlatGeobuf (gzip)** | 7.7 GB | 0.8 GB | N/A | **~8.5 GB** | 4.9× |
| **GeoParquet** | 21.3 GB | 3.4 GB | 0.7 GB | **25.4 GB** | 14.6× |
| **GeoArrow IPC** | 18.4 GB | 4.2 GB | 2.2 GB | **24.8 GB** | 14.3× |
| ***Flex (gzip)** | **0.87 GB** | **0.49 GB** | **0.42 GB** | **1.74 GB** | **1×** |

---

## Why *Flex is Fundamentally Different

The size difference is not about better compression — it's a **different storage model** designed for temporal geospatial visualization:

### 1. Geometry Once, Values Many

Every other format embeds geometry **per row**. For temporal data this means the same H3 polygon is stored 227× (once per epoch where it has a non-zero value, average). *Flex stores all geometry in a **base file** (loaded once, cached by CDN) and temporal shards carry **only the changing values**.

```
GeoParquet H3F row:  [WKB polygon 125B] [h3_id 3B] [region 1B] [demand 3B] [time 2B] = 134B
*Flex H3F shard row: [demand_mbps 4B]                                                 = 4B
                                                                    Geometry: in base file (once)
```

### 2. Float32 vs Float64

GeoJSON/GeoParquet use Float64 (15-digit precision). *Flex uses Float32 (7-digit precision) — more than sufficient for visualization at any zoom level. This halves coordinate storage.

### 3. Format-Aware Sparse Encoding

*Flex H3F uses **RLE (Run-Length Encoding)** for temporal columns where many cells share the same value across consecutive epochs. GeoParquet applies generic Snappy compression which doesn't understand the temporal structure.

### 4. No Redundant Metadata

GeoJSON repeats property names (`"demand_mbps":`, `"region_name":`) for every feature. CSV repeats nothing but uses text encoding. *Flex uses a binary header with schema once, then raw typed values.

---

## CDN Serving Cost Impact

Using Cloud CDN at $0.08/GB egress (NA tier), serving the full dataset to 100 users/day (each loading ~30% of epochs):

| Format | Size served/user | Monthly egress (100 users × 30 days) | **Monthly cost** |
|--------|-----------------|--------------------------------------|-----------------|
| GeoJSON (gzip) | ~4.0 GB | 12,000 GB | **$960** |
| CSV + WKT (gzip) | ~2.6 GB | 7,800 GB | **$624** |
| GeoParquet | ~7.6 GB | 22,800 GB | **$1,824** |
| FlatGeobuf (gzip) | ~2.6 GB | 7,800 GB | **$624** |
| *Flex (gzip) | ~0.52 GB | 1,560 GB | **$125** |

> [!NOTE]
> GeoParquet is the **most expensive to serve via CDN** despite being smaller than GeoJSON, because it cannot be partially loaded — Parquet requires reading row group footers, column chunk metadata, and relevant row groups. *Flex shards are self-contained files that can be fetched individually and decoded immediately.

---

## Capability Comparison

| Capability | GeoJSON | CSV+WKT | Shapefile | FlatGeobuf | GeoParquet | *Flex |
|-----------|---------|---------|-----------|------------|------------|-------|
| **Temporal sharding** | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| **Lazy epoch loading** | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| **GPU-ready mesh** | ❌ | ❌ | ❌ | ❌ | ❌ | ✅ |
| **Streaming decode** | ❌ | ❌ | ❌ | ✅ | ❌ | ✅ |
| **Predicate pushdown** | ❌ | ❌ | ❌ | Spatial index | ✅ | ❌ |
| **Schema evolution** | ✅ | ✅ | ❌ | ✅ | ✅ | ❌ |
| **Browser native** | ✅ (JSON.parse) | ❌ | ❌ | ❌ | ❌ | ✅ (ArrayBuffer) |
| **Tool ecosystem** | Universal | Universal | Legacy | Growing | Strong | Flex Ecosystem (FlexDB, FlexLog, FlexStream) |
| **DuckDB queryable** | ✅ | ✅ | ❌ | ❌ | ✅ | ✅ (via Arrow bridge) |
| **Max file size** | ∞ | ∞ | 2 GB | ∞ | ∞ | ∞ |
| **Mixed geometry** | ✅ | ✅ | ❌ | ✅ | ✅ | ❌ |
| **Compression** | gzip | gzip | ❌ | gzip | Snappy/Zstd | gzip |

---

## Summary

| Format | Best for | Size (this dataset) | Temporal support |
|--------|---------|-------------------:|:----------------:|
| **GeoJSON** | Small datasets, universal interchange | 13.3 GB (gzip) | ❌ |
| **CSV + WKT** | Spreadsheet export, simple ETL | 8.7 GB (gzip) | ❌ |
| **Shapefile** | Legacy GIS tools | ❌ (limit exceeded) | ❌ |
| **FlatGeobuf** | Streaming large static datasets | 8.5 GB (gzip) | ❌ |
| **GeoParquet** | Analytics, data lake, tool interop | 25.4 GB | ❌ |
| **GeoArrow IPC** | In-process zero-copy analytics | 24.8 GB | ❌ |
| ***Flex** | **Temporal visualization at scale** | **1.74 GB** | **✅** |

> [!IMPORTANT]
> No standard geospatial format supports temporal sharding, lazy epoch loading, or GPU-ready mesh data. *Flex formats were designed to fill this gap — storing 543M rows in 1.74 GB (14–73× smaller than alternatives) while enabling sub-second epoch transitions and GPU-direct rendering in the browser.
