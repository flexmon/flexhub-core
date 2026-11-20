---
description: Describe a Flex Format binary file (MFB, GFB, H3F, DGF) by analyzing its schema, geometry, spatial resolution, and time-series content.
---

# Describe Flex Workflow

This workflow is used to deeply inspect and summarize a `*Flex` binary file (`.mfb`, `.gfb`, `.h3f`, `.dgf`, or a shard: `.shd4`, `.shard`). All of them are SHD4 shards — the first 4 bytes are the magic `SHD4`. As an AI agent, your goal is to extract the schema, spatial properties, and generate a human-readable summary of the file's analytical purpose.

## Execution Steps

### 1. Extract the Raw Schema and Format Type
- **Manifest First**: Check if the user provided a `*.manifest.json` file. If they did, **simply read the JSON file!** The manifest natively contains the `format` (e.g., `mfb-streaming`, `metricflex-sharded`, `h3flex-sharded`), the full `columns` schema, and dataset metadata (like `geometryType`/`hasAltitude` in GFB streaming manifests, or `meshTiles`). You do not need to run python scripts if a manifest is provided.
- **Fallback - Raw Binary Inspection**: If the user provided a raw `.shard`, `.shd4`, `.mfb`, `.gfb`, `.h3f`, or `.dgf` file instead of a manifest (gunzip `*.gz` first), read the SHD4 header: 4-byte magic, `u32` LE header length, then a JSON header with `epoch_count`, `entity_count` and per-column `name`/`data_type`/`nullable` (byte layout: `docs/architecture/formats/shd4.md`):
  ```bash
  python3 -c "import sys,struct,json; b=open(sys.argv[1],'rb').read(); n=struct.unpack('<I',b[4:8])[0]; h=json.loads(b[8:8+n]); print(b[:4], h['epoch_count'], h['entity_count']); [print(c['name'], c['data_type'], c['nullable']) for c in h['columns']]" <path_to_file>
  ```

### 2. Determine Spatial Granularity
If the user provided a `manifest.json`, you can usually read the spatial properties right out of the JSON (e.g. checking `level` for H3, or `geometryType` for GFB). If they provided a raw binary or the manifest is missing details:
- Write a quick temporary Python script (`/tmp/analyze_flex.py`) using `pyflex` to read the shard into a Polars DataFrame.
- **For GeoFlex (GFB)**: What is the geometry type? Look at the coordinate repetition or shape boundaries in the data.
- **For H3Flex (H3F)**: What H3 resolution/level is the data? Use the `h3` python package to inspect a single `h3_cell_id` (the H3F cell-ID column, `u_int64`).
- **For DGFlex (DGF)**: What is the geographic area size of the grid cells? Sample a polygon boundary cell from the dataset and use `shapely` to approximate the square area.

### 3. Analyze Time Series Content
- Look at the `temp_metric_*` columns or any other temporal metric attributes.
- Profile them based on min/max ranges and naming conventions (e.g., `speed`, `altitude`, `passenger_count`, `bandwidth`).

### 4. Synthesize the Final Description
Output a clean, beautifully formatted markdown response to the user containing:
1. **Flex Format Type**
2. **Complete Schema** (List the static features vs. time-series arrays and their data types).
3. **Spatial Properties** (Geometry type for GFB, H3 level for H3F, or Cell Area Size for DGF).
4. **Human Readable Summary**: A synthesized explanation of what this file represents in the real world (e.g., "This file contains Level-5 H3 global telemetry tracking aggregate 5G bandwidth metrics over time...").
