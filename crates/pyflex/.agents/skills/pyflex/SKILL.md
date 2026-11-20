---
name: pyflex
description: PyFlex — Zero-copy Python SDK for *Flex binary formats. Rust-native (PyO3) decoding of MFB, GFB, H3F from GCS or local paths into Polars DataFrames via Arrow C FFI. Lazy evaluation with filename-based partition pruning, embedded DataFusion SQL with spatial UDFs, and configurable scan guardrails. Vertically integrated FlexDB client for server-side queries via Arrow IPC zero-copy.
---

# PyFlex — Python SDK for *Flex Formats

**Location**: `services/pyflex/`
**Language**: Rust (PyO3) + Python
**Build**: maturin (`pyproject.toml`)
**Dependencies**: Python ≥3.9, polars ≥1.0, pyarrow ≥15.0

## When to Use This Skill

- Reading MFB, GFB, or H3F data from GCS or local paths in Python
- Exploring *Flex datasets interactively (Jupyter, REPL, scripts)
- Running SQL queries against *Flex data (DataFusion engine)
- Querying a remote FlexDB instance via Arrow IPC zero-copy
- Spatial analysis on flight track (GFB) data using `st_distance_m` / `st_point_in_bbox`
- Building data pipelines or analytics scripts that consume FlexStream output
- Prototyping queries before implementing them in FlexQL or FlexDB
- Routing large queries to FlexDB for server-side cached execution

## Architecture

PyFlex has two execution paths — **local** (direct GCS decode) and **remote** (FlexDB server-side):

```
Python                         Rust (PyO3)
  │                              │
  pyflex.open("gs://...")  ──→  FlexDataset::new()
  │                              │
  ds.time_range(...)       ──→  FlexManifest::time_range()   ← filename pruning, 0 bytes read
  ds.select(...)           ──→  column_filter: Vec<String>   ← projection pushdown
  ds.explain()             ──→  QueryEstimate                ← plan preview
  │                              │
  ds.collect()             ──→  read_batches()               ← LOCAL: tokio::spawn × Semaphore(32)
  │                              │                              flex_format::decode → RecordBatch
  │                              │                              Arrow C FFI → PyArrow (zero-copy)
  │                              │
  Polars DataFrame         ←──  pl.from_arrow(table)         ← zero-copy
  │
  ds.sql("SELECT ...")     ──→  DataFusion SessionContext     ← LOCAL: spatial UDFs registered
  ds.sql("...",            ──→  flexdb_client::flexdb_query() ← REMOTE: FlexDB via Arrow IPC
    backend="flexdb")            │
  │                              │
  pyflex.flexdb("SELECT ...") → reqwest POST → Arrow IPC      ← REMOTE: direct FlexDB query
                                 StreamReader → RecordBatch
                                 Arrow C FFI → PyArrow → Polars ← zero-copy
```

### Zero-Copy Data Paths

**Local path** (1 copy):
1. **GCS → bytes**: `object_store::get()` (async, bounded concurrency via `Semaphore(32)`)
2. **bytes → Arrow**: `flex_format` decoder (the only copy — decompression + decode)
3. **Arrow → PyArrow**: `ToPyArrow` trait (C FFI pointer transfer, zero-copy)
4. **PyArrow → Polars**: `pl.from_arrow()` (zero-copy, shared memory)

**Remote path** (1 copy):
1. **FlexDB → Arrow IPC**: Server-side RecordBatch → IPC stream (zero serialization)
2. **IPC → Arrow**: `StreamReader` decode (the only copy)
3. **Arrow → PyArrow → Polars**: C FFI pointer transfers (zero-copy)

> [!IMPORTANT]
> Both paths have exactly **one copy**. The local path copies during decode; the remote path copies during IPC decode. All subsequent conversions are pointer transfers via Arrow C FFI.

---

## Module Structure

| Module | File | Purpose |
|--------|------|---------|
| Root | `lib.rs` | PyO3 module: registers `open()`, `execute_sql()`, `flexdb()`, `flexdb_arrow()` |
| Dataset | `dataset.rs` | `FlexDataset` class: lazy evaluation, `.time_range()`, `.collect()`, `.sql(backend=)` |
| FlexDB Client | `flexdb_client.rs` | ⭐ Arrow IPC HTTP client — zero-copy FlexDB remote queries |
| Manifest | `manifest.rs` | File discovery, epoch extraction from filenames, time-range pruning |
| SQL | `sql.rs` | Global `execute_sql()` for standalone DataFusion queries |
| Config | `config.rs` | `PyFlexConfig`: scan limits, interactive mode |
| Spatial | `spatial_udfs.rs` | DataFusion UDFs: `st_distance_m`, `st_point_in_bbox` |
| Python | `python/pyflex/__init__.py` | Python wrapper: `open()`, `sql()`, `flexdb()`, `set_flexdb_endpoint()` |

---

## Python API Reference

### Module Functions

```python
import pyflex

# Open a dataset (instant — reads manifest only, no data)
ds = pyflex.open("gs://my-bucket/data/usage-metrics/")
ds = pyflex.open("/local/path/to/data/")

# Global SQL (DataFusion, for standalone queries)
df = pyflex.sql("SELECT 1 + 2 AS result")

# ── FlexDB Remote Queries (Arrow IPC zero-copy) ──
df = pyflex.flexdb("SELECT * FROM aircraft_tracks LIMIT 10")
df = pyflex.flexdb("SELECT ...", endpoint="http://flexdb:8090")
table = pyflex.flexdb_arrow("SELECT COUNT(*) FROM demand_metrics")  # → PyArrow Table

# Set default FlexDB endpoint
pyflex.set_flexdb_endpoint("http://flexdb:8090")

# Config singleton
pyflex.config.max_scan_files = 20_000
```

### FlexDataset — Lazy Query Builder

```python
ds = pyflex.open("gs://...")

# ── Inspect (no data read) ──
print(ds)              # FlexDataset: gs://... (MFB), Files: 2847 (12.3 GB), Span: ...
ds.file_count          # int — number of files (after filtering)
ds.total_bytes         # int — total compressed bytes
ds.time_span           # (min_epoch, max_epoch) or None
ds.schema()            # Arrow schema string (reads one file header)
ds.explain()           # QueryPlan with file count, memory estimate, warnings

# ── Filter (returns new FlexDataset, no data read) ──
ds2 = ds.time_range("2026-03-15", "2026-03-16")   # ISO dates
ds2 = ds.time_range("1700000000", "1700003600")    # epoch seconds
ds2 = ds.select("col_a", "col_b")                 # column projection

# ── Execute ──
df = ds2.collect()                    # → Polars DataFrame
table = ds2.to_arrow()                # → PyArrow Table
df = ds2.sql("SELECT * FROM data WHERE airline != '' LIMIT 100")

# ── FlexDB backend: route query to remote FlexDB ──
df = ds.sql("SELECT airline, COUNT(*) FROM data GROUP BY airline",
            backend="flexdb", endpoint="http://flexdb:8090")

# ── Safety: full-scan override ──
df = ds.collect(allow_full_scan=True)  # bypasses >10K file guardrail
```

### PyFlexConfig — Scan Guardrails

```python
cfg = pyflex.config  # module-level singleton

cfg.max_scan_files       # 10,000 (default) — blocks collect() without time_range
cfg.max_scan_gb          # 50.0 (default)
cfg.warn_threshold_files # 2,000 (default) — explain() prints WARNING
cfg.interactive          # True (default) — auto-detected from tty/Jupyter
```

### Spatial UDFs (DataFusion SQL)

Available in `ds.sql()` queries:

```sql
-- Haversine distance in meters
SELECT st_distance_m(latitude, longitude, 51.47, -0.45) AS dist_m FROM data

-- Bounding box containment
SELECT * FROM data
WHERE st_point_in_bbox(latitude, longitude, 40.0, -60.0, 60.0, -10.0)

-- Combined: flights within 200km of Heathrow
SELECT macaddress, altitude,
       ROUND(st_distance_m(latitude, longitude, 51.47, -0.45) / 1000.0, 1) AS dist_km
FROM data
WHERE st_distance_m(latitude, longitude, 51.47, -0.45) < 200000
ORDER BY dist_km
```

| Function | Args | Returns |
|----------|------|---------|
| `st_distance_m` | `(lat1, lon1, lat2, lon2)` | `Float64` — meters (Haversine) |
| `st_point_in_bbox` | `(lat, lon, min_lat, min_lon, max_lat, max_lon)` | `Boolean` |

---

## Supported Formats

| Format | Extension | Decoder | Notes |
|--------|-----------|---------|-------|
| MetricFlex (MFB) | `.mfb.gz`, `.mfb` | `flexstream_mfb::decode_flexstream_mfb()` | Primary streaming output |
| GeoFlex (GFB) | `.gfb.gz`, `.gfb` | `gfb::read_gfb_base()` + per-epoch `gfb_to_record_batch()` | Flight tracks, multi-epoch |
| H3Flex (H3F) | `.h3f.gz`, `.h3f` | `flexstream_mfb::decode_flexstream_mfb()` | H3 hexagonal aggregation |

Format auto-detection is based on file extension. GFB files are expanded across all epochs (each epoch → one RecordBatch).

---

## Manifest Engine — File Discovery

`FlexManifest::discover()` lists all data files from GCS or a local directory:

1. **List** files via `object_store::list()` (async stream)
2. **Filter** to data files (`.mfb.gz`, `.gfb.gz`, `.h3f.gz`)
3. **Extract** epoch from filename pattern `-w{epoch}-s{shard}.` (regex)
4. **Sort** by `(window_start, shard_id)` for consistent ordering

**Time-range pruning** is pure filename math — `O(N)` filter on the epoch extracted from filenames. Zero bytes are read from the actual data files.

```python
ds = pyflex.open("gs://my-bucket/data/usage-metrics/")
# Instant: only lists GCS objects, no data downloaded

ds2 = ds.time_range("2026-03-15", "2026-03-16")
# Instant: filters file list by filename timestamps
# ds.file_count=2847 → ds2.file_count=24 (pruned by filename epoch)
```

---

## Build & Development

### Prerequisites

```bash
# Rust toolchain
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Python venv
cd services/pyflex
python3 -m venv .venv
source .venv/bin/activate
pip install maturin polars pyarrow pytest
```

### Build (development mode)

```bash
cd services/pyflex
source .venv/bin/activate
maturin develop --release
```

This compiles the Rust code and installs the `pyflex` Python package into the active venv. The `--release` flag enables optimizations (LTO, strip).

### Run Tests

```bash
cd services/pyflex
source .venv/bin/activate
pytest tests/ -v
```

Tests generate valid MFB v2 binary files programmatically — no external data required. The test suite covers:

| Test Class | Coverage |
|-----------|---------|
| `TestModuleAPI` | Import, version, config singleton |
| `TestConfig` | Defaults, mutation, repr |
| `TestDatasetOpen` | Local dir open, empty dir, repr, time_span |
| `TestTimeRange` | Prune to 1/2/0/all files, chaining, ISO date parsing |
| `TestExplain` | Plan output, time-range plan, large dataset warnings |
| `TestSchema` | Column names from file header |
| `TestToArrow` | PyArrow Table, row count, columns, values, dict strings, floats |
| `TestCollect` | Polars DataFrame, row count, types, time range, filter/agg/group_by, lazy |
| `TestGuardrails` | Warning on large unfiltered, no warning with filter |
| `TestSelect` | Column projection in explain() |
| `TestSQL` | DataFusion SQL expressions, generate_series |

### Run Examples

```bash
cd services/pyflex
source .venv/bin/activate

# Query latest IPFIX data (Polars API)
python examples/query_latest_ipfix.py

# Same query using DataFusion SQL
python examples/query_latest_ipfix_sql.py

# Spatial queries on NDR flight tracks
python examples/spatial_query_ndr.py
```

> [!NOTE]
> Examples that read from `gs://my-bucket/` require GCP authentication (`gcloud auth application-default login`).

---

## Common Patterns

### Pattern 1: Latest N minutes of streaming data

```python
import pyflex

ds = pyflex.open("gs://my-bucket/data/usage-metrics/")
max_ts = ds.time_span[1]

latest = ds.time_range(str(max_ts - 600), str(max_ts + 1))  # last 10 min
print(latest.explain())  # preview before collecting
df = latest.collect()
```

### Pattern 2: SQL aggregation on time-bounded data

```python
ds = pyflex.open("gs://my-bucket/data/usage-metrics/")
latest = ds.time_range("2026-03-15", "2026-03-16")

result = latest.sql("""
    SELECT
        mt_mac,
        ROUND(SUM(CAST(incoming_octets AS DOUBLE)) / 1e9, 3) AS total_gb,
        COUNT(*) AS records
    FROM data
    WHERE mt_mac != '000000000000'
    GROUP BY mt_mac
    ORDER BY total_gb DESC
    LIMIT 10
""", allow_full_scan=True)
print(result)
```

### Pattern 3: Spatial analysis on GFB flight tracks

```python
ds = pyflex.open("gs://my-bucket/data/flight-tracks/")
max_ts = ds.time_span[1]
latest = ds.time_range(str(max_ts - 300), str(max_ts + 1))

# Flights within 200km of Heathrow
result = latest.sql("""
    SELECT macaddress, altitude,
           ROUND(st_distance_m(latitude, longitude, 51.47, -0.45) / 1000.0, 1) AS dist_km
    FROM data
    WHERE st_distance_m(latitude, longitude, 51.47, -0.45) < 200000
    ORDER BY dist_km LIMIT 20
""")
```

### Pattern 4: Polars-native analysis (no SQL)

```python
import polars as pl

ds = pyflex.open("gs://my-bucket/data/usage-metrics/")
df = ds.time_range("2026-03-15", "2026-03-16").collect()

# Filter + aggregate with Polars
result = (
    df.filter(pl.col("mt_mac") != "000000000000")
    .with_columns(
        (pl.col("incoming_octets") + pl.col("outgoing_octets")).alias("total_octets")
    )
    .group_by("mt_mac")
    .agg(
        (pl.col("total_octets").sum() / 1e9).round(3).alias("total_gb"),
        pl.col("mt_mac").count().alias("records"),
    )
    .sort("total_gb", descending=True)
    .head(10)
)
```

### Pattern 5: FlexDB remote query (zero-copy Arrow IPC)

```python
import pyflex

# Set default endpoint once
pyflex.set_flexdb_endpoint("http://flexdb:8090")

# Direct FlexDB query — uses FlexDB's shard cache for warm reads
df = pyflex.flexdb("""
    SELECT airline, COUNT(*) AS flights, AVG(demand_mbps) AS avg_demand
    FROM aircraft_tracks
    WHERE _epoch BETWEEN 0 AND 1440
    GROUP BY airline
    ORDER BY avg_demand DESC
    LIMIT 10
""")
print(df)

# Same query but return PyArrow Table for Arrow-level control
table = pyflex.flexdb_arrow("SELECT COUNT(*) FROM demand_metrics")
```

### Pattern 6: Local vs FlexDB routing on same dataset

```python
import pyflex

ds = pyflex.open("gs://my-bucket/data/mobile-demand-sim/")

# Small scan → local (fast, no network)
df_local = ds.time_range("2026-03-15T00:00", "2026-03-15T01:00") \
             .sql("SELECT * FROM data LIMIT 100")

# Large scan → FlexDB (cached shards, server-side aggregation)
df_remote = ds.sql(
    "SELECT region_name, AVG(demand_mbps) FROM data GROUP BY region_name",
    backend="flexdb", endpoint="http://flexdb:8090"
)
```

---

## Internal Architecture

### Concurrency Model

- **Global Tokio runtime**: `once_cell::Lazy<Runtime>` — created once, shared across all calls
- **Local file reads**: Each file spawns a `tokio::spawn` task with `Semaphore(32)` bounding
- **FlexDB remote**: Uses `reqwest` async HTTP client through the shared Tokio runtime
- **Thread safety**: `FlexDataset` is `Clone + Send` — safe across Python threads
- File decode is CPU-bound (decompression + format parsing) — Tokio's multi-thread scheduler handles this

### Error Handling

- Rust errors → `PyRuntimeError` via `pyo3::exceptions`
- Individual file read failures log warnings but don't abort the batch (graceful degradation)
- Empty results return `Err("No data files found")`

### GCS Authentication

Uses `object_store::gcp::GoogleCloudStorageBuilder::new()` which respects:
1. `GOOGLE_APPLICATION_CREDENTIALS` env var
2. `gcloud auth application-default login` credentials
3. GKE Workload Identity (when running in K8s)
