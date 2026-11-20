# PyFlex Data Scientist User Guide

PyFlex is a zero-copy Python SDK specifically built to analyze the *Flex binary formats (MFB, GFB, H3F). It leverages native Rust bindings (PyO3) and an embedded DataFusion SQL engine to push down telemetry filters, reading massive geospatial datasets directly from Google Cloud Storage (`gs://`) into Polars DataFrames in seconds.

---

## 1. Installation

PyFlex is distributed securely as a pre-compiled Python wheel via a private Google Cloud Artifact Registry. **No Rust toolchain is required.**

To install the latest release directly into your Jupyter Notebook or local `.venv` environment:

1. Install the GCP auth plugin for pip:
```bash
pip install keyrings.google-artifactregistry-auth
```

2. Point PIP to your private registry and install:
```bash
pip install pyflex --index-url https://us-east4-python.pkg.dev/my-gcp-project/gsn-python-repo/simple/
```

> **Authentication:** `pyflex` automatically inherits your local GCP application-default credentials. If you encounter HTTP 401s during installation or while querying datasets, run:
> `gcloud auth application-default login`

---

## 2. Listing Available Datasets

Because PyFlex is stateless, datasets are simply bucket prefixes within GCS that contain compressed Flex telemetry files. You can list available datasets directly using native GCP tools or Python libraries.

### Using the Python `google-cloud-storage` library:
```python
from google.cloud import storage

client = storage.Client()
blobs = client.list_blobs("YOUR_BUCKET", prefix="data/", delimiter="/")

print("Available PyFlex Datasets:")
for prefix in blobs.prefixes:
    print(f"gs://YOUR_BUCKET/{prefix}")
```

### Using Terminal/Jupyter Magic:
```bash
!gcloud storage ls gs://YOUR_BUCKET/data/
```

---

## 3. Time Mensurate Queries

PyFlex does extreme partition-pruning based on the file timestamp boundaries, meaning you can query narrow time bounds over massive datasets without downloading unnecessary data.

### Querying exact Unix Epoch timestamps:
```python
import time
import pyflex

# Load dataset handle (instantaneous, only reads manifest catalog)
ds = pyflex.open("gs://YOUR_BUCKET/data/level2-ipfix-usage-metrics-us/")

now = int(time.time())
start_epoch = str(now - 3600)  # Past hour
end_epoch = str(now)

# Execute the time partition and collect exactly the bounds into memory
df = ds.time_range(start_epoch, end_epoch).collect()
print(df)
```

### Querying ISO Date Ranges (Multi-day):
```python
import pyflex

ds = pyflex.open("gs://YOUR_BUCKET/data/ndr-flight-tracks/")

# .time_range() allows strict ISO date boundaries.
# allow_full_scan=True is required if the query breaches the internal config bounds limits
df = ds.time_range("2026-03-01", "2026-03-15").collect(allow_full_scan=True)
print(df.head())
```

> **Note:** PyFlex provides an `.explain()` function that prints the internal logical plan, forecasting how many files and raw bytes will be downloaded over the network.
> `print(ds.time_range("2026-03-15", "2026-03-16").explain())`

---

## 4. Aggregation Queries (SQL vs Polars)

PyFlex allows two powerful ways to analyze aggregations and group geometries. 
1. **Embedded SQL (DataFusion):** Executes complex aggregations entirely in Rust natively, yielding the finalized `polars.DataFrame`. 
2. **Polars Lazy API:** Reads the raw columns into `polars` first, allowing chained dataframe analytics workflows.

### Example A: DataFusion SQL Aggregation
You can execute complex DataFusion SQL via `ds.sql()`. The dataset is automatically registered as the table `data`.

```python
import pyflex

ds = pyflex.open("gs://YOUR_BUCKET/data/level2-ipfix-usage-metrics-us/")
latest_metrics = ds.time_range("2026-03-15", "2026-03-16")

# Find the top 10 MAC addresses by data ingestion volume, executed purely in Rust.
sql_result = latest_metrics.sql("""
    SELECT
        mt_mac,
        ROUND(SUM(CAST(incoming_octets AS DOUBLE)) / 1e9, 3) AS total_gb_in,
        COUNT(*) as total_records
    FROM data
    WHERE mt_mac != '000000000000'
    GROUP BY mt_mac
    ORDER BY total_gb_in DESC
    LIMIT 10
""")

print(sql_result)
```

### Example B: Native Polars Aggregation 
By invoking `.collect()`, PyFlex utilizes Arrow C-Data FFI to seamlessly hand the memory pages over to the Polars runtime without allocating duplicate RAM.

```python
import polars as pl
import pyflex

ds = pyflex.open("gs://YOUR_BUCKET/data/level2-ipfix-usage-metrics-us/")

# Filter the time range, and specifically select ONLY the required columns.
# This pushes down the column projection to the decoder, reducing RAM.
df = (
    ds.time_range("2026-03-15", "2026-03-16")
      .select("mt_mac", "incoming_octets")
      .collect()
)

# Leverage the native Polars declarative API
polars_result = (
    df.filter(pl.col("mt_mac") != "000000000000")
      .group_by("mt_mac")
      .agg(
          (pl.col("incoming_octets").sum() / 1e9).round(3).alias("total_gb_in"),
          pl.col("mt_mac").count().alias("total_records")
      )
      .sort("total_gb_in", descending=True)
      .head(10)
)

print(polars_result)
```

---

## 5. Spatial Operations (Embedded GIS SQL)

PyFlex embeds several custom geospatial queries strictly into the SQL Engine (`DataFusion`). This allows Data Scientists to run high-speed bounding box queries without moving data into slow coordinate projection libraries like `geopandas`.

### Bounding Box Aggregation Filter
```python
import pyflex

ds = pyflex.open("gs://YOUR_BUCKET/data/ndr-flight-tracks/")
latest = ds.time_range("2026-03-15", "2026-03-16")

# Aggregate total flight points strictly within the North Atlantic corridor bounding box
flights = latest.sql("""
    SELECT 
        airline,
        COUNT(*) as total_telemetry_pings,
        MAX(altitude) as max_altitude_meters
    FROM data
    WHERE st_point_in_bbox(latitude, longitude, 40.0, -60.0, 60.0, -10.0)
    GROUP BY airline
    ORDER BY total_telemetry_pings DESC
""")

print(flights)
```

### Haversine Distance Filter
```python
# Track aircraft specifically within 200km of Heathrow Airport (51.47°N, -0.45°E)
heathrow_proximity = latest.sql("""
    SELECT airline, macaddress, altitude,
           ROUND(st_distance_m(latitude, longitude, 51.47, -0.45) / 1000.0, 1) AS dist_km
    FROM data
    WHERE st_distance_m(latitude, longitude, 51.47, -0.45) < 200000
    ORDER BY dist_km
    LIMIT 20
""")

print(heathrow_proximity)
```
