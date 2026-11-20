# PyFlex Developer Guide: Zero-Copy Python Analytics

*A practical data science and engineering guide to analyzing Flex datasets in Python using zero-copy Polars DataFrames, local shard execution, and remote FlexDB SQL queries.*

---

## 1. Dual Execution Architecture: Local vs. Remote

PyFlex is designed to support both quick exploratory analysis on local workstations and distributed queries across large datasets:

| Execution Path | How It Works | Recommended Use Case | Latency Profile |
|---|---|---|---|
| **Local Path (`pyflex.open`)** | Embedded Rust engine fetches shards from disk or cloud storage, decodes them into Arrow memory, and hands pointers to Polars via C FFI. | 1 to 500 shard files, time-bounded investigations, local feature engineering, notebook development. | **< 15 ms** per shard file |
| **Remote Path (`pyflex.flexdb`)** | Dispatches SQL queries to an active FlexDB Kubernetes cluster. The cluster scans cached shards and streams Arrow IPC batches back over HTTP. | Multi-day rollups, thousands of shards (10,000+ files), enterprise cluster aggregations. | **< 100 ms** for multi-hour rollups |

```
                                      ┌────────────────────────────────────────────────────────┐
                                      │                      Python API                        │
                                      └──────────────┬──────────────────────────┬──────────────┘
                                                     │                          │
                                    Local Execution Path                Remote Query Path
                                                     │                          │
                                                     ▼                          ▼
                                      ┌────────────────────────┐  ┌────────────────────────────┐
                                      │ Embedded Rust (PyO3)   │  │ Remote FlexDB Cluster      │
                                      │ - Local / GCS decode   │  │ - Distributed cache (Moka) │
                                      │ - Arrow C FFI transfer │  │ - Arrow IPC wire streamer  │
                                      └──────────────┬─────────┘  └─────────────┬──────────────┘
                                                     │                          │
                                                     └───────────┬──────────────┘
                                                                 ▼
                                                  ┌─────────────────────────────┐
                                                  │      Polars DataFrame       │
                                                  │ (Shared memory addresses)   │
                                                  └─────────────────────────────┘
```

---

## 2. Local Direct Shard Access with Polars

### Basic Usage: Open, Prune, and Materialize

The following script opens a dataset manifest, prunes shards mathematically using time boundaries, projects specific columns, and materializes a Polars DataFrame without memory duplication:

```python
import pyflex
import polars as pl

# 1. Open dataset manifest (fetches only manifest metadata, zero data bytes read)
dataset = pyflex.open("gs://telemetry-shards-prod/mobile-demand-sim/manifest.json")

# 2. Apply partition pruning (filters shards based on mathematical epoch boundaries)
# Only shards between epoch 1440 and 1500 will be scheduled for download
time_window = dataset.time_range(start_epoch=1440, end_epoch=1500)

# 3. Column projection (downloads only requested column bytes via HTTP Range requests)
projected = time_window.select(["h3_index", "demand_mbps", "_epoch"])

# 4. Zero-copy materialization into Polars
# Rust memory pointers are transferred via Apache Arrow C FFI PyCapsule
df = projected.collect()

print(f"Loaded {len(df)} rows. Memory allocated: {df.estimated_size() / (1024 * 1024):.2f} MB")
print(df.head())
```

### In-Memory SQL Execution via Embedded DataFusion

PyFlex includes an embedded DataFusion engine, allowing developers to execute SQL queries directly against local shards:

```python
# Execute SQL locally on the dataset
result_df = dataset.sql("""
    SELECT 
        h3_index,
        AVG(demand_mbps) AS avg_demand,
        MAX(demand_mbps) AS peak_demand
    FROM mobile_demand
    WHERE _epoch BETWEEN 1440 AND 1460
    GROUP BY h3_index
    ORDER BY peak_demand DESC
    LIMIT 10
""")

print(result_df)
```

---

## 3. Remote Query Execution via FlexDB

When querying broad historical ranges (e.g., aggregating an entire week across 10,080 shard files), processing locally would saturate workstation network bandwidth. Instead, delegate computation to a remote FlexDB cluster:

```python
import pyflex

# Configure connection to remote FlexDB service
flexdb = pyflex.flexdb(endpoint="http://flexdb.telemetry.svc.cluster.local:8080")

# Query executes server-side across FlexDB's in-memory shard cache
# Result streams back as raw Arrow IPC bytes and loads directly into Polars
df = flexdb.query("""
    SELECT 
        DATE_BIN(INTERVAL '1 hour', to_timestamp(_epoch * 60), TIMESTAMP '1970-01-01') AS window_hour,
        AVG(throughput_mbps) AS avg_throughput,
        SUM(packet_loss_count) AS total_loss
    FROM network_telemetry
    WHERE _epoch >= 0 AND _epoch < 10080
    GROUP BY window_hour
    ORDER BY window_hour ASC
""")

print(df)
```

---

## 4. Built-in Spatial UDFs in PyFlex

PyFlex provides spatial analytical functions out-of-the-box:

```python
# Calculating distance between moving entities and stationary ground stations
df_with_distance = dataset.sql("""
    SELECT 
        callsign,
        latitude,
        longitude,
        st_distance_m(latitude, longitude, 37.7749, -122.4194) AS distance_to_sfo_meters
    FROM flight_tracks
    WHERE _epoch = 120
""")
```

Available spatial functions:
- `st_distance_m(lat1, lon1, lat2, lon2)`: Returns spherical distance in meters.
- `h3_to_latlng(h3_index)`: Decodes an H3 index into centroid coordinates.
- `h3_to_parent(h3_index, resolution)`: Truncates an H3 index to a coarser parent resolution.
- `st_point_in_bbox(lat, lon, min_lon, min_lat, max_lon, max_lat)`: Evaluates bounding box containment.

---

## 5. Agent Skills & Tooling Reference

When developing data science scripts or automation agents that interface with PyFlex, use the following specialized skills:

| Skill Name | Purpose & Capabilities |
|---|---|
| **`pyflex`** | Core Python SDK skill. Guides dataset manifest discovery, query plan verification (`explain()`), zero-copy Polars conversion, and scan memory guardrails. |
| **`env-pointer`** | Resolves local dataset paths, GCS/S3 bucket credentials, and active FlexDB cluster endpoints. |

---

## 6. Slash Commands & Operational Workflows

### `/flex-query`
Interactive query assistant for authoring, testing, and optimizing PyFlex analytical queries.

```bash
/flex-query dataset=gs://telemetry-shards-prod/mobile-demand-sim/manifest.json query="Find top 10 congested cells in epoch 1440"
```

**Workflow Steps:**
1. Inspects the remote dataset manifest and analyzes column data types.
2. Formulates an optimized query that applies epoch partition pruning and column projection.
3. Tests query execution against a local or remote backend, confirming that peak memory usage remains within safe limits.

---

## 7. Realistic Agent Prompts for Python Analytics

### Prompt 1: Zero-Copy Local Dataset Analysis via Agent
> *"Agent: Open the cellular demand dataset at `gs://telemetry-shards-prod/mobile-demand-sim/manifest.json` using `pyflex`. Write a Python script that prunes the dataset to the morning peak (epochs 480 to 540), projects only `h3_index` and `throughput_mbps`, and materializes a Polars DataFrame. Compute the 95th percentile throughput per cell and print the top 20 busiest cells. Ensure zero memory copies and verify that peak memory is under 200 MB."*

### Prompt 2: Delegating Multi-Day Historical Rollups to FlexDB via Agent
> *"Agent: We need to analyze weekly packet loss trends across 10,080 shard files in `network_telemetry`. Writing a local loop will saturate my workstation's network. Use `pyflex.flexdb` connected to `http://flexdb:8080` to run a server-side query binning data into 1-hour windows with average throughput and sum of packet loss. Stream the results back as an Arrow IPC batch directly into a Polars DataFrame and plot the trend with Plotly."*

### Prompt 3: Geospatial Distance Calculation & Trajectory Filtering via Agent
> *"Agent: Load the flight trajectory dataset at `gs://telemetry-shards-prod/flight-tracking/manifest.json` for epoch 120. Using PyFlex's embedded DataFusion engine, run a query with `st_distance_m(latitude, longitude, 37.6213, -122.3790)` to find all aircraft currently within a 50-kilometer radius of San Francisco International Airport (SFO). Return the resulting Polars DataFrame sorted by ascending distance."*

