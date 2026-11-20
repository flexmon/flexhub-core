# FlexDB Technical Architecture

FlexDB is a coordinatorless, vectorized analytical SQL engine that executes relational and spatial queries directly over immutable columnar shards stored in cloud object storage or local filesystems. Embedded on top of Apache DataFusion and Apache Arrow, FlexDB operates as an autonomous, self-tuning query node that streams query result sets to clients via zero-copy Arrow IPC wire protocols without intermediate row-object serialization or centralized cluster coordination.

---

## 1. System Overview & Execution Model

### 1.1 Form and Function
FlexDB provides standard ANSI SQL query evaluation across the Flex binary format family (`H3Flex`, `GeoFlex`, `MetricFlex`, `DGFlex`, and `LogFlex`). It acts as the analytical query tier of the FlexHub ecosystem, allowing operational dashboards, business intelligence platforms, Python analytical environments (`PyFlex`), and GPU visualizers to query high-velocity time-series datasets.

Unlike traditional distributed analytical databases that maintain dedicated coordinator or master nodes to manage cluster state, maintain distributed catalogs, coordinate consensus protocols (such as Raft or Paxos), and orchestrate distributed query plans, FlexDB is entirely **coordinatorless**:

```
                    ┌──────────────────────────────────────────┐
                    │     K8s Service (ClusterIP)              │
                    │     sessionAffinity: ClientIP (1hr TTL)  │
                    └──────────────────┬───────────────────────┘
                                       │
            ┌──────────────────────────┼──────────────────────────┐
            │                          │                          │
       ┌─────▼─────┐            ┌─────▼─────┐            ┌─────▼─────┐
       │  FlexDB-0 │            │  FlexDB-1 │            │  FlexDB-2 │
       │  2 CPU    │            │  4 CPU    │            │  2 CPU    │
       │  1.5 GiB  │            │  3.0 GiB  │            │  1.5 GiB  │
       │  ┌──────┐ │            │  ┌──────┐ │            │  ┌──────┐ │
       │  │Cache │ │            │  │Cache │ │            │  │Cache │ │
       │  │920 MB│ │            │  │1.8 GB│ │            │  │920 MB│ │
       │  └──────┘ │            │  └──────┘ │            │  └──────┘ │
       └─────┬─────┘            └─────┬─────┘            └─────┬─────┘
             │                        │                        │
             └─────────── Commodity Cloud Storage ─────────────┘
                         (S3 / GCS / Cloudflare R2)
```

Every FlexDB instance is a fully autonomous, identical execution process. Any query node can accept any SQL request, parse the statement, prune partitions mathematically, fetch required byte ranges from shared object storage, execute vectorized physical plans in memory, and stream Arrow record batches directly to the client.

### 1.2 The Invariants of Coordinatorless Execution
Coordinatorless query execution is underpinned by three deterministic architectural invariants:

1. **Immutable, Content-Addressable Storage:** SHD4 shard files (`.shd4`) produced by stream processors or batch writers are write-once, immutable artifacts. Because shard data never mutates in place, query nodes require no distributed locking protocols, invalidation buses, or transaction managers.
2. **Deterministic Mathematical Addressing:** Each dataset is governed by a lightweight `{table}.manifest.json` descriptor defining the schema, epoch duration, and file naming pattern. When a query filters on a time range (e.g., `WHERE _epoch BETWEEN 1710000000 AND 1710003600`), the engine mathematically computes the exact list of shard paths in $O(1)$ time without directory listings or catalog synchronization.
3. **Stateless Scalability with Sticky Routing:** Nodes can be scaled dynamically from 1 to hundreds of replicas behind a standard load balancer. Deploying Kubernetes `sessionAffinity: ClientIP` routes queries from a given client or dashboard session to the same node instance, maximizing local in-memory LRU cache hit ratios without requiring inter-node cache coherence protocols.

---

## 2. Technical Architecture & Internal Subsystems

The internal architecture of a FlexDB instance centers around a shared application state (`AppState`) coordinating query routing, catalog registration, memory allocation, and storage access:

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                                       FlexDB Pod                                        │
│                                                                                         │
│  ┌───────────────────────┐                                                              │
│  │   AutoTuner System    │ ── Probes cgroup v1/v2 memory ceiling & CPU quotas           │
│  └──────────┬────────────┘                                                              │
│             │ Configures                                                                │
│             ▼                                                                           │
│  ┌───────────────────────┐         ┌─────────────────────────────────────────────────┐  │
│  │  HTTP Server Layer    │         │           Flex Format TableProviders            │  │
│  │  (Axum / Tower)       │         │  - H3fTableProvider   (Hexagonal grids)         │  │
│  │  POST /query { sql }  │         │  - GfbTableProvider   (Entity trajectories)     │  │
│  └──────────┬────────────┘         │  - MfbTableProvider   (Scalar metrics)          │  │
│             │                      │  - DgfTableProvider   (Equal-area meshes)       │  │
│             ▼                      │  - LogFlexTableProvider (Event logs & vectors)  │  │
│  ┌───────────────────────┐         └────────────────────────┬────────────────────────┘  │
│  │  Apache DataFusion    │                                  │                           │
│  │  - SQL Parser         │ ◄────────────────────────────────┘                           │
│  │  - Logical Optimizer  │                                                              │
│  │  - Vectorized Physical│ ── Predicate Pushdown:                                       │
│  │    Execution Engine   │    • Epoch range partition pruning (O(1) manifest math)      │
│  └──────────┬────────────┘    • Column projection pruning (HTTP Range requests)         │
│             │                 • Dictionary index translation (SIMD integer scans)       │
│             │                                               │                           │
│             ▼                                               ▼                           │
│  ┌───────────────────────┐         ┌─────────────────────────────────────────────────┐  │
│  │  Arrow IPC Streamer   │         │               Shard Cache Layer                 │  │
│  │  (application/vnd.    │         │  - Byte-weighted Moka LRU Cache                 │  │
│  │   apache.arrow.stream)│         │  - 60% of container memory allocated to cache   │  │
│  └──────────┬────────────┘         └────────────────────────┬────────────────────────┘  │
└─────────────┼───────────────────────────────────────────────┼───────────────────────────┘
              │                                               ▼
              ▼                              ┌──────────────────────────────────┐
    Client (Browser / Python)                │  Cloud Object Storage (S3 / GCS) │
    Zero-Copy Arrow Stream                   │  Targeted HTTP Range Scans       │
                                             └──────────────────────────────────┘
```

### 2.1 Shared Application State (`AppState`)
At runtime, all HTTP requests interact with a shared `AppState` struct:

```rust
pub struct AppState {
    /// DataFusion session context, protected by RwLock for live table registration
    pub ctx: Arc<RwLock<SessionContext>>,
    /// Catalog metadata, supporting dynamic reload without process restarts
    pub catalog: RwLock<Arc<FlexCatalog>>,
    /// Path to the catalog YAML file
    pub catalog_path: Arc<RwLock<String>>,
    /// Shard cache: in-memory decoded Arrow RecordBatch LRU
    pub shard_cache: Arc<cache::ShardCache>,
    /// Concurrency limiter preventing query oversubscription
    pub query_semaphore: Semaphore,
    /// Hardware-calibrated auto-tuning profile
    pub autotune_config: autotune::AutoTuneConfig,
    /// Lock-free Prometheus metrics registry
    pub metrics: metrics::FlexMetrics,
    /// Readiness flag for Kubernetes health probes
    pub ready: AtomicBool,
}
```

### 2.2 Vectorized Execution Engine (Apache DataFusion)
FlexDB embeds Apache DataFusion for query planning, logical optimization, and physical execution:
- **ANSI SQL Compliance:** Supports standard relational expressions, multi-column group-by aggregations, window functions, scalar subqueries, and common table expressions (CTEs).
- **SIMD Evaluation:** Physical execution kernels process 64-byte aligned Apache Arrow record batches. Expressions are compiled into vectorized loops that execute via hardware SIMD intrinsics (AVX-512 on x86_64 or NEON on ARM64).
- **Telemetry & Spatial UDFs:** Custom telemetry functions are registered directly into the DataFusion runtime:
  - `h3_to_parent(h3_index, resolution)`: Computes hexagonal parent cell index mathematically in registers.
  - `h3_to_latlng(h3_index)`: Transforms an H3 cell index to WGS84 geographic coordinates.
  - `st_distance_m(lat1, lon1, lat2, lon2)`: Computes great-circle distance in meters using vectorized Haversine formulas.
  - `st_within_bbox(lat, lon, min_lon, min_lat, max_lon, max_lat)`: Branchless SIMD bounding box evaluation.

### 2.3 Shard Cache Subsystem (`ShardCache`)
To eliminate redundant network I/O across repeated analytical queries:
- **Byte-Weighted LRU:** Implemented using a concurrent `moka` cache where eviction weights correspond to the actual physical byte size of decoded Arrow memory buffers, not simple item counts.
- **Cache Entry Structure:** Cache keys combine dataset URI, shard filename, and column projection masks. Cache values store uncompressed, 64-byte aligned Arrow record batches ready for immediate physical execution.

---

## 3. Memory Architecture & Autonomous Cgroup Auto-Tuning

Hardcoding memory allocations in containerized environments risks Out-Of-Memory termination (`OOMKilled`) or excessive resource idling. FlexDB embeds an autonomous hardware detection sensor that inspects container cgroup limits at startup:

```
Total Container Memory (cgroup ceiling)
┌───────────────────────────────────────────────┬──────────────────────┬───────────┐
│              Shard Cache (60%)                │ Query Execution (30%)│ System    │
│  In-memory decoded Arrow arrays (Moka LRU)    │ Hash joins, buffers  │ (10%)     │
└───────────────────────────────────────────────┴──────────────────────┴───────────┘
```

### 3.1 Autonomous Cgroup Detection
1. **Memory Quota Probing:**
   The auto-tuner reads `/sys/fs/cgroup/memory.max` (cgroup v2) or `/sys/fs/cgroup/memory/memory.limit_in_bytes` (cgroup v1). If running outside a container, it queries total physical system memory.
2. **CPU Quota Probing:**
   The auto-tuner inspects `/sys/fs/cgroup/cpu.max` (cgroup v2) or `cpu.cfs_quota_us` / `cpu.cfs_period_us` (cgroup v1) to calculate the allocated fractional CPU core quota.

### 3.2 Tri-Partite Memory Partitioning
Memory is dynamically partitioned into three operational budgets:
- **Shard Cache Budget (60%):** Dedicated to the in-memory byte-weighted Moka LRU cache.
- **Query Execution Headroom (30%):** Reserved for intermediate hash join state, group-by aggregation tables, and sort buffers generated during query execution.
- **Engine Overhead & OS Buffers (10%):** Allocated to the Tokio runtime, Axum HTTP socket buffers, network DMA buffers, and OS page cache.

### 3.3 Hardware-Governed Concurrency Throttling
To prevent query storms from saturating CPU registers or exhausting memory headroom, FlexDB limits concurrent query execution via an asynchronous semaphore:
$$\text{MaxConcurrentQueries} = \max(2, \; \lfloor \text{AllocatedCPUCores} \times 2 \rfloor)$$
Surging requests wait gracefully in an in-memory FIFO queue rather than triggering unconstrained thread creation or memory thrashing.

---

## 4. Storage Providers & Predicate Pushdown

FlexDB implements custom DataFusion `TableProvider` and `ExecutionPlan` interfaces for every format in the Flex family (`H3fTableProvider`, `GfbTableProvider`, `MfbTableProvider`, and `DgfTableProvider`; LogFlex datasets are served by `MfbTableProvider`). Every provider reads the SHD4 shard format ([SHD4](../formats/shd4.md)).

```
[Incoming SQL Query]
        │
        ▼ (Logical Optimization)
[TableProvider Predicate Analysis]
        │
        ├─────────────────────────────────────────┐
        ▼                                         ▼
[O(1) Epoch Pruning]                     [Column Projection]
Filter: WHERE _epoch BETWEEN t1 AND t2   Only read requested fields
Manifest math resolves shard URIs        Issue HTTP Range headers
        │                                         │
        └────────────────────┬────────────────────┘
                             │
                             ▼
                 [Storage Scan Scheduling]
                 Check ShardCache (LRU)
                 Miss: Fetch byte slice from Cloud Storage
                             │
                             ▼
                 [Vectorized Physical Execution]
                 SIMD filters on dict_string32 arrays
```

### 4.1 Deterministic $O(1)$ Partition Pruning
When an incoming query contains temporal filters (e.g., `WHERE _epoch >= 1710000000 AND _epoch < 1710003600`), the `TableProvider` parses `{table}.manifest.json`. Given the dataset `epochInterval` and file naming template (e.g. `pipeline-w{window_start}.shd4`), the provider mathematically calculates the discrete list of required shard URIs:
$$\text{ShardEpoch} = \left\lfloor \frac{t}{\text{epochInterval}} \right\rfloor \times \text{epochInterval}$$
Irrelevant shard files are pruned prior to physical plan generation without issuing cloud storage directory listing requests (`list_objects`).

### 4.2 Column Projection Pushdown via HTTP Range Requests
Only columns explicitly referenced in the `SELECT` list, `WHERE` clauses, or aggregation expressions are scheduled for I/O. The table provider inspects the shard's SHD4 header index, derives the exact byte offsets and lengths of the target columnar arrays, and issues targeted HTTP `Range` requests (e.g., `Range: bytes=1048576-2097151`). Unreferenced columns remain untouched in object storage.

### 4.3 Inline Dictionary Pushdown
When filtering on categorical string columns (e.g., `WHERE status = 'FAIL'`), the engine reads the shard's inline dictionary block once. The string literal `'FAIL'` is translated to its integer key (e.g., `42`). The physical scan kernel then executes branchless SIMD integer comparisons directly against the underlying `dict_string32` column array without string allocations or character-by-character scans.

---

## 5. API Contracts & Wire Protocol

FlexDB exposes an HTTP API engineered for high-throughput vectorized data transfer:

### 5.1 POST `/query` Endpoint
Executes a SQL statement against registered tables.

- **Headers:**
  - `Content-Type: application/json`
  - `Accept: application/vnd.apache.arrow.stream` (default) or `application/json`
- **Request Body Schema (`QueryRequest`):**
  ```json
  {
    "sql": "SELECT h3_index, AVG(latency_ms) AS avg_lat FROM network_metrics WHERE _epoch >= 1710000000 GROUP BY h3_index",
    "format": "arrow",
    "params_ipc_b64": null
  }
  ```
  `params_ipc_b64` optionally provides a base64-encoded Arrow IPC record batch containing parameterized values (`$1`, `$2`) to bind to the statement.
- **Response Protocol:**
  - **Arrow IPC Mode (`format: "arrow"`):** Serves `application/vnd.apache.arrow.stream` using HTTP/1.1 chunked transfer encoding. As DataFusion physical execution nodes produce `RecordBatch` results in memory, contiguous Arrow byte buffers stream directly onto the TCP socket. Clients ingest the stream via C FFI without row reconstruction.
  - **JSON Mode (`format: "json"`):** Serializes results into a JSON payload containing metadata and row arrays:
    ```json
    {
      "columns": ["h3_index", "avg_lat"],
      "rows": [
        ["8826856235fffff", 14.2],
        ["8826856237fffff", 18.9]
      ],
      "row_count": 2,
      "elapsed_ms": 3.42,
      "rows_scanned": 150000,
      "bytes_scanned": 1228800
    }
    ```

### 5.2 Administrative & Metadata Endpoints
- `GET /tables`: Lists all registered tables, their qualified namespaces (`schema.table`), format types, and manifest paths.
- `GET /list-files?table={table}`: Returns the resolved list of physical shard files associated with a table.
- `GET /data/*path`: Direct storage proxy endpoint streaming raw shard files or range bytes.
- `POST /catalog/reload`: Instructs the node to reload `catalog.yaml` from disk or cloud storage, updating table registrations atomically via `RwLock` without interrupting active query execution.
- `GET /health`: Liveness and readiness probe endpoint verifying container health and storage connectivity.

### 5.3 Catalog Configuration (`catalog.yaml`)
Table schemas and storage locations are declared in a centralized or local catalog file:

```yaml
version: 1
catalog:
  datasets:
    - name: "flight_trajectories"
      format: "geoflex"
      manifest: "gs://telemetry-analytics/aircraft/manifest.json"
      cache_enabled: true

    - name: "cell_throughput"
      format: "h3flex"
      manifest: "gs://telemetry-analytics/h3_metrics/manifest.json"
      cache_enabled: true

    - name: "system_logs"
      format: "logflex"
      manifest: "gs://telemetry-analytics/logs/manifest.json"
      cache_enabled: false
```

---

## 6. Workload Domain Isolation & Topology Patterns

Because FlexDB nodes are stateless and read from shared cloud object storage, deployments avoid shared monolithic database clusters. Instead, instances are partitioned into dedicated **Workload Domains**:

```
                              [ Commodity Cloud Storage (S3 / GCS) ]
                                          ▲
                                          │ Shared Object Reads
                ┌─────────────────────────┼─────────────────────────┐
                │                         │                         │
       ┌────────▼────────┐       ┌────────▼────────┐       ┌────────▼────────┐
       │ Operational DB  │       │  Analytics DB   │       │   Spatial DB    │
       │ (Live Dashboards│       │ (Ad-hoc BI & ML)│       │ (4D WebGPU UI)  │
       │ 4 Pods (Fast LRU)       │ 12 Pods (Scaled)│       │ 2 Pods (Range IO│
       └─────────────────┘       └─────────────────┘       └─────────────────┘
```

1. **Operational Monitoring Domain:** Sized with high cache-to-CPU ratios (60% RAM, low query timeouts) to serve real-time operational monitoring dashboards and sub-second health checks.
2. **Executive & Ad-Hoc Analytics Domain:** Sized with higher CPU allocations and concurrency limits to evaluate multi-day aggregations, trend rollups, and feature extraction queries.
3. **Spatial Visualization Domain:** Sized for high-throughput network egress, streaming contiguous trajectory and hexagonal geometry arrays directly to browser WebGPU visualizers.

This domain isolation eliminates cross-workload interference, ensuring expensive ad-hoc queries never stall mission-critical operational health monitoring.

---

## 7. Observability & Operational Metrics

FlexDB instruments all internal subsystems with lock-free atomic Prometheus counters and histograms, exposed at `GET /metrics`:

| Metric Name | Type | Description |
|---|---|---|
| `flexdb_query_duration_seconds` | Histogram | End-to-end query execution latency bucketed by percentiles. |
| `flexdb_active_queries` | Gauge | Number of queries currently executing. |
| `flexdb_queued_queries` | Gauge | Queries queued waiting for concurrency semaphore slots. |
| `flexdb_cache_hits_total` | Counter | Shard requests served directly from the Moka LRU cache. |
| `flexdb_cache_misses_total` | Counter | Shards fetched from cloud object storage over the network. |
| `flexdb_cache_bytes_used` | Gauge | Total physical RAM bytes occupied by cached Arrow batches. |
| `flexdb_storage_bytes_read_total` | Counter | Total volume of bytes retrieved from cloud object storage. |
| `flexdb_memory_limit_bytes` | Gauge | Detected container cgroup memory ceiling. |
| `flexdb_catalog_reload_total` | Counter | Number of successful catalog live-reloads executed. |
