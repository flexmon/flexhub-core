# PyFlex Technical Architecture

PyFlex is a zero-copy Python SDK and C FFI bridge compiled in native Rust via `PyO3`. It exposes the Flex binary format family (`H3Flex`, `GeoFlex`, `MetricFlex`, `DGFlex`, and `LogFlex`) directly to Python analytical runtimes—including Polars, PyArrow, and NumPy—without memory duplication or intermediate serialization. PyFlex incorporates both a local embedded query engine with client-side partition pruning and a vectorized remote client for streaming execution against FlexDB clusters.

---

## 1. System Overview & Execution Model

### 1.1 Form and Function
Python is the standard language for data science, machine learning, and operational telemetry research. However, moving data between compiled systems and Python environments typically incurs severe computational penalties:
- **`PyObject` Heap Overhead:** Instantiating Python objects for millions of telemetry rows consumes 4× to 10× the raw binary size. Each value incurs an 8-byte pointer, a 16-byte object header, dynamic reference counting churn, and Global Interpreter Lock (GIL) contention.
- **Serialization Tax:** Conventional workflows export database results to intermediate CSV, JSON, or Parquet files before Python can ingest them, saturating CPU cycles with redundant encode/decode loops.

PyFlex eliminates these boundaries through **direct C-level memory interoperability**. Compiled as a native C-extension module, it operates as an in-process bridge between Rust-allocated columnar memory slabs and Python dataframes.

```
┌────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                           Python Application                                           │
│                        (Jupyter Notebooks / Airflow Pipelines / PyTorch Scripts)                       │
│                                                                                                        │
│  ┌──────────────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │                                          PyFlex Python API                                       │  │
│  │     pyflex.open()            pyflex.flexdb()            pyflex.execute_sql()                     │  │
│  │     dataset.time_range()     dataset.select()           dataset.collect()                        │  │
│  └───────────────────┬──────────────────────────────────────────────┬───────────────────────────────┘  │
│                      │                                              │                                  │
│             LOCAL EXECUTION PATH                           REMOTE EXECUTION PATH                       │
│                      │                                              │                                  │
├──────────────────────┼──────────────────────────────────────────────┼──────────────────────────────────┤
│                      ▼                                              ▼                                  │
│  ┌────────────────────────────────────────┐      ┌──────────────────────────────────────────────────┐  │
│  │             Rust Engine (PyO3)         │      │             FlexDB Remote Client (Rust)          │  │
│  │                                        │      │                                                  │  │
│  │  ┌──────────────────────────────────┐  │      │  - Asynchronous HTTP client (reqwest)            │  │
│  │  │ FlexManifest Engine              │  │      │  - POST /query { sql }                           │  │
│  │  │ - Epoch range partition pruning  │  │      │  - Header: Accept: application/vnd.apache.arrow  │  │
│  │  │ - Column projection pushdown     │  │      │  - Streams raw Arrow IPC byte batches            │  │
│  │  └────────────────┬─────────────────┘  │      └────────────────────────┬─────────────────────────┘  │
│  │                   │                    │                               │                            │
│  │                   ▼                    │                               │                            │
│  │  ┌──────────────────────────────────┐  │                               │                            │
│  │  │ Native Format Decoders           │  │                               │                            │
│  │  │ - H3Flex Reader (h3f)            │  │                               │                            │
│  │  │ - GeoFlex Reader (gfb)           │  │                               │                            │
│  │  │ - MetricFlex Reader (mfb)        │  │                               │                            │
│  │  │ - DGFlex Reader (dgf)            │  │                               │                            │
│  │  │ -> Emits arrow::RecordBatch      │  │                               │                            │
│  │  └────────────────┬─────────────────┘  │                               │                            │
│  │                   │                    │                               │                            │
│  │                   ▼                    │                               │                            │
│  │  ┌──────────────────────────────────┐  │                               │                            │
│  │  │ Embedded Apache DataFusion       │  │                               │                            │
│  │  │ - In-memory SQL execution        │  │                               │                            │
│  │  │ - Spatial UDFs (st_distance_m)   │  │                               │                            │
│  │  └────────────────┬─────────────────┘  │                               │                            │
│  └───────────────────┼────────────────────┘                               │                            │
│                      │                                                    │                            │
│                      ▼                                                    ▼                            │
│  ┌──────────────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │                            Apache Arrow C Data Interface (PyCapsule)                             │  │
│  │                            Zero-copy pointer transfer across FFI boundary                        │  │
│  └───────────────────────────────────────────┬──────────────────────────────────────────────────────┘  │
│                                              │                                                         │
│                                              ▼                                                         │
│  ┌──────────────────────────────────────────────────────────────────────────────────────────────────┐  │
│  │                     Polars DataFrame / PyArrow Table / NumPy Memory Views                        │  │
│  │                     (Directly references Rust-allocated memory addresses)                        │  │
│  └──────────────────────────────────────────────────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

### 1.2 The Zero-Copy Memory Invariant
PyFlex enforces a strict memory invariant: **Data touches physical memory exactly once.**
- Raw bytes are read from disk or network into a contiguous buffer.
- The format decoder unpacks binary records into 64-byte aligned Apache Arrow array buffers (`RecordBatch`).
- Python consumers (Polars or PyArrow) import the Arrow arrays via memory pointer exchange using the **Apache Arrow C Data Interface**.
- No row objects, temporary strings, or duplicated column arrays are allocated.

---

## 2. Technical Architecture & Subsystems

PyFlex exposes two distinct execution pathways, coordinated by an embedded Tokio runtime:

```rust
pub(crate) static RUNTIME: Lazy<tokio::runtime::Runtime> = Lazy::new(|| {
    tokio::runtime::Runtime::new().expect("Failed to create Tokio runtime")
});
```

### 2.1 Local Execution Pathway (`FlexDataset`)
The local pathway enables data scientists to analyze datasets directly from local NVMe storage or cloud object buckets (GCS/S3) without running database infrastructure:

1. **Manifest Engine (`FlexManifest`):**
   When `pyflex.open()` is called, PyFlex reads `{table}.manifest.json` to load the dataset metadata, epoch interval, column schema, and file naming templates. No telemetry shards are downloaded during dataset opening.
2. **Deterministic Partition Pruning:**
   Calling `.time_range(start, end)` mathematically calculates the discrete list of required shard files:
   $$\text{ShardEpoch} = \left\lfloor \frac{t}{\text{epochInterval}} \right\rfloor \times \text{epochInterval}$$
   Files outside the requested temporal interval are discarded immediately from the scan list.
3. **Column Projection Pushdown:**
   Calling `.select(*columns)` records the target field set. During file ingestion, PyFlex inspects the SHD4 shard header to locate the exact byte offsets of the requested columns, issuing targeted HTTP Range requests or selective OS read offsets to fetch only necessary arrays.
4. **Native Decoders:**
   Contiguous shard byte buffers pass into Rust decoders (`decode_mfb`, `decode_h3f`, `decode_gfb`, `decode_dgf`), which construct Arrow `RecordBatch` instances using SIMD instructions.
5. **Embedded Apache DataFusion Engine:**
   When executing ad-hoc SQL queries locally via `pyflex.execute_sql()`, PyFlex initializes an in-process DataFusion `SessionContext` with pre-registered spatial and temporal UDFs (`st_distance_m`, `h3_to_parent`, `h3_to_latlng`).

### 2.2 Remote Execution Pathway (`flexdb_client`)
When querying massive multi-terabyte datasets spanning weeks or months of history, PyFlex delegates query execution to a remote FlexDB cluster:

1. **Asynchronous HTTP Streaming:**
   `pyflex.flexdb()` issues an HTTP POST request to the remote FlexDB endpoint containing the SQL query and the header `Accept: application/vnd.apache.arrow.stream`.
2. **Socket-to-Arrow Materialization:**
   As FlexDB streams Arrow IPC record batches over the HTTP connection, the PyFlex client reads byte chunks directly using `arrow::ipc::reader::StreamReader`.
3. **Zero-Copy Handoff to Polars:**
   The incoming Arrow batches are handed off to Polars using C FFI pointer exchange, returning an active Polars `DataFrame` to the user.

---

## 3. The Arrow C Data Interface & Pointer Exchange Mechanics

The core mechanism enabling zero-copy interoperability between PyFlex (Rust) and Polars/PyArrow (Python) is the **Apache Arrow C Data Interface**:

```
Cloud / Disk Bytes ──[Decode: 1 Copy]──▶ Arrow RecordBatch ──[C FFI Pointer]──▶ PyCapsule ──[0 Copy]──▶ Polars DataFrame
```

### 3.1 C ABI Structure Representation
The Arrow C Data Interface defines two standardized C structures that allow separate runtime libraries to share memory ownership without linking against each other's binaries:

```c
struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void** buffers;
    struct ArrowArray** children;
    struct ArrowArray* dictionary;
    void (*release)(struct ArrowArray*);
    void* private_data;
};

struct ArrowSchema {
    const char* format;
    const char* name;
    const char* metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema** children;
    struct ArrowSchema* dictionary;
    void (*release)(struct ArrowSchema*);
    void* private_data;
};
```

### 3.2 PyCapsule Memory Hand-off Protocol
1. **Rust Allocation:** The Rust decoder allocates contiguous array buffers for column data, null bitmaps, and offsets using Arrow's 64-byte aligned memory allocator.
2. **Capsule Wrapping:** PyFlex populates the `ArrowArray` and `ArrowSchema` structures and packages their raw pointers into Python `PyCapsule` objects.
3. **Release Callback Registration:** The `release` function pointer is bound to a Rust deallocator. When Python eventually drops all references to the dataframe, the release callback triggers Rust to reclaim the underlying heap memory safely.
4. **Polars Ingestion:** In Python, Polars executes `pl.from_arrow(capsule)`. Polars reads the raw buffer addresses from `ArrowArray.buffers` and claims shared ownership. This transfer executes in **$< 1\,\mu\text{s}$**, regardless of whether the batch contains ten rows or ten million rows.

---

## 4. Manifest-Driven Client Partition Pruning

PyFlex prevents unnecessary network transfer through client-side manifest evaluation:

```python
import pyflex
import polars as pl

# 1. Open dataset metadata (reads only manifest.json, 0 data bytes downloaded)
dataset = pyflex.open("gs://telemetry-analytics/aircraft_trajectories/manifest.json")

# 2. Inspect query cost estimate without executing
print(dataset.explain())

# 3. Deterministic time-range pruning (filters file list mathematically)
filtered = dataset.time_range("2026-03-15T00:00:00Z", "2026-03-15T01:00:00Z")

# 4. Column projection pushdown (fetches only requested byte ranges via HTTP Range)
projected = filtered.select("flight_id", "altitude_ft", "latitude", "longitude")

# 5. Zero-copy materialization into a Polars DataFrame
df: pl.DataFrame = projected.collect()
```

### 4.1 Cost Estimation (`explain()`)
Before downloading large datasets, engineers can inspect execution plans:

```
QueryPlan:
  Files to scan:  60 (1.4 GB)
  Est. memory:    ~2.8 GB (after decompression)
  Time span:      1.0 hours (1710460800 → 1710464400)
  Columns:        ["flight_id", "altitude_ft", "latitude", "longitude"]
```

If a query attempts an unconstrained full-table scan against thousands of files, `explain()` issues explicit warnings to guide the user to apply temporal bounds.

---

## 5. API Reference & Signatures

### 5.1 Module Functions

#### `pyflex.open(path: str) -> FlexDataset`
Opens a Flex dataset from a local filesystem path or cloud storage URI (`gs://...`, `s3://...`). Parses `{table}.manifest.json` and returns a lazy dataset handle.

#### `pyflex.flexdb(sql: str, params: Optional[dict] = None, endpoint: Optional[str] = None) -> polars.DataFrame`
Executes a SQL query against a remote FlexDB instance via HTTP, streams the Arrow IPC response, and materializes a Polars `DataFrame` with zero serialization copies.
- `sql`: Standard SQL statement.
- `params`: Optional parameter mapping bound to query placeholders.
- `endpoint`: Target FlexDB HTTP endpoint (defaults to `http://localhost:8090` or `FLEXDB_ENDPOINT` environment variable).

#### `pyflex.flexdb_arrow(sql: str, params: Optional[dict] = None, endpoint: Optional[str] = None) -> pyarrow.Table`
Identical to `pyflex.flexdb()`, but returns a PyArrow `Table` for pipelines targeting PyArrow native APIs or Ray clusters.

#### `pyflex.execute_sql(query: str) -> pyarrow.Table`
Executes an in-process SQL statement using embedded Apache DataFusion against local or cloud-stored Flex shards.

### 5.2 The `FlexDataset` Class

```python
class FlexDataset:
    def time_range(self, start: str, end: str) -> "FlexDataset":
        """
        Filters the dataset by temporal bounds. Accepts epoch seconds 
        (int/str) or ISO-8601 date strings. Evaluates mathematically 
        against shard filenames without issuing storage I/O.
        """
        ...

    def select(self, *columns: str) -> "FlexDataset":
        """
        Applies column projection pushdown. Only requested column byte 
        offsets are fetched from shard files.
        """
        ...

    def explain(self) -> str:
        """
        Returns execution plan estimates including matched file count, 
        estimated network bytes, and projected memory footprint.
        """
        ...

    def collect(self) -> polars.DataFrame:
        """
        Materializes the filtered dataset into a Polars DataFrame 
        via zero-copy Arrow C Data Interface pointer exchange.
        """
        ...

    def to_arrow(self) -> pyarrow.Table:
        """
        Materializes the filtered dataset into a PyArrow Table.
        """
        ...
```

### 5.3 Low-Level Binary Codecs
PyFlex also exposes direct format encoding and decoding functions for low-level pipeline integrations:
- `pyflex.decode_h3f(buffer: bytes) -> pyarrow.RecordBatch`
- `pyflex.decode_gfb(buffer: bytes) -> pyarrow.RecordBatch`
- `pyflex.decode_mfb(buffer: bytes) -> pyarrow.RecordBatch`
- `pyflex.decode_dgf(buffer: bytes) -> pyarrow.RecordBatch`
- `pyflex.encode_mfb(batch: pyarrow.RecordBatch) -> bytes`
- `pyflex.encode_shard(df, epoch_count: int, entity_count: int) -> bytes` (Polars DataFrame, PyArrow Table or RecordBatch; writes an SHD4 shard)

`encode_mfb` also writes SHD4. The decoders accept SHD4 shard bytes (optionally gzip-wrapped). See [SHD4](../formats/shd4.md).
