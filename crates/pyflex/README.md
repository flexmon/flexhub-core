# PyFlex

PyFlex is a Python library that allows data scientists and analytics applications to read and write flex shard files (SHD4, `.shd4`) directly using [Polars](https://pola.rs/) DataFrames and [PyArrow](https://arrow.apache.org/) Tables.

When native C++ or Rust systems pass data to Python, the conversion often incurs significant overhead: each row must be converted into a Python object (`PyObject`), allocating memory on the Python heap and triggering interpreter overhead.

PyFlex uses [PyO3](https://pyo3.rs/) and the **Apache Arrow C Data Interface** to transfer data between Rust and Python:

- Data is read from cloud storage (Google Cloud Storage or Amazon S3) or local disk and decoded into Arrow memory buffers in native code.
- Instead of copying data into Python-managed memory, PyFlex passes pointers to the Arrow buffers directly to Polars (`pl.from_arrow()`). This pointer exchange takes less than a microsecond, allowing Python scripts to analyze gigabyte-scale datasets with minimal memory overhead.
- In reverse, Python analytics pipelines can encode Polars DataFrames and PyArrow Tables directly into `.shd4` binary files using native Rust encoders without intermediate file translation.

---

## How PyFlex Accesses and Encodes Data

1. **Local Direct Read:** For ad-hoc queries, PyFlex reads the dataset manifest directly from cloud storage, calculates which files match the requested time range, and downloads only those files. If specific columns are requested, it reads only the byte ranges for those columns.
2. **Remote SQL via FlexDB:** For complex aggregations across long historical time ranges, PyFlex can route SQL queries to a remote [FlexDB](../flexdb/README.md) cluster. The server executes the query and streams results back as an Arrow IPC stream, which PyFlex maps directly into a Polars DataFrame.
3. **Embedded DataFusion SQL:** When running locally without a database server, PyFlex includes an embedded Apache DataFusion engine, allowing Python scripts to execute SQL queries directly against loaded datasets.
4. **Direct Binary Encoding:** Python pipelines can convert Polars DataFrames and PyArrow Tables directly into shard binaries using `pyflex.encode_shard(df, epoch_count, entity_count)`, which writes SHD4 (Arrow buffers, nulls kept; see [`docs/architecture/formats/shd4.md`](../../docs/architecture/formats/shd4.md)).

---

## Canonical Documentation

For detailed architectural specifications and design rationale, refer to the documentation in the root `docs/` directory:

- **System Architecture:** [PyFlex Architecture](../../docs/architecture/components/pyflex.md) — The dual execution pathways, the Arrow C Data Interface (`ArrowArray`, `ArrowSchema`), pointer ownership transfer, and full API signatures.
- **Developer Guide:** [PyFlex Developer Guide](../../docs/developers/pyflex-guide.md) — Installation options, spatial query examples, time-series windowing, Polars aggregations, and performance best practices.
- **Zero-Copy Architecture:** [Zero-Copy Architecture](../../docs/architecture/zero-copy-architecture.md) — End-to-end memory alignment across the platform.
- **Ecosystem Guide:** [Ecosystem Guide](../../docs/ecosystem-guide.md) — How PyFlex interacts with FlexStream, FlexDB, and client applications.

---

## Developer Workflows

### Prerequisites
- Python $\ge$ 3.9 (tested on 3.9 and 3.14)
- For source builds: [Rust Toolchain](https://rustup.rs/) (latest stable, or $\ge$ 1.83) and `maturin`.

PyFlex talks to PyArrow through the Arrow C Data Interface directly (`src/arrow_bridge.rs`) rather than through Arrow's `pyarrow` feature, so its PyO3 version isn't tied to the Arrow/DataFusion version the rest of the workspace uses and can follow new Python releases.

### Installation

#### Option 1: Install Pre-Built Wheel
```bash
pip install keyrings.google-artifactregistry-auth
pip install pyflex --index-url https://us-east4-python.pkg.dev/my-gcp-project/gsn-python-repo/simple/
```

#### Option 2: Build from Source
```bash
# 1. Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate

# 2. Install build dependencies
pip install maturin polars pyarrow pytest

# 3. Build and install the extension into your virtual environment
maturin develop --release
```

### Running Tests and Examples
```bash
# Run the test suite
pytest tests/

# Run the IPFIX telemetry example
python examples/query_latest_ipfix.py

# Run the spatial query example
python examples/spatial_query_ndr.py
```

---

## Code Examples

### 1. Reading Data into Polars
```python
import pyflex

# Inspect metadata (reads manifest only, no data downloaded)
ds = pyflex.open("gs://your-bucket/data/level2-ipfix-usage-metrics-us/")
print(ds)

# Filter by time range (derives file names mathematically)
ds_filtered = ds.time_range("2026-03-15T00:00:00Z", "2026-03-15T01:00:00Z")

# Materialize into Polars via zero-copy pointer transfer
df = ds_filtered.select(["mt_mac", "incoming_octets"]).collect()
print(df.head())
```

### 2. Querying via FlexDB
```python
import pyflex

# Route queries to a remote FlexDB instance
pyflex.set_flexdb_endpoint("http://flexdb:8090")

df = pyflex.execute_sql("""
    SELECT 
        airline, 
        SUM(revenue_usd) AS total_revenue 
    FROM airline_revenue 
    GROUP BY airline 
    ORDER BY total_revenue DESC 
    LIMIT 5
""")
print(df)
```

### 3. Encoding a DataFrame to `.shd4`
```python
import pyflex

# Encode a Polars DataFrame or PyArrow Table directly into an SHD4 binary payload.
# Rows are epoch_count × entity_count (here 60 epochs of len(df) // 60 entities).
shard_bytes = pyflex.encode_shard(df, epoch_count=60, entity_count=len(df) // 60)

with open("output_metrics.shd4", "wb") as f:
    f.write(shard_bytes)
```

---

## Directory Structure

```
crates/pyflex/
├── src/           # Rust PyO3 extension and Arrow C FFI implementation
├── python/        # Python wrapper module and type stubs
├── examples/      # Sample analysis scripts
├── tests/         # Pytest test suite
├── Cargo.toml     # Rust crate configuration
├── pyproject.toml # Maturin packaging configuration
└── USER_GUIDE.md  # Quick reference for data scientists
```
