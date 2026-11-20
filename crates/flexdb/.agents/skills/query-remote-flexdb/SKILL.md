---
name: query-remote-flexdb
description: Guide to querying a remote FlexDB instance. Covers virtual time columns (_epoch, _window_start, _window_end), time-range querying best practices, schema discovery, and PyFlex integration for zero-copy remote execution.
---

# Querying Remote FlexDB

This skill provides the best practices and required knowledge for interacting with a running, remote FlexDB instance over HTTP or through the PyFlex SDK.

FlexDB is a zero-copy, coordinatorless SQL engine built on Apache DataFusion. It serves *Flex formats (MFB, GFB, H3F) and natively supports Arrow IPC for high-throughput responses.

## 1. Virtual Columns for Time

FlexDB automatically derives and injects explicit virtual columns completely mapping both physical storage shard boundaries AND logical metric aggregations. It's critical to understand the distinction:

### Physical Storage Boundaries
- `_epoch` (UInt32): The relative temporal partitioning index mapping the exact shard file in GCS (e.g. interval bucket #500). Use this sequentially filtering as the physical **primary key**.
- `_epoch_start` (Timestamp(Seconds, UTC)): The exact 64-bit UTC start time defining when the base `_epoch` shard file functionally began receiving writes.
- `_epoch_end` (Timestamp(Seconds, UTC)): The absolute UTC boundary mapped out linearly where the physical shard's data domain ends.

### Logical Aggregation Boundaries
When the upstream pipeline specifically conducts temporal mathematical grouping elements (e.g. tumbling clusters over 10-seconds natively occurring within a larger 60-second `_epoch` container), these fields strictly map the exact temporal mathematics of the aggregate query group calculation:
- `_window_start` (Timestamp(Seconds, UTC)): The calculated start bounding edge of the specific aggregation window metrics calculation.
- `_window_end` (Timestamp(Seconds, UTC)): The calculated end bounds mathematically closing that target analytical timeframe.

> [!WARNING]  
> The physical *Flex files mapping on GCS strictly rely natively on `_epoch` resolution. Restricting queries ONLY via `_window_start` without explicitly adding a constraining `WHERE _epoch BETWEEN ...` parameter will trigger massive full-table scan fetching loops!

## 2. Best Practices for Querying Time

### Deterministically finding the latest data

When querying live streaming data, the first step is always to anchor your query to the latest available epoch. Do not rely on local system time.

**Pattern for latest epoch:**
```sql
-- Find the maximum epoch natively:
SELECT MAX(_epoch) FROM <table_name>;

-- If your system utilizes time-controllers that operate in seconds:
SELECT MAX(_epoch) * 60 AS max_seconds FROM <table_name>;
```

### Filtering Time (Shard Pruning)

Always include explicit `_epoch` ranges in your `WHERE` clause. This allows FlexDB's `TableProvider` to prune shards and prevent downloading out-of-bounds shard files from GCS.

**Good (Prunes Shards):**
```sql
-- Queries the last hour of data (assuming 1-minute epochs)
SELECT * FROM <table_name> 
WHERE _epoch BETWEEN (SELECT MAX(_epoch) - 60 FROM <table_name>) AND (SELECT MAX(_epoch) FROM <table_name>);
```

## 3. Discovering Tables and Schemas

Because FlexDB is schema-on-read driven by `*.manifest.json` files, the available tables dynamically update based on GCS contents.

### Via HTTP API

You can inspect the running registry using the `/tables` endpoint on the remote FlexDB URL:
```bash
# Returns a JSON array of all registered tables and their columnar schemas
curl http://<flexdb_remote_url>/tables
```

### Via Interactive REPL

If you are shell-execing into a pod or running FlexDB locally:
```bash
# List all registered tables
> .tables

# Show the exact schema for a specific table
> .schema <table_name>
```

## 4. PyFlex Best Practices

When writing Python scripts to consume data, `PyFlex` should be your primary interface for delegating heavy analytical queries to the remote FlexDB instance.

### Routing Queries Server-Side
By default, `ds.collect()` and `ds.sql()` evaluate locally by fetching files from GCS. For large aggregations, route to FlexDB to leverage its in-memory Shard Cache and server-side compute.

```python
import pyflex

pyflex.set_flexdb_endpoint("http://<flexdb_remote_url>")

ds = pyflex.open("gs://my-bucket/data/my-dataset/")

# The query evaluates on FlexDB; only the resulting 10 rows are returned over the network.
df = ds.sql(
    "SELECT category, AVG(demand_mbps) FROM data GROUP BY category ORDER BY 2 DESC LIMIT 10",
    backend="flexdb" 
)
```

### Zero-Copy Pipeline
When executing remote queries, FlexDB responds using the **Arrow IPC** format by default (`application/vnd.apache.arrow.stream`). 

**Best Practice:** Do not ask FlexDB to return JSON unless you are debugging in `curl`. When using PyFlex `pyflex.flexdb(...)`, the Arrow IPC stream is automatically decoded into Arrow C FFI pointers and shipped natively into a Polars DataFrame. This achieves zero-copy deserialization and provides a 10-100x speedup over parsing JSON text.
