# FlexDB

FlexDB is an analytical query engine that reads flex shard files (SHD4, `.shd4`) directly from cloud storage and executes SQL queries against them using [Apache DataFusion](https://datafusion.apache.org/) and [Apache Arrow](https://arrow.apache.org/).

In traditional distributed analytical databases (such as Presto, Trino, or Spark SQL), a central coordinator node parses incoming SQL queries, plans execution stages, and distributes query fragments to worker nodes. While this design works well for large batch jobs, coordinators add operational complexity and latency when serving interactive queries against continuous time-series data.

FlexDB uses a **coordinatorless, shared-storage design**:

- Every FlexDB instance is an identical, stateless query node with no inter-node coordination or master election.
- Queries run against immutable `.shd4` binary files stored in Google Cloud Storage, Amazon S3, or local disk.
- Because time-series data is deterministically partitioned by time epoch, individual queries read only the files corresponding to the requested time window, executing locally without data shuffling.

---

## How Query Execution Works

1. **Deterministic Partition Pruning:** The query planner inspects the dataset's manifest (`{table}.manifest.json`) and calculates which shard files cover the requested time interval ($[t_{\text{start}}, t_{\text{end}}]$) using simple arithmetic. No storage directory listing (`LIST` operations) is needed.
2. **Column Projection via Byte-Range Requests:** FlexDB inspects the SHD4 shard header at offset zero to find the exact byte offset and length of each requested column. For remote cloud storage, it issues HTTP range requests to fetch only the required column bytes, leaving unused columns unread.
3. **Bounded Memory Allocation:** Each node divides its available memory into three areas: an in-memory Moka LRU shard cache (60%), DataFusion query execution headroom (30%), and operating system page cache (10%). Parallel query concurrency is bounded by a hardware semaphore to prevent out-of-memory kernel kills (`cgroup OOM`).

---

## Canonical Documentation

For detailed architectural specifications and design rationale, refer to the documentation in the root `docs/` directory:

- **System Architecture:** [FlexDB Architecture](../../docs/architecture/components/flexdb.md) — Internal subsystems, DataFusion integration, TableProvider implementations, memory governance, and the streaming Arrow IPC wire protocol.
- **Developer Guide:** [FlexDB Developer Guide](../../docs/developers/flexdb-guide.md) — Query patterns, catalog configuration (`catalog.yaml`), virtual columns (`_epoch`), spatial joins, and tuning guidelines.
- **Cost Comparison:** [BigQuery vs. FlexDB](../../docs/cost-comparisons/database-serving-bigquery-vs-flexdb.md) — Total cost of ownership, compute vs. storage decoupling, and egress economics.
- **Deployment Blueprints:** [Cloud Deployment Blueprints](../../docs/architecture/cloud-deployment-blueprints.md) — Production Kubernetes deployments, HPA autoscaling, and Workload Identity.
- **Zero-Copy Architecture:** [Zero-Copy Architecture](../../docs/architecture/zero-copy-architecture.md) — Memory alignment from storage to client visualization.

---

## Developer Workflows

### Prerequisites
- [Rust Toolchain](https://rustup.rs/) (latest stable, or $\ge$ 1.75).
- Optional: GCP Application Default Credentials (`gcloud auth application-default login`) when querying `gs://` buckets.

### Build and Run
```bash
# Debug build (faster compilation)
cargo build -p flexdb

# Release build (SIMD vectorization enabled)
cargo build --release -p flexdb

# Run locally against a local demo directory
FLEXDB_DATA_DIR=../../flex-local-demo/data cargo run -p flexdb

# Run against Google Cloud Storage
FLEXDB_DATA_DIR=gs://your-telemetry-bucket/data cargo run --release -p flexdb

# Launch the interactive SQL REPL for local testing
FLEXDB_DATA_DIR=../../flex-local-demo/data cargo run -p flexdb -- --repl
```

### Running Tests
```bash
# Run all unit tests
cargo test -p flexdb

# Run provider-specific integration tests
cargo test -p flexdb --test mfb_test
```

---

## Configuration & Environment Variables

| Variable | Default | Description |
|---|---|---|
| `FLEXDB_DATA_DIR` | `./data` | Local filesystem path or `gs://bucket/prefix` containing datasets and manifests. |
| `PORT` | `8090` | HTTP server port for REST and Arrow IPC endpoints. |
| `FLEXDB_MAX_CONCURRENT_QUERIES` | Available CPU cores | Hardware-bounded semaphore limiting parallel execution to prevent cgroup OOM. |
| `RUST_LOG` | `info` | Logging filter (e.g. `flexdb=debug,datafusion=info`). |

---

## HTTP Endpoints Summary

| Endpoint | Method | Payload / Response | Description |
|---|---|---|---|
| `/query` | `POST` | JSON `{"sql": "...", "format": "json"}` or `"arrow"` | Executes analytical SQL. Streaming Arrow IPC is returned when `format="arrow"`. |
| `/tables` | `GET` | JSON array of table schemas | Lists all registered tables, view templates, and partition bounds. |
| `/tables/{name}` | `GET` | JSON schema descriptor | Returns schema metadata and temporal ranges for a specific table. |
| `/catalog/reload` | `POST` | Empty | Triggers hot-reload of `catalog.yaml` and manifest indices without restarting. |
| `/list-files` | `GET` | JSON array of file paths | Lists active shard files under a registered dataset prefix. |
| `/health` | `GET` | HTTP 200 | Liveness probe. |
| `/ready` | `GET` | HTTP 200 / 503 | Readiness probe (reports catalog initialization state). |
| `/metrics` | `GET` | Prometheus text | Scrapes execution metrics. |

---

## Query Examples

```bash
# Execute SQL with JSON response
curl -X POST http://localhost:8090/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT airline, SUM(revenue_usd) as total FROM airline_revenue GROUP BY airline ORDER BY total DESC LIMIT 5"}'

# Stream zero-copy Arrow IPC directly to disk
curl -X POST http://localhost:8090/query \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM flight_tracks WHERE altitude > 30000", "format": "arrow"}' \
  -o flight_tracks.arrow
```
