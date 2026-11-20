# FlexDB Developer Guide: Querying, Catalog Management, and Custom UDFs

*A technical systems guide for configuring datasets in FlexDB, executing zero-copy analytical queries, and extending the engine with custom Rust User-Defined Functions (UDFs).*

---

## 1. Engine Architecture & Query Flow

FlexDB is an embedded and distributed analytical SQL engine where the **Flex binary format family** (`H3Flex`, `GeoFlex`, `MetricFlex`) serves as the native storage layout. Built on top of **Apache DataFusion**, FlexDB executes queries directly against memory-mapped files or cloud object storage range requests without ETL or format translation.

```
Client (SQL Query) ──▶ Axum HTTP /query ──▶ DataFusion Logical Plan
                                                    │
                      ┌─────────────────────────────┴─────────────────────────────┐
                      ▼                                                           ▼
         Epoch Partition Pruning                                     Column Projection Pruning
         (Inspects _epoch filters)                                   (Reads only requested byte offsets)
                      │                                                           │
                      └─────────────────────────────┬─────────────────────────────┘
                                                    ▼
                                  TableProvider Physical Execution Plan
                                                    │
                                ┌───────────────────┴───────────────────┐
                                ▼                                       ▼
                     Moka LRU Shard Cache                     Cloud Storage (S3 / GCS)
                     (In-memory Arrow batches)                (Direct HTTP Range Requests)
                                │                                       │
                                └───────────────────┬───────────────────┘
                                                    ▼
                                     Streaming RecordBatch Execution
                                                    │
                                                    ▼
                                      Arrow IPC Wire Response Stream
```

---

## 2. Catalog & Dataset Configuration (`catalog.yaml`)

FlexDB registers tables dynamically through a declarative catalog configuration. Each dataset entry gives the table name, the dataset directory (local path or `gs://bucket/prefix`), and the format (`mfb`, `h3f`, `gfb`, or `dgf`); optional SQL views sit alongside:

```yaml
datasets:
  # Hexagonal demand telemetry dataset
  - name: mobile_demand
    path: gs://telemetry-shards-prod/mobile-demand-sim
    format: h3f

  # Dynamic aircraft trajectory dataset
  - name: flight_tracks
    path: gs://telemetry-shards-prod/flight-tracking
    format: gfb

# Declarative analytical views
views:
  - name: high_latency_cells
    sql: |
      SELECT 
        h3_index,
        _epoch,
        demand_mbps,
        latency_ms
      FROM mobile_demand
      WHERE latency_ms > 120.0
```

FlexDB finds each dataset's `*.manifest.json` in its directory and locates shards from the manifest (epoch interval, file patterns or shard list, optional `base` file). Shards are SHD4 (`.shd4`) files: a JSON header followed by 64-byte-aligned Arrow buffers, so FlexDB decodes them straight into Arrow columns, with nulls preserved for every type. See [SHD4](../architecture/formats/shd4.md).

---

## 3. Extending FlexDB with Custom User-Defined Functions (UDFs)

FlexDB allows developers to register custom scalar and aggregate functions directly into DataFusion’s execution pipeline. UDFs operate on Arrow array slices using hardware-accelerated SIMD kernels.

### Writing a Scalar UDF in Rust

The following example implements a spherical distance calculation UDF (`st_distance_m`) using the Haversine formula:

```rust
use std::sync::Arc;
use arrow::array::{ArrayRef, Float64Array};
use arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::physical_plan::functions::make_scalar_function;
use datafusion::prelude::*;

/// Haversine spherical distance between two coordinate pairs in meters
fn haversine_distance(args: &[ArrayRef]) -> Result<ArrayRef> {
    let lat1 = args[0].as_any().downcast_ref::<Float64Array>().unwrap();
    let lon1 = args[1].as_any().downcast_ref::<Float64Array>().unwrap();
    let lat2 = args[2].as_any().downcast_ref::<Float64Array>().unwrap();
    let lon2 = args[3].as_any().downcast_ref::<Float64Array>().unwrap();

    let r = 6_371_000.0; // Earth radius in meters

    let output: Float64Array = (0..lat1.len())
        .map(|i| {
            if lat1.is_null(i) || lon1.is_null(i) || lat2.is_null(i) || lon2.is_null(i) {
                None
            } else {
                let phi1 = lat1.value(i).to_radians();
                let phi2 = lat2.value(i).to_radians();
                let delta_phi = (lat2.value(i) - lat1.value(i)).to_radians();
                let delta_lambda = (lon2.value(i) - lon1.value(i)).to_radians();

                let a = (delta_phi / 2.0).sin().powi(2)
                    + phi1.cos() * phi2.cos() * (delta_lambda / 2.0).sin().powi(2);
                let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());

                Some(r * c)
            }
        })
        .collect();

    Ok(Arc::new(output))
}

/// Registers the UDF into DataFusion's SessionContext
pub fn register_spatial_udfs(ctx: &SessionContext) -> Result<()> {
    let st_distance = create_udf(
        "st_distance_m",
        vec![DataType::Float64, DataType::Float64, DataType::Float64, DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        make_scalar_function(haversine_distance),
    );

    ctx.register_udf(st_distance);
    Ok(())
}
```

---

## 4. Querying FlexDB: Zero-Copy Arrow IPC Client API

Clients query FlexDB over HTTP using standard SQL. By default, results stream as raw Apache Arrow IPC binary frames:

```bash
# Query FlexDB requesting Arrow IPC stream
curl -X POST http://flexdb-service.flexhub:8080/query \
  -H "Content-Type: application/json" \
  -H "Accept: application/vnd.apache.arrow.stream" \
  -d '{
    "sql": "SELECT h3_index, AVG(demand_mbps) AS avg_demand FROM mobile_demand WHERE _epoch >= 1440 AND _epoch <= 1500 GROUP BY h3_index"
  }' \
  --output query_results.arrow
```

Clients that require JSON (e.g., lightweight debugging consoles) can set the `Accept: application/json` header:

```bash
curl -X POST http://flexdb-service.flexhub:8080/query \
  -H "Content-Type: application/json" \
  -H "Accept: application/json" \
  -d '{
    "sql": "SELECT count(*) FROM flight_tracks WHERE _epoch = 120"
  }'
```

---

## 5. Agent Skills & Tooling Reference

When developing or managing FlexDB instances using AI agents, use the following specialized skills:

| Skill Name | Purpose & Capabilities |
|---|---|
| **`flexdb`** | Core query engine skill. Inspects `catalog.yaml`, verifies partition bounds, optimizes DataFusion plans, and monitors Moka LRU cache metrics. |
| **`query-remote-flexdb`** | Dispatches remote queries to active FlexDB clusters, validates Arrow IPC streaming deserialization, and verifies query execution latencies. |
| **`env-pointer`** | Resolves cluster endpoints, Kubernetes services (`ClusterIP`), and target storage bucket URLs. |

---

## 6. Slash Commands & Operational Workflows

### `/flex-update-catalog`
Scans cloud storage buckets for newly deposited Flex datasets, validates schema headers, and automatically updates or regenerates `catalog.yaml`.

```bash
/flex-update-catalog bucket=gs://telemetry-shards-prod catalog_file=./config/catalog.yaml
```

**Workflow Steps:**
1. Issues storage `LIST` operations to identify new dataset prefixes.
2. Inspects `manifest.json` files and extracts column metadata.
3. Appends new table providers to `catalog.yaml` and verifies that schema definitions align with live shards.

---

### `/flex-deploy-db`
Packages and deploys coordinatorless FlexDB pods to Kubernetes with automated cgroup memory auto-tuning and sticky session service definitions.

```bash
/flex-deploy-db namespace=flexhub replicas=3 memory_limit=8Gi cpu_limit=4
```

---

## 7. Realistic Agent Prompts for FlexDB Operations

### Prompt 1: Catalog Synchronization & View Generation via Agent
> *"Agent: We have deposited a new cellular telemetry dataset in `gs://telemetry-shards-prod/mobile-demand-sim/`. Use `/flex-update-catalog` to inspect the remote manifest, verify that the shard pattern aligns with `demand_mbps-w{epoch}.shd4`, and register the table as `mobile_demand` in `config/catalog.yaml`. Add an analytical view named `congested_cells` that filters for `demand_mbps > 500.0` and groups by `h3_index`."*

### Prompt 2: Authoring and Registering a Custom UDF via Agent
> *"Agent: We need to extend FlexDB with a custom spatial UDF named `h3_grid_distance(origin_index, dest_index) -> Int32`. Implement the scalar function in Rust using `h3o` cell distance calculations, register it into DataFusion's `SessionContext`, and add a unit test in `tests/spatial_udf_test.rs` validating that distance between adjacent resolution 8 cells returns 1."*

### Prompt 3: Validating Remote Arrow IPC Streaming via Agent
> *"Agent: Query our staging FlexDB cluster at `http://flexdb-service.flexhub:8080` using `query-remote-flexdb`. Run an aggregation query summing `demand_mbps` across epochs 1440 to 1500, verify that the response is returned as an uncompressed Arrow IPC stream with zero serialization errors, and confirm that the query executes in under 50 milliseconds."*

