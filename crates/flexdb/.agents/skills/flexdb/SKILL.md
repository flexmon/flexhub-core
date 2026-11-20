---
name: flexdb
description: FlexDB — production-grade Rust SQL engine for *Flex binary formats (H3F, GFB, MFB). Zero-copy Arrow-first architecture, Apache DataFusion backend, auto-tuned from K8s cgroup limits, lock-free Prometheus metrics, shard cache with LRU eviction, column pruning, and coordinatorless horizontal scaling.
---

# FlexDB — Coordinatorless SQL Engine for *Flex Binary Formats

Production-grade Rust analytical query engine that reads the *Flex binary formats (H3F, GFB, MFB) natively via Apache DataFusion. Arrow IPC streaming responses by default for true zero-copy client integration. Auto-tunes cache and concurrency from K8s resource limits — zero manual configuration.

> [!IMPORTANT]
> FlexDB reads *Flex binary files directly — no ETL, no format conversion, no intermediate databases.
> The backend reads the unified **SHD4** shard container (`flex_format::shard::read_shard_index`, `read_flex_base`). Columns decode to standard Arrow types with nulls kept in validity bitmaps (byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md)). Arrow IPC is the **default** response format. JSON is available via `Accept: application/json` header.

## When to use this skill

- Use this when adding new format support or modifying binary readers
- Use this when optimizing query performance, shard scanning, or column pruning
- Use this when deploying FlexDB to K8s/GKE or tuning scaling parameters
- Use this when adding new SQL UDFs (spatial, temporal, aggregation)
- Use this when debugging DataFusion table provider or cache issues
- Use this when the flex-query-engine's historic mode needs backend changes
- Use this when using the interactive SQL REPL for FlexStream data inspection
- Use this when instrumenting new Prometheus metrics or building Grafana dashboards

## Design Philosophy: Coordinatorless Architecture

> [!TIP]
> FlexDB deliberately avoids distributed coordination (no Raft, no gossip, no query planners).
> This is a **design decision**, not a limitation.

### Why no coordinator?

Traditional distributed databases (CockroachDB, TiDB, Presto) use coordinators for query planning, shard routing, and consistency. This adds:
- **Operational complexity**: consensus protocols, leader election, split-brain recovery
- **Latency overhead**: coordinator round-trips before query execution
- **Failure modes**: coordinator crashes affect all nodes

FlexDB's workload has properties that make coordination unnecessary:

1. **Immutable data**: *Flex files are write-once (written by FlexStream or data pipelines). No concurrent write conflicts.
2. **Epoch-partitioned**: Every query includes `_epoch` filters. Shard selection is deterministic from the filter — no coordinator needed.
3. **Shared storage**: All data lives in GCS. Every FlexDB node can read any shard independently.
4. **Sticky routing**: K8s `sessionAffinity: ClientIP` ensures a client always hits the same node, maximizing cache hit rates without distributed cache coherence.

### The scaling model

```
                    ┌──────────────────────────────┐
                    │    K8s Service (ClusterIP)    │
                    │  sessionAffinity: ClientIP    │
                    └──────────┬───────────────────┘
                               │
            ┌──────────────────┼──────────────────┐
            │                  │                  │
      ┌─────▼─────┐    ┌─────▼─────┐    ┌─────▼─────┐
      │  FlexDB-0  │    │  FlexDB-1  │    │  FlexDB-2  │
      │  2 CPU     │    │  4 CPU     │    │  2 CPU     │
      │  1.5Gi     │    │  3Gi       │    │  1.5Gi     │
      │  cache:921M│    │  cache:1.8G│    │  cache:921M│
      │  max_q: 4  │    │  max_q: 8  │    │  max_q: 4  │
      └──────┬─────┘    └──────┬─────┘    └──────┬─────┘
             │                 │                 │
             └────────── GCS Bucket ─────────────┘
                    (shared, immutable data)
```

Each node auto-tunes independently from its own cgroup limits. Scale vertically (bigger pod = bigger cache + more concurrency) or horizontally (more pods = more aggregate QPS). No coordination between nodes.

**Result**: Massive single-node performance with linear horizontal scale-out. Each node independently achieves 2-6× warm query speedup from local cache.

## Zero-Copy Architecture

FlexDB is designed for end-to-end zero-copy from storage to client GPU:

```
GCS Bucket          FlexDB Node                     Client
──────────          ───────────                     ──────
                    ┌─────────────┐
*.shd4 ─read─▶       │ decompress  │──raw / LZ4 / ZSTD per Arrow buffer
                    │ ↓           │
                    │ decode      │──column pruning (skip unused)
                    │ ↓           │
                    │ RecordBatch │──Arrow columnar arrays mapped via `ResolvedArray` enum (zero boxing/downcasting)
                    │ ↓           │
                    │ DataFusion  │──vectorized execution
                    │ ↓           │
                    │ Arrow IPC   |──asynchronous stream (zero materialization buffer)
                    └──────┬──────┘
                           │
                    IPC stream ──▶ TypedArrays ──▶ GPU textures
                    (binary wire)  (zero parse)    (zero copy)
```

### Arrow-First Response Format

Arrow IPC is the **default** response format. DataFusion already operates on Arrow `RecordBatch` internally, so the IPC response is essentially **zero serialization** — it writes the batch memory layout directly to the wire.

| Layer | JSON Path | Arrow Path | Improvement |
|-------|-----------|------------|-------------|
| Serialization | `arrow_value_to_json()` per cell | RecordBatch → IPC bytes | ~10-50× |
| Response size | Verbose text | Compact binary | ~3-5× smaller |
| Client decode | `JSON.parse()` + type coercion | Zero-copy typed arrays | ~10-100× |

**Content negotiation:**
- Default: Arrow IPC (`application/vnd.apache.arrow.stream`)
- JSON fallback: `Accept: application/json` header OR `{"format": "json"}` in body
- Both paths include scan metrics (`x-rows-scanned`, `x-bytes-scanned`)

### Column Pruning

All format readers support projection pushdown — only requested columns are decoded:

| Format | Pruning Method | Function |
|--------|---------------|----------|
| **MFB** | Base: decode only named columns. Shards: range-read only requested columns | `mfb::read_mfb_base_with_names()`, `shard::load_columns_selective_with_index()` |
| **H3F** | Same | `h3flex::read_h3f_base_projected()`, `load_columns_selective_with_index()` |
| **GFB** | Same | `gfb::read_gfb_base_with_names()`, `load_columns_selective_with_index()` |
| **DGF** | Same | `dgflex::read_dgf_base_projected()`, `load_columns_selective_with_index()` |

(`gfb::read_gfb_base_projected()` still exists but always returns an error.)

> [!IMPORTANT]
> **Selective Fetching**: For sharded and streaming datasets (`.shard`, `.shd4`), FlexDB reads the shard header once (`read_shard_index`), then range-reads only the requested columns — one contiguous column span (`offset`/`length`) each. This drastically reduces GCS egress and decompression CPU for narrow queries.

Structural data is always preserved regardless of projection:
- **MFB**: Entity IDs always present
- **H3F**: Cell IDs (`h3_cell_id`) always present
- **GFB**: Geometry, entity IDs, positions always present

### Shard Cache

LRU shard cache avoids re-reading and re-decoding from GCS:

```rust
// Moka-backed LRU with byte-level capacity
pub struct ShardCache {
    cache: moka::sync::Cache<String, Arc<CachedShard>>,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
}
```

- **Key**: shard file path (e.g., `demand_mbps_e0000-e0059.rle.bin.gz`)
- **Value**: decoded `Arc<CachedShard>` — pre-built Arrow arrays, shared across queries
- **Eviction**: LRU by byte weight (each entry tracks its memory footprint)
- **Sharing**: Multiple queries with different epoch filters but same shard → single cache entry

**Observed speedups** (from integration benchmarks):

| Query | Cold | Warm | Speedup |
|-------|------|------|---------|
| GFB single epoch | 1386ms | 345ms | **4.0×** |
| H3F single epoch | 6297ms | 2277ms | **2.8×** |
| H3F 60-epoch window | 9915ms | 1574ms | **6.3×** |
| Epoch pruning | 19042ms | 4485ms | **4.2×** |

## Auto-Tuner

> [!IMPORTANT]
> **Zero manual configuration.** Cache size and query concurrency are derived from K8s resource limits.
> The only tuning knob is the K8s resource request.

FlexDB reads cgroup limits at startup and computes optimal configuration:

```
K8s Pod Limits          Auto-Tuner              FlexDB Config
─────────────────       ──────────────          ──────────────
memory: 2Gi       →     cache: 1228 MB          ShardCache budget
                        query $: 818 MB         execution headroom
cpu: 4 cores      →     max_queries: 8          Semaphore permits
                        partitions: 4           DataFusion parallelism
```

### Detection priority

1. **cgroup v2** (`/sys/fs/cgroup/memory.max`, `/sys/fs/cgroup/cpu.max`)
2. **cgroup v1** (`/sys/fs/cgroup/memory/memory.limit_in_bytes`)
3. **System fallback** (macOS `sysctl hw.memsize`, Linux `/proc/meminfo`)

### Derived parameters

| Parameter | Formula | Rationale |
|-----------|---------|-----------|
| `cache_mb` | `memory × 60%` | LRU shard cache budget |
| `query_memory_mb` | `memory × 40%` | Query execution + OS overhead |
| `max_queries` | `cpu × 2` | I/O-bound workload → 2× oversubscription |
| `target_partitions` | `cpu` | Matches physical parallelism |
| `batch_size` | `8192` | DataFusion default (tunable per dataset) |

### Escape hatches

Env vars override auto-tuned values if set:
- `FLEXDB_CACHE_MB` → overrides cache size
- `FLEXDB_MAX_CONCURRENT_QUERIES` → overrides concurrency
- CLI `--max-queries` → highest priority override

### Startup banner

```
╔══════════════════════════════════════════════╗
║         FlexDB Auto-Tune                    ║
╠══════════════════════════════════════════════╣
║  Memory:   1536 MB  (source: cgroup-v2)     ║
║  CPU:       2.0 cores (source: cgroup-v2)   ║
╠══════════════════════════════════════════════╣
║  Cache:     921 MB  (60% of memory)         ║
║  Query $:   614 MB  (40% of memory)         ║
║  Max Q:       4     (2× CPU)                ║
║  Parts:       2     (= CPU cores)           ║
║  Batch:    8192                              ║
╚══════════════════════════════════════════════╝
```

## Prometheus Metrics

Lock-free, zero-allocation Prometheus metrics at `/metrics`. All atomics — no locks on the hot path.

### Query Pipeline (RED)

| Metric | Type | Description |
|--------|------|-------------|
| `flexdb_query_duration_seconds` | Histogram | End-to-end query latency |
| `flexdb_query_planning_seconds` | Histogram | SQL planning time |
| `flexdb_query_execution_seconds` | Histogram | Execution time (excl. planning) |
| `flexdb_queries_total{status}` | Counter | Total queries by `ok`/`error` |
| `flexdb_queries_active` | Gauge | Currently executing queries |
| `flexdb_query_rows_returned_total` | Counter | Total rows returned |
| `flexdb_query_rejected_total` | Counter | Queries rejected (concurrency limit) |

### Cache (USE)

| Metric | Type | Description |
|--------|------|-------------|
| `flexdb_cache_hits_total` | Counter | Shard cache hits |
| `flexdb_cache_misses_total` | Counter | Shard cache misses |
| `flexdb_cache_hit_ratio` | Gauge | Computed hit ratio |
| `flexdb_cache_size_bytes` | Gauge | Current cache memory |
| `flexdb_cache_capacity_bytes` | Gauge | Cache budget (auto-tuned) |
| `flexdb_cache_entries` | Gauge | Cached shard count |
| `flexdb_cache_evictions_total` | Counter | LRU evictions |
| `flexdb_cache_load_seconds` | Histogram | Time to decode + cache a shard |

### Storage & Decode

| Metric | Type | Description |
|--------|------|-------------|
| `flexdb_storage_read_seconds` | Histogram | Storage read latency |
| `flexdb_storage_read_bytes_total` | Counter | Bytes read from storage |
| `flexdb_decode_seconds` | Histogram | Format decode time |
| `flexdb_column_pruning_skipped_total` | Counter | Columns skipped by pruning |
| `flexdb_column_pruning_decoded_total` | Counter | Columns decoded |

### Lifecycle

| Metric | Type | Description |
|--------|------|-------------|
| `flexdb_uptime_seconds` | Gauge | Seconds since startup |
| `flexdb_tables_registered` | Gauge | Registered table count |
| `flexdb_catalog_reload_total{status}` | Counter | Catalog reload operations |
| `flexdbq_query_total{table,user,status}` | Counter | Queries per referenced table, caller and outcome (`success`/`error`) — see Query attribution |
| `flexdbq_dropped_total` | Counter | Queries not attributed because `--attribution-max-cardinality` was reached |

**Query attribution.** Each query is attributed to the tables it reads (found with DataFusion's plan walk, subqueries included) and to a caller: the `X-User` request header (control characters stripped, at most 64 characters) or `anonymous`. The `Authorization` header is never read, so credentials cannot reach logs or `/metrics`. Flags: `--enable-query-attribution=false` turns it off (and skips the extra planning pass), `--attribution-user-mode headers|anonymous`, `--attribution-max-cardinality` (default 10000).

### QueryMetricsGuard (RAII)

Following FlexStream's `BatchMetricsGuard` pattern — a RAII guard that automatically records query duration, active count, and error status on drop:

```rust
let mut guard = QueryMetricsGuard::new(&state.metrics);
// ... query executes ...
guard.set_rows(row_count);
// guard dropped → records duration histogram, decrements active, increments ok/error
```

### Key Grafana PromQL Queries

```promql
# P99 query latency
histogram_quantile(0.99, rate(flexdb_query_duration_seconds_bucket[5m]))

# Cache hit rate
rate(flexdb_cache_hits_total[5m]) / (rate(flexdb_cache_hits_total[5m]) + rate(flexdb_cache_misses_total[5m]))

# Memory pressure (OOM proximity)
flexdb_autotune_memory_limit_bytes > 0 and (process_resident_memory_bytes / flexdb_autotune_memory_limit_bytes)

# QPS
sum(rate(flexdb_queries_total[5m]))
```

## Project Structure

```
crates/flex-format/          # ⭐ Shared Core: Native zero-copy SHD4 format library utilized by both FlexDB and FlexStream
crates/flexdb/
├── Cargo.toml
├── Dockerfile                 # Multi-stage Rust build (~25MB image)
├── k8s/
│   └── flexdb.yaml           # Deployment + Service + HPA
├── src/
│   ├── main.rs               # AppState, shared SessionContext, startup
│   ├── lib.rs                # Library exports for integration tests
│   ├── autotune.rs           # ⭐ Zero-knob config from cgroup limits
│   ├── metrics.rs            # ⭐ Lock-free Prometheus metrics + QueryMetricsGuard
│   ├── api/
│   │   ├── mod.rs
│   │   ├── query.rs          # POST /query (Arrow default + Accept negotiation)
│   │   └── health.rs         # GET /health, /ready, /metrics
│   ├── cache.rs              # ⭐ Moka LRU shard cache with byte-level capacity
│   ├── catalog/
│   │   ├── mod.rs            # FlexCatalog — discovers *.manifest.json
│   │   └── manifest.rs       # FlexManifest — serde parsing for all formats
│   ├── format/
│   │   └── mod.rs            # Re-exports flex-format readers (common, mfb, h3flex, gfb, dgflex, shard readers)
│   ├── provider/
│   │   ├── mod.rs
│   │   ├── mfb_provider.rs   # DataFusion TableProvider for MFB
│   │   ├── h3f_provider.rs   # DataFusion TableProvider for H3F
│   │   ├── gfb_provider.rs   # DataFusion TableProvider for GFB
│   │   └── dgf_provider.rs   # DataFusion TableProvider for DGF
│   ├── spatial.rs            # H3 + geometry UDFs
│   ├── storage.rs            # FlexStore (local FS or GCS via object_store)
│   └── repl.rs               # Interactive SQL REPL (rustyline)
├── tests/
│   └── bench.rs              # ⭐ Integration tests (cache, pruning, benchmarks)
```

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/query` | POST | SQL query — Arrow IPC default, JSON via Accept header |
| `/tables` | GET | List registered tables with schema |
| `/catalog/reload` | POST | Live catalog reload without restart |
| `/data/{path}` | GET | Data proxy (pass-through to storage) |
| `/list-files` | GET | List files in data directory |
| `/health` | GET | Liveness probe (always 200) |
| `/ready` | GET | Readiness probe (200 when tables loaded) |
| `/metrics` | GET | Prometheus metrics (histograms, counters, gauges) |

## Format Support

### Manifest Discovery

The catalog recursively scans `FLEXDB_DATA_DIR` for `*.manifest.json` files. Format detection by the `format` field:

| Format Field | Provider | Entity Count Field |
|-------------|----------|-------------------|
| `metricflex*`, `mfb*`, `shd*` | MfbTableProvider | `entityCount` |
| `mfb-streaming`| MfbTableProvider | discovered from shard files |
| `h3flex*` | H3fTableProvider | `cellCount` |
| `gfb*` | GfbTableProvider | `featureCount` |
| `dgflex*`, `dgf` | DgfTableProvider | `cellCount` |

Streaming manifests (those with a `live` block) locate files by `live.filePattern` (FlexStream writes `.shd4`). An optional `shardFormat` (`"v4"`) on sharded manifests is informational only — readers check each file's magic.

> [!WARNING]
> While legacy configuration references (`metricflex*`, `h3flex*`, `gfb*`) persist in Manifest parsing, mapping to legacy non-sharded (`H3F1`, `GFB1`) or non-dictionary native byte offsets has been officially removed. All underlying paths rely strictly on the SHD4 implementation inside `crates/flex-format/` (which is shared between FlexDB and FlexStream).

### `List<Struct>` Transparent Read Support

Shards written by FlexStream with `array_collect shape: struct` store each
`List<Struct<..>>` column as shredded flat `list_<type>` members (named
`{parent}.{member}`) plus a `struct_groups` entry in the JSON header.

`load_columns_selective_with_index` handles this transparently:
1. Reads `struct_groups` from the parsed shard index
2. When a wanted column matches a struct group's logical name, expands the
   hash-set to also include all member column hashes
3. After loading, calls `regroup_structs` to reassemble the members back into
   a single `List<Struct>` Arrow array keyed under the logical name hash
4. Old shards with no `struct_groups` are completely unaffected (no-op path)

No query or schema changes are needed — a `SELECT metrics FROM ...` query
returns a proper `List<Struct>` column regardless of whether the shard predates
or postdates struct support.

### Column Types (shared across all formats)

In-memory `FlexType` codes (`common.rs`). Shard headers do not store these codes; they store `flex_format::shard::FlexDataType` names (`float32`, `u_int32`, `dict_string32`, …).

| Code | FlexType | Arrow Type | Byte Size |
|-----------|----------|------------|-----------|
| 0x01 | Float32 | Float32 | 4 |
| 0x02 | Float64 | Float64 | 8 |
| 0x03 | Int32 | Int32 | 4 |
| 0x04 | Uint32 | UInt32 | 4 |
| 0x05 | Boolean | Boolean | 1 |
| 0x06 | Enum16 | Dictionary(UInt16, Utf8) | 2 |
| 0x07 | Uint8 | UInt8 | 1 |
| 0x08 | Int8 | Int8 | 1 |
| 0x09 | Uint16 | UInt16 | 2 |
| 0x0A | Int16 | Int16 | 2 |
| 0x0B | Int64 | Int64 | 8 |
| 0x0C | TimestampS| Timestamp(s) | 8 |
| 0x0D | Uint64 | UInt64 | 8 |
| 0x0E | Enum32 | Dictionary(UInt32, Utf8) | 4 |
| 0x0F | DictListFloat16 | Dictionary(UInt32, FixedSizeList(Float16, 384)) | 4 |
| 0x20–0x2F | List* | List\<inner\> | — |
| 0x30 / 0x31 | Polygon / MultiPolygon | GeoArrow nested lists | — |

> [!IMPORTANT]
> **Source of Truth**: `FlexType` codes and Arrow conversion are in `flex-format/src/common.rs`; shard header types are `flex_format::shard::FlexDataType`.

### Virtual Columns

| Column | Type | Formats | Description |
|--------|------|---------|-------------|
| `_epoch` | UInt32 | H3F, GFB, MFB | Epoch index for temporal queries |
| `_entity_id` | UInt32 | GFB | 0-based feature index |
| `longitude` | Float32 | GFB | Feature longitude |
| `latitude` | Float32 | GFB | Feature latitude |
| `altitude` | Float32 | GFB | Feature altitude (feet) |

### Spatial UDFs

**Geometry:**
| Function | Signature | Description |
|----------|-----------|-------------|
| `st_distance_m` | `(lat1, lon1, lat2, lon2)` | Haversine distance in meters |
| `st_point_in_bbox` | `(lat, lon, min_lat, min_lon, max_lat, max_lon)` | Point-in-rectangle test |

**H3:**
| Function | Signature | Description |
|----------|-----------|-------------|
| `h3_contains` | `(parent_hex, child_hex)` | Parent contains child cell |
| `h3_parent` | `(cell_hex, resolution)` | Parent cell at coarser resolution |
| `h3_distance` | `(cell_a, cell_b)` | Grid distance between cells |
| `h3_from_latlng` | `(lat, lon, resolution)` | H3 cell ID from coordinates |
| `h3_resolution` | `(cell_hex)` | Resolution of a cell |

## Running under Kubernetes

FlexDB ships as a single stateless container; how the image is built and rolled
out is deployment-specific and not described here. What follows is the shape
that the auto-tuner and the shard cache assume.

### Manifest configuration

- **Deployment**: 2 replicas, session affinity (1hr timeout for cache hits)
- **Service**: ClusterIP on port 8090, `sessionAffinity: ClientIP`
- **HPA**: Autoscale 2→20 pods on CPU (70%) / memory (80%)
- **Probes**: Liveness (`/health`), readiness (`/ready`), startup warmup
- **Resources**: Set CPU + memory limits — auto-tuner derives everything else

> [!TIP]
> **Scaling strategy**: Scale **vertically** first (bigger pod = larger cache = higher hit rate).
> Scale horizontally only when single-node QPS is saturated.
> Sticky routing ensures each client always hits the same warmed cache.

### K8s resource examples

| Pod Size | Memory | CPU | Auto-Tuned Cache | Max Queries | Use Case |
|----------|--------|-----|-------------------|-------------|----------|
| Small | 1.5Gi | 2 | 921 MB | 4 | Dev/staging |
| Medium | 4Gi | 4 | 2457 MB | 8 | Production |
| Large | 8Gi | 8 | 4915 MB | 16 | High-throughput |
| XLarge | 16Gi | 16 | 9830 MB | 32 | Large datasets |

### Custom HPA metrics

For advanced scaling, use Prometheus metrics as HPA signals:

```yaml
# Scale on cache miss rate (cold data pattern)
metrics:
  - type: Pods
    pods:
      metric:
        name: flexdb_cache_misses_total
      target:
        type: AverageValue
        averageValue: "100"  # Scale out when misses exceed 100/min
```

## Running

```bash
# Local development (HTTP server)
cd crates/flexdb
FLEXDB_DATA_DIR=../../public/data cargo run --release

# Interactive SQL REPL
FLEXDB_DATA_DIR=../../public/data cargo run --release -- --repl

# REPL with GCS data
FLEXDB_DATA_DIR=gs://bucket/data cargo run --release -- --repl

# Docker
docker build -t flexdb:latest .
docker run -e FLEXDB_DATA_DIR=gs://bucket/data -p 8090:8090 flexdb:latest
```

### REPL Commands

| Command | Description |
|---------|-------------|
| `.tables` | List tables with format and epoch info |
| `.schema <name>` | Show column schema from manifest |
| `.quit` | Exit the REPL |
| `SELECT ...` | Execute SQL via DataFusion |

## Testing

### Integration test suite (`tests/bench.rs`)

```bash
# Run all tests
cd crates/flexdb
RUST_LOG=flexdb=warn cargo test --test bench -- --nocapture

# Run specific test
cargo test --test bench test_column_pruning -- --nocapture
```

**Test coverage:**

| Test | Verifies |
|------|----------|
| `test_cache_cold_then_warm` | Cache speedup (2-3×) |
| `test_cache_same_shard_sharing` | Cross-epoch cache sharing |
| `test_epoch_pruning_reduces_data` | Epoch filter speedup (4×) |
| `test_epoch_range_pruning` | Multi-epoch range correctness |
| `test_gfb_with_cache` | GFB-specific cache (4-6×) |
| `test_h3f_query` | H3F basic query |
| `benchmark_cold_vs_warm` | Full benchmark table |
| `test_column_pruning_mfb_v2` | MFB column pruning |
| `test_column_pruning_h3f` | H3F column pruning |
| `test_column_pruning_gfb` | GFB column pruning |

### Unit tests

```bash
# Auto-tuner tests
cargo test autotune -- --nocapture

# Metrics tests (histogram, guard lifecycle)
cargo test metrics -- --nocapture
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `FLEXDB_DATA_DIR` | `./data` | Local path or `gs://bucket/prefix` |
| `PORT` | `8090` | HTTP server port |
| `FLEXDB_CACHE_MB` | Auto-tuned | Override: shard cache budget (also sizes the index cache) |
| `FLEXDB_MAX_CONCURRENT_QUERIES` | Auto-tuned | Override: max parallel queries |
| `FLEXDB_DISK_CACHE_DIR` | — | Enables the local disk cache at this path |
| `FLEXDB_DISK_CACHE_TTL_SECS` | `300` | How long a disk-cached block may be served before re-fetch; `0` disables expiry |
| `FLEXDB_CATALOG` | — | Path to catalog YAML |
| `RUST_LOG` | — | Log level (`flexdb=info`) |

## Key Implementation Files

| Role | File |
|------|------|
| **Entry point** | `crates/flexdb/src/main.rs` |
| **Library exports** | `crates/flexdb/src/lib.rs` |
| **Auto-tuner** | `crates/flexdb/src/autotune.rs` |
| **Prometheus metrics** | `crates/flexdb/src/metrics.rs` |
| **Shard cache** | `crates/flexdb/src/cache.rs` |
| **Query handler** | `crates/flexdb/src/api/query.rs` |
| **MFB reader** | `crates/flex-format/src/mfb.rs` |
| **H3F reader** | `crates/flex-format/src/h3flex.rs` |
| **GFB reader** | `crates/flex-format/src/gfb.rs` |
| **DGF reader** | `crates/flex-format/src/dgflex.rs` |
| **Shard container** | `flex_format::shard` API (`crates/flex-format/src/lib.rs`), SHD4 encode/decode in `crates/flex-format/src/shard_v4.rs` |
| **MFB provider** | `crates/flexdb/src/provider/mfb_provider.rs` |
| **H3F provider** | `crates/flexdb/src/provider/h3f_provider.rs` |
| **GFB provider** | `crates/flexdb/src/provider/gfb_provider.rs` |
| **DGF provider** | `crates/flexdb/src/provider/dgf_provider.rs` |
| **Integration tests** | `crates/flexdb/tests/bench.rs` |
| **K8s manifests** | `crates/flexdb/k8s/flexdb.yaml` |

## Adding a New Format Provider

1. Create `format/newformat.rs` — binary reader returning typed column data
2. Add `read_newformat_base_projected()` for column pruning support
3. Create `provider/newformat_provider.rs` — DataFusion `TableProvider` + `ExecutionPlan`
4. Add `is_newformat()` to `manifest.rs`
5. Add branch to `register_all_tables()` in `lib.rs`
6. Add integration tests to `tests/bench.rs`
