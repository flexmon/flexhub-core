# FlexDB — Agent Skills & Workflows

This `.agents` folder contains the AI skills and workflows for the **FlexDB** repository — the production-grade, coordinatorless Rust SQL engine for *Flex binary formats.

## What is FlexDB?

FlexDB is a purpose-built analytical query engine that reads the *Flex binary formats (H3F, GFB, MFB, DGF) natively via Apache DataFusion, from SHD4 shards. It exposes a POST `/query` HTTP endpoint that accepts SQL and streams Arrow IPC responses — true zero-copy from GCS to client GPU. It auto-tunes cache size and query concurrency from Kubernetes cgroup limits with zero manual configuration.

**Key design principles:**
- **Coordinatorless**: No Raft, no gossip, no query planner. Each pod is self-contained.
- **Immutable data + shared GCS**: Any pod can serve any query; sticky K8s routing maximizes cache hits.
- **Arrow IPC default**: DataFusion already operates on Arrow internally — the IPC response is zero serialization overhead.
- **Column pruning**: Only requested columns are fetched and decoded from GCS shard files (each SHD4 column is one contiguous span).
- **LRU shard cache**: 2–6× warm query speedup; cache budget auto-sized from K8s memory limits.

---

## 📚 Skills

### `flexdb`
**File:** [`skills/flexdb/SKILL.md`](./skills/flexdb/SKILL.md)

The complete reference for **all FlexDB internals**. Covers:
- Coordinatorless architecture and the scaling model (vertical first, horizontal when QPS saturated)
- Zero-copy data pipeline: GCS → decompress (SHD4 buffers: raw / LZ4 / ZSTD) → decode → DataFusion → Arrow IPC → GPU
- Arrow IPC vs. JSON response paths and content negotiation
- Column pruning via selective column fetching (one range read per SHD4 column span)
- LRU shard cache (`moka`-backed, byte-level capacity, arc-shared across queries)
- Auto-Tuner: cgroup v1/v2 detection, derived parameters (`cache_mb`, `max_queries`, `target_partitions`)
- Full Prometheus metrics reference (RED query pipeline, USE cache, storage/decode)
- `QueryMetricsGuard` RAII pattern (mirrors FlexStream's `BatchMetricsGuard`)
- Virtual columns (`_epoch`, `_entity_id`, `longitude`, `latitude`, `altitude`)
- Spatial UDFs (`st_distance_m`, `st_point_in_bbox`, `h3_contains`, `h3_from_latlng`, etc.)
- Integration test suite (`tests/bench.rs`) with benchmark coverage
- K8s deployment strategy, HPA configuration, and resource sizing table
- Adding new format providers (6-step checklist)

**Use when:** Optimizing query performance, adding format support, modifying binary readers, deploying to GKE, debugging DataFusion table providers or cache issues, adding SQL UDFs.

---

### `query-remote-flexdb`
**File:** [`skills/query-remote-flexdb/SKILL.md`](./skills/query-remote-flexdb/SKILL.md)

Practical guide for **querying a remote FlexDB instance** — from PyFlex, curl, or custom HTTP clients. Covers:
- Virtual time columns (`_epoch`, `_window_start`, `_window_end`) and how to use them in SQL
- Time-range querying best practices (epoch filter pushdown)
- Schema discovery via `/tables` endpoint
- Zero-copy integration with PyFlex via Arrow IPC

**Use when:** Writing queries against a deployed FlexDB, building client integrations, understanding the time-column conventions.

---

### `configuration`
**File:** [`skills/configuration/SKILL.md`](./skills/configuration/SKILL.md)

How FlexDB is configured: the `FLEXDB_*` environment variables and the
`--catalog` file. There is no repo-root config file.

**Use when:** Wiring up a local run, a test, or a deployment.

---

## ⚡ Workflows

None yet in this repo. Deployment workflows — building an image, pushing it to
a registry, rolling a cluster — depend on infrastructure that lives outside
this workspace, so they belong to whatever repository owns that infrastructure.
