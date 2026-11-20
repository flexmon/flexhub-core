---
name: flexlog-architecture
description: "Detailed architectural patterns for FlexLog. Covers the single-binary agent topology (flexlog-agent with --mode flags), the deployment shape and its co-location constraints, the federated Hive-Mind Correlator integration via FlexStream, zero-copy Arrow memory enforcement, and extensibility guidelines for building new features."
---

# FlexLog Architecture & Engineering Patterns

This skill serves as the central architectural ground truth for the **FlexLog** project. Any features or components added to FlexLog must strictly adhere to these design principles, memory models, and zero-copy paradigms.

---

## 1. System Overview: Hub-and-Spoke Autonomous Observability

FlexLog implements a **federated hub-and-spoke observability architecture** where edge agents detect, profile, and escalate infrastructure anomalies locally — then a central correlator fuses cross-zone incidents into global P1 alerts.

```
┌─────────────────────────────────────────────────────────────┐
│                    GKE Cluster (per zone)                    │
│                                                             │
│  ┌───────────────┐     SHD4 shards     ┌────────────────┐  │
│  │ flexlog-agent │ ──── GCS write ────▶ │  GCS Bucket    │  │
│  │  (--mode      │  /var/log/containers │  (SHD4 data)   │  │
│  │   standalone) │                      └───────┬────────┘  │
│  └───────────────┘                              │ GCS poll  │
│                                          ┌──────▼────────┐  │
│                                          │ flexlog-rca   │  │
│                                          │  (--mode rca) │  │
│                                          └──────┬────────┘  │
│                                                 │           │
│                        IncidentVector (Avro)    │           │
│                        via the incident bus        │           │
└─────────────────────────────────────────────────┼───────────┘
                                                  │
                   ┌──────────────────────────────▼──────┐
                   │     Hive-Mind Correlator             │
                   │     (FlexStream pipeline)            │
                   │                                      │
                   │  avro_decode → window_assign →       │
                   │  window_flush → cross_zone_sim →     │
                   │  llm_synthesize → webhook_dispatch   │
                   └──────────────────────────────────────┘
```

---

## 2. Single Binary, Four Modes

FlexLog produces a **single binary** (`flexlog-agent`) that runs in one of four modes via `--mode`:

| Mode | CLI Flag | Purpose |
|------|----------|---------|
| **standalone** | `--mode standalone` | Tail container logs → parse → batch → SHD4 shards → GCS |
| **distributed** | `--mode distributed` | Tail logs → parse → batch → WAL → gRPC → FlexStream receiver |
| **receiver** | `--mode receiver` | gRPC server accepting Arrow batches from distributed agents |
| **rca** | `--mode rca` | Autonomous RCA daemon: poll GCS shards → detect → correlate → dispatch |

### Key files:
- **Entry point**: `src/main.rs` — CLI args with `clap::Parser`, mode dispatch
- **Pipeline**: `src/pipeline.rs` — standalone and distributed pipeline orchestration
- **RCA daemon**: `src/rca/daemon.rs` — autonomous anomaly detection loop

> **Rule**: Never split these modes into separate binaries. The single-binary design ensures shared code (Arrow logic, parsers, configs, embedding) is reused without duplication.

---

## 3. The FlexLog Forwarder Agent (`--mode standalone`)

### Data Flow
```
/var/log/containers → tail → parse → LogBatchBuilder → RecordBatch → SHD4 encode → GCS write
```

### Core Modules

| Module | Path | Purpose |
|--------|------|---------|
| **Parser** | `src/parser/` | JSON-aware log parser with severity maps and context extractors |
| **Batch Builder** | `src/batch/` | Arrow columnar `LogBatchBuilder` — pushes primitives + dicts into `ArrayBuilder`s |
| **Shard Encoder** | `src/shard/` | Encode `RecordBatch` → SHD4 shard (LogFlex Binary) |
| **GCS Writer** | `src/sink/gcs.rs` | Write shards to GCS via `object_store` |
| **WAL** | `src/wal/` | Write-Ahead Log for distributed mode crash resilience |
| **Metrics** | `src/metrics.rs` | Prometheus `/healthz`, `/readyz`, `/metrics` on port 9090 |
| **Diagnostic** | `src/diagnostic.rs` | gRPC live-tail service for debugging without pipeline impact |

### Configuration

Config is a JSON manifest mounted as a ConfigMap at `/etc/flexlog/config.json`:

```json
{
  "pipeline": "ppn_cluster_logs",
  "source": {
    "type": "container_logs",
    "name": "gke-ppn",
    "parser": {
      "pattern": "^.*$",
      "severity_map": { "ERROR": 3, "CRITICAL": 2 }
    }
  },
  "columns": [],
  "sink": { "type": "gcs", "bucket": "my-bucket", "path": "data/ppn_cluster_logs/" }
}
```

### Shard Naming Convention
```
{gcs_prefix}/{pipeline}-w{epoch_aligned_ts}.shd4
```
Example: `data/ppn_cluster_logs/ppn_cluster_logs-w1775877600.shd4`

### Shard Schema (LogFlex Binary)

FlexLog shards are standard **SHD4** shards (magic `SHD4`, `u32` LE header length, JSON header, 64-byte aligned Arrow buffers each raw/LZ4/ZSTD), written by `flex_format::shard::encode_shard` / `encode_shard_v4_with_bloom` with `epoch_count = 1` and `entity_count = rows` (`src/shard/mod.rs`). They are not Arrow IPC files. When a Bloom filter is built, the header carries it as base64 `bloom_filter` plus `bloom_fp_rate`, and FlexDB uses it to skip shards on `CONTAINS`. Byte layout: [`docs/architecture/formats/shd4.md`](../../../../../docs/architecture/formats/shd4.md). Schema (`src/batch/mod.rs`; header `data_type` in brackets):
- `timestamp_ns` (Int64 [`int64`]): Event timestamp in nanoseconds.
- `severity` (UInt8 [`u_int8`]): Severity level (0=Emergency, 1=Alert, 2=Critical, 3=Error, 6=Info, 7=Debug).
- `host`, `process`, `namespace`, `pod`, `container` (Dictionary<UInt32, Utf8> [`dict_string32`]): Source identity.
- `stream` (UInt8 [`u_int8`]): 0 = stdout, 1 = stderr.
- `message` (Dictionary<UInt32, Utf8> [`dict_string32`]): Masked log message template (e.g., `Request <NUM> from <IP>`).
- `signature` (Dictionary<UInt32, Utf8> [`dict_string32`]): The structural signature template.
- `mask_args` (Utf8, stored as [`dict_string32`]): A JSON-encoded array containing the exact variable literals stripped out of the `message` string during ingestion.

> **CRITICAL RULE**: The `embedding` column is **NO LONGER STORED** in the shard schema. The RCA agent dynamically generates embeddings on the fly for severity ≤ 3 events to save memory and I/O.
> 
> **String Re-hydration**: Because `message` strings are masked to drastically improve dictionary compression ratios, any UI, CLI, or dispatch system that presents real log lines to humans MUST manually recompose the full strings before rendering them. 
> - **In Rust**: Use `crate::parser::masking::reconstruct_masked_string(&message, &mask_args)`.
> - **In Javascript/SQL**: Parse the JSON array in `mask_args` and iteratively string-replace generic tokens (like `<NUM>`, `<UUID>`, `<IP>`) with elements from the array.

---

## 4. The RCA Agent (`--mode rca`)

The Autonomous Root Cause Analysis agent operates as a **GCS-polling daemon** that reads SHD4 shards written by the FlexLog agent, detects anomalies through mathematical heuristics, and dispatches incidents.

### RCA Module Architecture

| Module | Path | Purpose |
|--------|------|---------|
| **daemon** | `src/rca/daemon.rs` | Main execution loop: GCS poll → Context Assembly → Enrichment → Concurrent Multi-Plane LLM Synthesis → Generative Post-Processing & Dispatch. |
| **anomaly** | `src/rca/anomaly.rs` | Severity gate (≤3), self-event stripping, spark isolation. |
| **correlation** | `src/rca/correlation.rs` | Dense retrieval (`cosine_similarity`) across window batches and JINA Cross-Encoder precision reranking (`rerank_correlated_events`). |
| **profiler** | `src/rca/profiler.rs` | Builds the `StatisticalProfile`: error frequency, topological neighbors, blast radius. |
| **suppression** | `src/rca/suppression.rs` | Global noise scrubbing via dynamic `fastembed` matching against GCS-hosted JSON float vectors. |
| **embedder** | `src/embed/mod.rs` | Local multi-inference engine: `fastembed` Bi-Encoder (BGE-small) for recall and `JINA` Cross-Encoder (jina-reranker-v2) for precision. |
| **flex_rca** | `../flex-rca/` | Shared ML→AI library providing Bayesian topological scoring (`bayesian_edge_weight`) and AI causal partitioning (`GeminiCausalEvaluator`). |
| **gemini** | `src/rca/gemini.rs` | Legacy wrapper and heuristics fallback surrounding the `flex_rca::gemini_evaluator` engine. |
| **dispatch** | `src/rca/dispatch.rs` | Thread-aware dispatch for Slack Block Kit + PagerDuty Events API v2. |
| **incident_publish** | `src/rca/incident_publish.rs` | Avro `IncidentVector` publisher to global Kafka (Hive-Mind Correlator input). |
| **epoch** | `src/rca/epoch.rs` | GCS epoch discovery and async SHD4 shard loading. |
| **topology** | `src/rca/topology.rs` | In-memory structural CMDB map used for plane segregation (App vs Network) and Gemini context enrichment. |

### RCA Pipeline Flow (per epoch)
```text
1. Poll GCS -> Discover new epoch aligned SHD4 shard
2. Find Sparks -> Extract distinct error signatures (severity <= 3), stripping self-events
3. Cull Sparks (Suppression & Cooldown Cache Deduplication)
   a. Suppress if spark embedding matches known noise vectors via `SuppressionManager`.
   b. Deduplicate via `CooldownCache` (Bi-Encoder similarity >= threshold).
      - If matched (ongoing incident): Thread updates, dispatch webhook, publish to the incident bus, and exclude from LLM.
4. Context Assembly (Multi-Shard Window)
   a. If new distinct sparks remain, load N prior shards to construct a unified sliding window batch.
5. Enrichment & Generative Pre-Processing
   a. Build global `StatisticalProfile` across the full window to map the complete `error_distribution`.
   b. Batch-embed all unique error signatures via `fastembed` and globally scrub known noise via `SuppressionManager`.
   c. Dynamically exclude signatures matching active incidents in the `CooldownCache` to prevent crashloop hallucination.
   d. Partition remaining active signatures by CMDB Plane (Application vs Network) using the `TopologyMap`.
   e. Serialize partitioned Active Errors and Topological Neighbors into distinct JSON payloads.
6. Multi-Plane LLM Synthesis (Gemini)
   a. Execute concurrent Gemini clustering (`cluster_anomalies`) for both App and Network planes.
   b. Await Vertex AI to return mathematically clustered cascades with generated RCA Narratives.
7. Generative Post-Processing & Dispatch
   a. Filter clusters that do not contain at least one of the original new sparks from Step 2.
   b. For each valid Gemini cluster:
      - Perform dense retrieval (`correlation::find_correlated_events`) across the sliding window batch to extract only the telemetry logs belonging to this specific cluster.
      - Build a synthetic `StatisticalProfile` constrained to the correlated batch.
      - Re-embed the Gemini-generated RCA Narrative to establish the definitive `IncidentVector` centroid embedding.
      - Dispatch Slack Webhook.
      - Publish `IncidentVector` to the incident bus (Kafka).
      - Commit to Cooldown Cache for future deduplication threading.
```

### Self-Event Blacklisting

The RCA agent MUST proactively drop its own telemetry to prevent infinite recursive incident loops:
- Messages matching `SELF_EVENT_PATTERNS` (see `anomaly.rs`)
- Hosts starting with `flexlog-rca-agent` or `flexlog-agent`

> **Critical Rule**: Any new log message emitted by the RCA agent that could be ingested by the FlexLog agent MUST be added to `SELF_EVENT_PATTERNS`. Failure to do this creates synthetic-incident hallucination loops.

### Semantic Suppression JSON configuration

To silently drop legitimate but noisy external application logs at the edge (without invoking the Correlator or Slack webhooks), a mathematically structured anomaly suppression architecture is deployed.

The `SuppressionManager` dynamically pulls a JSON manifest containing `fastembed` 384-dimensional floating-point vectors from `gs://{config.gcs_bucket}/{config.gcs_prefix}/suppressions.json`. The daemon hot-reloads this file periodically — no restart required.

**The two-file model:**

| File | Lives in | Purpose |
|---|---|---|
| `suppression-defs.json` | Deployment's own config repo (e.g. `your-org/flexlog`) | Human-readable source — one rule per confirmed noisy log |
| `suppressions.json` | GCS at `gs://{gcs_bucket}/{gcs_prefix}/` | Machine-generated output — 384-D float vectors, loaded by the agent |

Do NOT edit `suppressions.json` by hand. Use `gen_suppression` to produce it from `suppression-defs.json`. Deployment-specific rules (cluster names, IPs, project-specific exporters) belong in the deployment's own `suppression-defs.json`, not in this open-core repo.

**Adding a new suppression:**
1. Confirm a representative log example from a real alert — do not fabricate example text.
2. Add a rule to the deployment's `suppression-defs.json`:
   ```json
   {
     "id": "short_snake_case_id",
     "_source": "date + incident context (documentation only, ignored by gen_suppression)",
     "example_text": "the representative log line",
     "similarity_limit": 0.90,
     "max_frequency_per_hr": 10
   }
   ```
3. Run `gen_suppression` (built from this crate, no Python required). It applies the same masking pipeline the agent uses, embeds with BGE-small-en-v1.5, and writes complete JSON to stdout:
   ```bash
   gen_suppression --defs suppression-defs.json \
                   --base existing-suppressions.json \  # optional: keeps rules not in defs
                   > suppressions.json
   ```
4. Upload to GCS:
   ```bash
   gsutil cp suppressions.json gs://{gcs_bucket}/{gcs_prefix}/suppressions.json
   ```
   The daemon picks it up on the next poll cycle.

**Fields:**
- `id` — stable key; changing it is a breaking rename (the old vector is lost on next gen)
- `example_text` — the raw log line; `gen_suppression` masks and embeds it
- `_source` — documentation comment only; `gen_suppression` ignores it
- `similarity_limit` — cosine similarity threshold (0.0–1.0); `0.90` is the default
- `max_frequency_per_hr` — leaky-bucket cap before the rule stops suppressing (breaks silence for genuine storms)
- `--base` — merge flag: rules absent from `--defs` keep their existing vectors unchanged; use this to add rules incrementally without regenerating everything
### IncidentVector Avro Schema

The RCA agent publishes `IncidentVector` records to the incident bus topic in Avro format:

```json
{
  "zone_id": "string",
  "epoch": "long",
  "anomaly_embedding": { "type": "array", "items": "float" },
  "statistical_profile": {
    "spark_host", "spark_error", "fire_host", "fire_error",
    "fire_pct", "hosts_affected", "severity_mix",
    "error_distribution", "temporal_cascade",
    "dependency_graph", "causal_edges"
  },
  "blast_radius": "int",
  "confidence": "float"
}
```

### RCA Configuration Block

```json
{
  "rca": {
    "gcs_bucket": "my-bucket",
    "gcs_prefix": "data/ppn_cluster_logs",
    "pipeline": "ppn_cluster_logs",
    "zone_id": "PPN-1",
    "epoch_interval": 60,
    "correlation_window": 15,
    "similarity_threshold": 0.85,
    "max_correlated": 50,
    "poll_interval_secs": 10,
    "incident_bus": {
      "enabled": true,
      "brokers": "GCPPROD",
      "topic_id": "aab9c76d...topic_hash",
      "auth_secret_env": "INCIDENT_BUS_SECRET"
    }
  }
}
```

---

## 5. Hive-Mind Correlator (FlexStream Pipeline)

The Hive-Mind Correlator is a **FlexStream pipeline** (not part of the FlexLog binary) that consumes `IncidentVector` messages from the global incident bus topic and fuses multi-zone incidents into global P1 alerts.

### Pipeline: a FlexStream pipeline YAML (`hive-mind-correlator.yaml`)
### Deployment: exactly one correlator replica; manifest is deployment-specific

### 6-Stage Pipeline

| # | Stage | Module | Purpose |
|---|-------|--------|---------|
| 1 | `avro_decode` | `transform/avro_decoder.rs` | Decode Avro `IncidentVector` → Arrow `RecordBatch` |
| 2 | `window_assign` | `stages/window_assign.rs` | 900s sliding window (60s slide), accumulate incident vectors |
| 3 | `window_flush` | `stages/window_flush.rs` | Ring buffer flush with per-zone deduplication (keeps latest incident per zone) |
| 4 | `ai_causal_clustering` | `stages/ai_causal_clustering.rs` | Two-phase ML→AI harmonized pipeline: Phase 1 computes pairwise Bayesian affinity (cosine + topology hop distance) and clusters via Union-Find. Phase 2 passes evidence to `flex_rca::gemini_evaluator` for semantic sub-graph partitioning. |
| 5 | `webhook_dispatch` | `stages/webhook_dispatch.rs` | Dual-channel: Slack Block Kit + PagerDuty Events v2. `WebhookColumns` resolver. `DashMap` cooldown dedup. PagerDuty fires only when `zone_count ≥ 2 AND total_hosts ≥ min_hosts_for_pagerduty`. |

### Key Design: Cross-Zone Gating for PagerDuty

> **AGENT INSTRUCTION: STRICT SAFEGUARD**
> You (the AI Agent) are strictly FORBIDDEN from changing the `threshold`, `ongoing_threshold`, or `min_zones` tuning parameters in the `ai_causal_clustering` stage pipeline without explicit USER consent. If a change is warranted, you MUST first document the exact intended changes in an `implementation_plan.md` artifact and explicitly request feedback to pause execution. Never auto-run or silently modify these hyperparameters.

The correlator's absolute purpose is to intercept and escalate **global multi-zone concurrent failures**. Because edge-level single-zone incidents are handled locally by `flexlog-rca-agent` directly, they are suppressed at the global stage.

**Webhook Dispatch Logic Rules**:
1. Slack ALWAYS fires for any received incident via Block Kit messages.
2. PagerDuty is strictly severity-gated. It ONLY triggers if `zone_count >= 2 AND total_hosts >= min_hosts_for_pagerduty`.
3. PagerDuty Events API relies on an immutable tracking `dedup_key`. The `dedup_key` MUST strictly be bound to the `cluster_id` (`format!("hivemind-{:08x}", cluster_id)`) to safely absorb overlapping sliding window anomalies into the same open incident ticket, preventing alert storms.

### Output
MFB format to `gs://my-bucket/data/hive-mind-correlator/` for querying via FlexDB.

---

## 6. Shared ML→AI Pipeline (flex-rca)

FlexLog maintains strict zero-hallucination pipelines by leveraging a shared library, `flex-rca`, across both the regional edge agents and the global Hive-Mind Correlator.

### Phase 1: Bayesian ML Pre-Filter
Instead of immediately calling an LLM, the pipeline computes a pairwise Bayesian affinity matrix across all candidate errors:
- **Linguistic Affinity**: Fastembed cosine similarity between error signatures.
- **Topological Propagation**: BFS shortest-path distance (hop count) dynamically computed from the `topology.yaml` CMDB.
- **Clustering**: High-recall Union-Find clustering separates obviously disjoint issues before reaching the LLM.

### Phase 2: Gemini Causal Evaluator
The `GeminiCausalEvaluator` acts as a deterministic causal partitioner. It receives the mathematical evidence from Phase 1 and enforces strict architectural reasoning:

```text
You are a Causal Subgraph Partitioner for a globally distributed enterprise system.
You receive a set of candidate incidents from an ML pre-filter. Your task is to partition
them into the MINIMUM number of causally connected subgraphs.

PARTITIONING RULES:
1. DEFAULT IS SEPARATION.
2. CONCURRENT TIMING IS NOT CAUSATION.
3. SAME ERROR ≠ SAME CAUSE.
4. TOPOLOGY CONSTRAINT.
...
```
This guarantees that Gemini operates purely on mathematically sound groundings rather than raw, noisy log lines.

---

## 7. Deployment Topology

FlexLog ships as container images. The manifests that run them are
deployment-specific and are not part of this repo, so what follows describes the
*shape* a deployment has to satisfy rather than any particular cluster.

### Components

| Component | Cardinality | Placement constraint |
|-----------|-------------|----------------------|
| FlexLog Agent | one per observed site | must be able to read the node's container logs |
| RCA Agent | one per site | reads the shards the local agent writes |
| Hive-Mind Correlator | exactly one, globally | must be in the cluster that owns the Kafka consumer group |

> **Critical Rule**: exactly one Hive-Mind Correlator may be running against a
> given consumer group. Start a second one in another cluster and the group's
> partitions stay assigned to the first — the new instance sits idle and
> silently correlates nothing. Always check where an existing correlator lives
> before starting one.

### Identity

Agents need read access to the object store holding the shards and, if the
Gemini path is enabled, credentials for the inference endpoint. Both are
resolved at runtime from the environment — see the `configuration` skill. Under
Kubernetes the usual arrangement is a single service account bound via Workload
Identity; nothing in the code assumes that specific mechanism.

### Image build

The Dockerfile lives at `crates/flexlog/Dockerfile` and is built from the
workspace root so it can see the shared crates:

```bash
docker build --platform linux/amd64 \
  -f crates/flexlog/Dockerfile \
  -t <your-registry>/flexlog-agent:latest .
```

The build compiles `flexlog-agent` together with the workspace crates it depends
on (`flex-format`, `flexstream-kafka-client`).

### Pod affinity

Where the agent tails another pod's logs off the node filesystem, it needs
`podAffinity` against that pod — co-scheduling is a correctness requirement, not
an optimisation, because `/var/log/containers` is node-local.

---

## 8. Zero-Copy Architecture Enforcement

### Arrow First — No Intermediate Structs at Scale

- **Columnar Builders**: Use `LogBatchBuilder` to push primitives and dictionaries directly into Arrow `ArrayBuilder`s.
- **No Per-Row Structs**: Never instantiate intermediate Rust `struct`s to represent parsed rows in hot paths.
- **String Handling**: Dictionary-encode low-cardinality strings (hosts, namespaces, severity). Raw messages go into UTF8 slices.

### Column Resolver Pattern (FlexStream Stages)

All FlexStream pipeline stages MUST pre-resolve Arrow column references at the start of `process()` — never inside row loops:

```rust
// ✅ CORRECT: Pre-resolve once per batch
struct WebhookColumns<'a> {
    zone_count: Option<&'a UInt32Array>,
    narrative:  Option<&'a StringArray>,
    ...
}

// ❌ WRONG: Dynamic lookup per row
for row in 0..batch.num_rows() {
    let col = batch.column_by_name("zone_count")  // O(N) per row!
        .unwrap().as_any().downcast_ref::<UInt32Array>();
}
```

### Embedding Extractor Pattern (FlexLog RCA)

Column type coercion and Dictionary resolution MUST be resolved once via enum dispatch outside of hot loops. You must NEVER downcast `.as_any()` dynamically inside row iterators:

```rust
enum StringExtractor<'a> {
    Dict(&'a DictionaryArray<UInt32Type>, &'a StringArray),
    Plain(&'a StringArray),
    Large(&'a LargeStringArray),
    None,
}

enum EmbeddingExtractor<'a> {
    DictF16(&'a DictionaryArray<UInt32Type>, &'a FixedSizeListArray, &'a Float16Array),
    DictF32(&'a DictionaryArray<UInt32Type>, &'a FixedSizeListArray, &'a Float32Array),
    F16(&'a FixedSizeListArray, &'a Float16Array),
    F32(&'a FixedSizeListArray, &'a Float32Array),
    None,
}
```

> **Critical Rule**: When running cosine similarity bounds crossing a batch (like `find_correlated_events`), you MUST use `extract_unique_embeddings()` to perform dictionary-level optimization. We calculate similarities `K` times (for unique templates) and map back, rather than calculating `N` times for every single log line.

### SIMD-JSON Reusable Buffers

JSON parsing in hot paths MUST use reusable `simd_json` byte buffers rather than `serde_json::from_str` heap allocations per row.

---

## 9. Pipeline Safety & WAL

All streaming and collection flows must survive partial destruction without data loss:

- **WAL**: Utilize the embedded `WalWriter` (`src/wal/`) with configurable `OverflowPolicy` (`drop_oldest` vs `block`).
- **Checkpoints**: FlexStream correlator uses GCS-backed checkpoint files with `sigterm`/`boundary` tiers.
- **Graceful Shutdown**: FlexLog agents handle `SIGTERM` with `terminationGracePeriodSeconds: 120` for checkpoint flush.
- **Recreate Strategy**: The Hive-Mind Correlator uses `strategy: Recreate` — never run 2 pods concurrently (consumer group offset conflict).

---

## 10. Extensibility: Adding New Features

### Adding a New Agent Mode
1. Add the mode string to the `match cli.mode.as_str()` dispatch in `src/main.rs`
2. Implement the mode function in the appropriate module
3. Create a K8s manifest targeting the mode via `command: ["flexlog-agent", "--mode", "new_mode"]`

### Adding a New RCA Stage
1. Create a new module in `src/rca/`
2. Wire it into the daemon loop in `src/rca/daemon.rs`
3. If it produces data for the Hive-Mind Correlator, encode it into the `IncidentVector` Avro schema via `src/rca/incident_publish.rs`
4. Add self-event patterns to `SELF_EVENT_PATTERNS` to prevent recursive ingestion

### Adding a New FlexStream Correlator Stage
1. Implement the `Stage` trait in `flexstream/src/engine/stages/`
2. Register it in the `stage_factory.rs` YAML type dispatcher
3. Use the `ColumnResolver` pattern — pre-resolve all Arrow columns at batch entry
4. Add the stage to the correlator pipeline YAML
5. Write integration tests in `flexstream/tests/hive_mind_integration.rs`

### Adding a New Deployment Zone
1. Duplicate the `-ppn` K8s manifests (agent + rca-agent) for the new zone
2. Set a unique `zone_id` in the RCA config (e.g., `"zone_id": "CN-1"`)
3. Point the GCS sink to a zone-scoped prefix (e.g., `data/cn_cluster_logs/`)
4. Deploy the FlexLog agent + RCA agent pair to the target cluster
5. The Hive-Mind Correlator will automatically ingest the new zone's incident vectors via the shared Kafka topic

---

## 11. Development Guidelines

- **Single-Binary Design**: `flexlog-agent` uses `--mode` flags. Never fork into separate binaries.
- **Rust Only for Infrastructure**: Python is only for Data Science/SDK usage in `pyflex`. The FlexLog agent and RCA agent are pure Rust.
- **Testing**: Follow TDD for all RCA modules. See `src/rca/anomaly.rs` for test patterns using `make_shard()` helpers.
- **Embedding Model**: `BGE-small-en-v1.5` (384D, quantized ONNX) via `fastembed`. Always run on `spawn_blocking` threads, never on the async hot path.
- **Incident bus auth**: Uses `flexstream-kafka-client`, which exposes an auth-provider seam rather than implementing any one scheme. Plain SASL is built in; JWT/OIDC flows are supplied by whatever provider the deployment registers. Credentials always come from the environment or a secret manager at runtime, never from the config file.
