# FlexStream — Agent Skills & Workflows

This `.agents` folder contains the AI skills and workflows for **FlexStream** — the Rust-native, zero-copy Kafka-to-*Flex streaming engine that replaces Apache Flink and Spark Streaming across the Flex ecosystem.

## What is FlexStream?

FlexStream is a 46K-line Rust streaming engine that consumes Avro telemetry from Kafka, applies zero-copy columnar transformations and windowed aggregations, and writes MFB/GFB/H3F binary shards to object storage in real time. It is fully declarative — all pipeline behavior is defined in YAML with no code changes required for new jobs.

**Key differentiators vs. Flink/Spark:**
- Single self-contained pod per pipeline (no coordinator, no JobManager)
- AutoTuner derives 13 runtime parameters automatically from stream velocity
- In-process partition merge eliminates external compaction jobs
- Per-pipeline monitoring dashboard scaffolded automatically
- First-class late record handling via configurable grace periods + late-file routing

---

## 📚 Skills

Skills are loaded automatically by the AI when you work in this crate. Read them directly for deeper reference.

### `flexstream`
**File:** [`skills/flexstream/SKILL.md`](./skills/flexstream/SKILL.md)

The primary reference for **everything FlexStream**. Covers:
- Full composable stage chain architecture (`StageChainExecutor`; `StageConfig` in `src/engine/stage.rs` is the authoritative list of stage types)
- Complete pipeline YAML reference (source, transform, processing, output, checkpoint, loopback)
- State tables (`state_tables`, `storage: lookup | arrow`), the `state_table:` option on `enrich` and `direct_state_update`, and `state_bootstrap` startup seeding from FlexDB snapshots
- The in-memory property graph over Arrow state tables (a library API, no YAML)
- Zero-copy Arrow columnar pipeline internals
- In-process partition merge / compaction (`merge_partitions`)
- AutoTuner tiers and EWMA drift detection
- Checkpoint system (boundary + SIGTERM tiers)
- Object-store output, streaming manifests, and file naming conventions

**Use when:** Writing or modifying pipeline YAML, adding new stages, debugging Avro decode or enrichment, tuning shard timing, understanding the merge/compaction flow.

---

### `flexstream-metrics`
**File:** [`skills/flexstream-metrics/SKILL.md`](./skills/flexstream-metrics/SKILL.md)

Complete reference for FlexStream's **Prometheus instrumentation architecture**. Covers:
- `BatchMetricsGuard` — the mandatory aspect-oriented pattern for per-batch metrics
- All metric names, types, and labels (`flexstream_*` namespace)
- Per-stage composable metrics (`stage_duration_seconds`, `stage_rows_in/out`)
- Managed-Prometheus `PodMonitoring` CRD configuration
- Dashboard query patterns
- Debugging "no data" issues in the monitoring backend

**Use when:** Adding new pipeline stages, creating dashboards, debugging missing metrics, understanding how metrics flow from Rust → Prometheus → scrape → dashboard.

---

### `flexstream-performance`
**File:** [`skills/flexstream-performance/SKILL.md`](./skills/flexstream-performance/SKILL.md)

The **zero-copy architecture law book** for FlexStream. Every PR touching hot paths must be reviewed against these rules. Covers:
- 7 core zero-copy rules (one copy maximum, no per-row heap allocations, pre-resolved downcasts, O(1) column lookup, once-compiled filters, batch ops over row loops, single RecordBatch construction)
- Memory management patterns (DashMap eviction, shard buffer bounds, Arc sharing)
- JSON parsing with `simd_json` reusable buffers vs. `serde_json` anti-pattern
- Stage implementation checklist (10-point pre-PR verification)
- Antipattern reference table with quantified throughput impacts

**Use when:** Adding or reviewing any pipeline stage, debugging memory growth or throughput regressions, enforcing performance standards in code review.

---

### `configuration`
**File:** [`skills/configuration/SKILL.md`](./skills/configuration/SKILL.md)

How FlexStream is configured: environment variables at process start, and a
pipeline YAML supplied by path. There is no repo-root config file, and no
project ID, bucket name or cluster name is checked in anywhere.

**Use when:** Any operation that needs to know where a value comes from — bucket
URIs, broker lists, credentials. The answer is always "from the environment or
the pipeline YAML", never "hardcoded in the repo".

---

## ⚡ Workflows

Workflows automate multi-step operational tasks. Invoke with the `/slash-command` syntax.

### `/flex-create-streaming-job`
**File:** [`workflows/flex-create-streaming-job.md`](./workflows/flex-create-streaming-job.md)

**Scaffold a complete new FlexStream pipeline from scratch.**

End-to-end workflow that:
1. Extracts the Avro schema from a Kafka topic
2. Samples the live stream to understand velocity, cardinality, and record structure
3. Generates a complete pipeline YAML with the appropriate stage chain
4. Scaffolds deployment manifests, `pod-monitoring.yaml`, and a dashboard config
5. Presents findings with feature selection options (LAG columns, aggregations, JOINs, merge)

**Use when:** Onboarding a new Kafka topic to the FlexStream pipeline.

---

### `/flex-create-dashboard`
**File:** [`workflows/flex-create-dashboard.md`](./workflows/flex-create-dashboard.md)

**Generate and deploy a monitoring dashboard for an existing FlexStream job.**

Step-by-step workflow that:
1. Collects `JOB_FOLDER`, `PIPELINE_NAME`, and `DEPLOYMENT_NAME`
2. Creates `k8s/<JOB_FOLDER>/` and registers the job in `generate-dashboards.sh`
3. Renders the dashboard from the standard template (`k8s/templates/dashboard.json`)
4. Deploys via `deploy-dashboard.sh` (handles create vs. etag-safe PATCH)
5. Verifies the dashboard is listed

**Use when:** Bootstrapping a monitoring dashboard for a new or existing pipeline.

---

### `/flex-update-dashboards`
**File:** [`workflows/flex-update-dashboards.md`](./workflows/flex-update-dashboards.md)

**Edit the shared dashboard template and push changes to all pipeline dashboards.**

Three-step workflow: edit `k8s/templates/dashboard.json` → regenerate all per-job configs via `generate-dashboards.sh` → deploy all via `deploy-dashboard.sh all`.

> ⚠️ Never edit individual `k8s/level*/dashboard.json` files — they are always generated outputs.

**Use when:** Changing dashboard widget design, adding new metric panels, or updating dashboard queries across all pipelines at once.

---

### `/flex-stream-parameterize-job`
**File:** [`workflows/flex-stream-parameterize-job.md`](./workflows/flex-stream-parameterize-job.md)

**Convert a hardcoded pipeline YAML into an environment-aware template.**

Turns `pipelines/{job}.yaml` into `pipelines/{job}.yaml.template` plus per-environment `.env` files, so the same job can be rendered for dev, preprod and prod with `envsubst`.

**Use when:** A pipeline that was written against one environment needs to be promoted through the others.

> [!NOTE]
> Pipeline YAML files, deployment manifests and dashboard configs are **data, not
> code**, and live outside this repo. The workflows above describe the shape those
> files take; where they are stored is deployment-specific.
