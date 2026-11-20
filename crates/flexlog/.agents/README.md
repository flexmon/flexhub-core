# FlexLog — Agent Skills & Workflows

This `.agents` folder contains the AI skills and workflows for **FlexLog** — the
log ingest, classification and root-cause-analysis agent of the FlexHub
workspace.

## What is FlexLog?

FlexLog is a single Rust binary (`flexlog-agent`) that runs in several modes off
the same executable. It tails container logs, classifies them with a local ONNX
model, writes them into *Flex binary shards, and then runs a multi-stage RCA
pipeline over those shards: severity gating, dense retrieval with a bi-encoder,
cross-encoder reranking, Bayesian topological scoring, and finally an optional
LLM causal-partitioning pass. Confirmed incidents are published as Avro
`IncidentVector` records onto an incident bus, where a single federated
Hive-Mind Correlator joins them across sites.

**Key design principles:**
- **One binary, many modes** — `--mode` selects agent, RCA, or backfill; there
  is no separate service to keep in version lockstep.
- **Zero-copy Arrow** — logs stay in Arrow arrays from decode to scoring. No
  intermediate `Vec<Struct>` at scale.
- **Evidence before inference** — the Bayesian and topological stages prune the
  candidate set so the LLM only ever sees a small, mathematically grounded
  subset. The LLM never reads raw log lines.
- **Local models first** — embedding and reranking run in-process on CPU
  (`fastembed`, quantized ONNX), always on `spawn_blocking` threads.

---

## 📚 Skills

### `flexlog-architecture`
**File:** [`skills/flexlog-architecture/SKILL.md`](./skills/flexlog-architecture/SKILL.md)

The architectural ground truth for FlexLog: module map, the RCA stage pipeline,
the Hive-Mind Correlator integration, the deployment shape and its co-location
constraints, and the zero-copy rules any new code has to satisfy. Read this
before adding a stage or touching the memory model.

### `flexlog-autonomous-rca`
**File:** [`skills/flexlog-autonomous-rca/SKILL.md`](./skills/flexlog-autonomous-rca/SKILL.md)

The governing philosophy — why the pipeline is staged the way it is, and how to
evaluate a proposed change against the autonomous-RCA thesis. Consult it when a
design decision is a judgement call rather than a mechanical one.

### `configuration`
**File:** [`skills/configuration/SKILL.md`](./skills/configuration/SKILL.md)

How FlexLog is configured: environment variables and runtime-supplied URIs.
There is no repo-root config file — if a skill tells you to read one, it is out
of date.

---

## ⚡ Workflows

This crate ships no workflows. The Bayesian tunables live in
`src/rca/math.rs` and are documented in the `flexlog-autonomous-rca` skill;
driving a tuning loop against a real network topology needs topology extraction
and a scenario runner, both of which are deployment-specific and live outside
this repo.
