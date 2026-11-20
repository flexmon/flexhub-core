# PyFlex — Agent Skills & Workflows

This `.agents` folder contains the AI skills and workflows for the **PyFlex** repository — the zero-copy Python SDK for reading *Flex binary formats.

## What is PyFlex?

PyFlex is a Rust-native Python extension (PyO3) that decodes MFB, GFB, and H3F binary files from GCS or local paths directly into Polars DataFrames via the Arrow C FFI — with zero intermediate copies. It provides lazy evaluation with filename-based partition pruning, embedded DataFusion SQL with spatial UDFs, and a vertically integrated FlexDB client for server-side queries via Arrow IPC.

**Key capabilities:**
- **Zero-copy decode**: Rust-native *Flex readers → Arrow C FFI → Polars without Python object overhead
- **Lazy scanning**: Filename-based partition pruning (epoch ranges, shard bounds) before any bytes are read
- **Embedded SQL**: DataFusion SQL with H3 and geometry UDFs runs in-process
- **FlexDB client**: Route heavy queries server-side to a deployed FlexDB instance, results arrive as Arrow IPC
- **Configurable guardrails**: Scan limits prevent accidental full-dataset reads

---

## 📚 Skills

### `pyflex`
**File:** [`skills/pyflex/SKILL.md`](./skills/pyflex/SKILL.md)

The complete reference for **all PyFlex APIs and patterns**. Covers:
- Zero-copy architecture: Rust decode → Arrow C FFI → Polars
- Dataset scanning APIs (`scan_mfb`, `scan_h3f`, `scan_gfb`)
- Lazy evaluation and filename-based partition pruning
- Embedded DataFusion SQL with spatial UDFs
- FlexDB client integration for server-side query offloading
- Scan guardrails and configuration
- Common query patterns and anti-patterns

**Use when:** Writing data analysis scripts, building pipelines that read *Flex datasets, integrating PyFlex with Jupyter notebooks or production Python services.

---

### `env-pointer`
**File:** [`skills/env-pointer/SKILL.md`](./skills/env-pointer/SKILL.md)

Hub-and-Spoke pointer to the central environment configuration in `flexhub/config.yaml`. Provides GCS bucket paths, GCP project, and FlexDB endpoint settings.

**Use when:** Any operation requiring GCP/GCS configuration or FlexDB connection details.

---

## ⚡ Workflows

### `/flex-query`
**File:** [`workflows/flex-query.md`](./workflows/flex-query.md)

**Generate a runnable PyFlex Python script from a natural language data analysis request.**

Given a description of what you want to analyze and the dataset name, this workflow:
1. Reads the dataset schema from its manifest (`/tables` or local `.manifest.json`)
2. Identifies the correct query pattern (lazy scan, embedded SQL, or FlexDB offload)
3. Selects appropriate column projections and epoch range filters
4. Generates a complete, runnable Python script with PyFlex APIs
5. Handles spatial queries (H3 aggregation, bounding box filters) automatically

**Usage:**
```
/flex-query Show me average forward-link throughput per terminal over the last 24 hours from the device telemetry dataset
/flex-query Find the top 10 H3 cells by session count in the flow usage dataset for yesterday
```

**Use when:** You want to query a *Flex dataset without writing boilerplate scan/filter/SQL code from scratch.
