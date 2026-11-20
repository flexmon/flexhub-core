# 🛠️ FlexHub Developer Guides

*A comprehensive technical reference for building, extending, and operating streaming pipelines, query engines, and data formats in the FlexHub ecosystem.*

---

## Core Developer Guides

| Guide | Specification Document | Focus Area & Description |
|---|---|---|
| **Flex Format Operations** | [**`flex-format-guide.md`**](flex-format-guide.md) | How to use `flex-format` encoders and decoders in Rust, enforce zero-copy memory alignment, manage base/shard separation, and leverage agentic inspection tools (`/describe-flex`, `/generate-flex-ingest`). |
| **FlexStream Pipelines & Stages** | [**`flexstream-guide.md`**](flexstream-guide.md) | How to write declarative `pipeline.yaml` streaming jobs, configure windowing aggregations, implement custom Rust stages via `StreamStage`, and use agentic deployment workflows (`/flex-create-streaming-job`, `/flex-stream-deploy`). |
| **FlexDB SQL & UDF Extensions** | [**`flexdb-guide.md`**](flexdb-guide.md) | How to configure dataset catalogs (`catalog.yaml`), execute zero-copy Arrow IPC queries over HTTP, implement custom spatial and scalar UDFs, and automate catalog management (`/flex-update-catalog`, `/flex-deploy-db`). |
| **PyFlex Python Analytics** | [**`pyflex-guide.md`**](pyflex-guide.md) | How to analyze Flex datasets in Python using zero-copy Polars DataFrames, execute local partition-pruned scans via embedded DataFusion, dispatch remote FlexDB cluster queries, and use `/flex-query`. |

---

## Agent Skills & Slash Commands Summary

Each developer guide documents specialized agent skills and automated slash commands available to engineers and automated coding agents:

| Component | Specialized Skills | Available Slash Commands / Workflows |
|---|---|---|
| **`flex-format`** | `h3flex-format`, `geoflex-format`, `metricflex-format`, `dgflex-format`, `env-pointer` | `/describe-flex`, `/generate-flex-ingest` |
| **`flexstream`** | `flexstream`, `flexstream-performance`, `flexstream-metrics`, `env-pointer` | `/flex-create-streaming-job`, `/flex-stream-parameterize-job`, `/flex-stream-deploy`, `/flex-create-dashboard`, `/flex-update-dashboards` |
| **`flexdb`** | `flexdb`, `query-remote-flexdb`, `env-pointer` | `/flex-update-catalog`, `/flex-deploy-db` |
| **`pyflex`** | `pyflex`, `env-pointer` | `/flex-query` |
