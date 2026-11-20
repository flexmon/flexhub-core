# Flex Ecosystem Guide

This guide explains how the Flex platform is structured and how your team can deploy or integrate with it without forking the source code.

---

## The Two-Layer Model

```
flexhub (this repo)               ← source of truth for code + images
├── builds Docker images (CI)
└── publishes to Artifact Registry

Your deployment repo              ← source of truth for your deployment
├── references the image tag
├── owns your k8s manifests
└── owns your catalog / pipeline config
```

flexhub CI builds and pushes images on every push to `develop*`, `preprod*`, and `release*` branches. Your team never needs to compile Rust or build Docker images — you reference the tag that CI produces.

Image registry:
```
us-docker.pkg.dev/<gcp-project>/flexhub/<service>:<tag>
```

Where `<tag>` is the branch name (e.g. `develop-bchen-mono`, `preprod-2.0.0`, `release-2.0.0`).

---

## Deploying FlexDB for Your Team

flexdb is a SQL query server over flex-format datasets stored in GCS. To run your own instance:

### 1. Create a catalog YAML

A catalog tells flexdb what datasets to serve and how to schema them. Production catalogs live in your own deployment repo, not here; for a working starting point copy one of the catalogs under `crates/flexdb/tests/fixtures/`, which are exercised by the test suite and so are guaranteed to parse:

```yaml
# my-team-catalog.yaml
datasets:
  - name: my_dataset
    schema: my_schema
    path: gs://my-bucket/data/my_dataset   # directory holding <name>.manifest.json and the shards
    format: mfb          # or h3f, gfb, dgf
# Optional: SQL view on top of the raw table
views:
  - name: my_dataset_recent
    schema: my_schema
    sql: |
      SELECT ts, terminal_id, metric_a, metric_b
      FROM my_schema.my_dataset
      WHERE ts >= now() - INTERVAL '1 hour'
```

Supported format values: `mfb`, `h3f`, `gfb`, `dgf`. These name the dataset type; every dataset's shards are SHD4 (`.shd4`) files ([SHD4](architecture/formats/shd4.md)).

### 2. Mount the catalog into your k8s deployment

```yaml
# k8s/deployment.yaml
containers:
  - name: flexdb
    image: us-docker.pkg.dev/my-gcp-project/flexhub/flexdb:develop
    args: ["--catalog", "/etc/flexdb/catalog.yaml", "--addr", "0.0.0.0:3000"]
    volumeMounts:
      - name: catalog
        mountPath: /etc/flexdb
volumes:
  - name: catalog
    configMap:
      name: flexdb-catalog
```

Push your catalog as a ConfigMap:
```bash
kubectl create configmap flexdb-catalog --from-file=catalog.yaml=my-team-catalog.yaml
```

### 3. Query it

Point `crates/flexdb/tools/flexdb-query.html` at your flexdb endpoint URL and run SQL directly in the browser.

---

## Creating a FlexStream Pipeline Deployment

flexstream is a stateful Kafka-to-Flex streaming engine. A pipeline deployment repo tells flexstream which pipelines to run and how to configure them.

### Structure of a pipeline deployment repo

```
rtdp-my-pipelines/
├── envs/
│   ├── dev/
│   │   └── global.env        # IMAGE_TAG=develop, Kafka endpoints, GCS bucket
│   ├── preprod/
│   │   └── global.env        # IMAGE_TAG=preprod-2.0.0
│   └── release/
│       └── global.env        # IMAGE_TAG=release-2.0.0
├── pipelines/
│   ├── my-pipeline-a/
│   │   ├── pipeline.yaml     # pipeline definition
│   │   └── IMAGE_TAG         # optional per-pipeline tag override
│   └── my-pipeline-b/
│       └── pipeline.yaml
└── k8s/
    └── deployment.yaml       # flexstream k8s deployment
```

### global.env

```bash
# envs/dev/global.env
IMAGE_TAG=develop
KAFKA_BROKERS=kafka.dev.example.com:9092
GCS_BUCKET=gs://my-team-bucket
FLEX_ENV=dev
```

### pipeline.yaml

```yaml
# pipelines/my-pipeline-a/pipeline.yaml
name: my-pipeline-a
input:
  topic: my-kafka-topic
  consumer_group: my-pipeline-a-cg
output:
  type: gcs
  bucket: gs://my-team-bucket
  prefix: data/my-pipeline-a/
  format: mfb
stages:
  - type: passthrough          # L1: just write what comes in
```

### k8s deployment

```yaml
containers:
  - name: flexstream
    image: us-docker.pkg.dev/my-gcp-project/flexhub/flexstream:develop
    env:
      - name: FLEX_PIPELINE_DIR
        value: /etc/flexstream/pipelines
    volumeMounts:
      - name: pipelines
        mountPath: /etc/flexstream/pipelines
```

---

## Using PyFlex (Python)

pyflex provides Python bindings for flex-format encoding and decoding.

```bash
pip install pyflex  # or build from crates/pyflex/ with maturin
```

```python
import pyflex

# Open a dataset (a directory of .shd4 shards plus its manifest) and load it
df = pyflex.open("gs://my-bucket/data/my_dataset/").collect()

# Encode a DataFrame as an SHD4 shard
with open("output.shd4", "wb") as f:
    f.write(pyflex.encode_shard(df, epoch_count=1, entity_count=len(df)))
```

---

## Image Tags and Environments

| Branch pattern | GCP project | Image tag |
|---|---|---|
| `develop*` | `my-gcp-project-dev` | branch name (e.g. `develop`, `develop-bchen-mono`) |
| `preprod*` | `my-gcp-project-pre` | branch name (e.g. `preprod-2.0.0`) |
| `release*` | `my-gcp-project-prod` | branch name (e.g. `release-2.0.0`) |

All three services (flexdb, flexstream, flexlog) publish images with the same tag on the same push.

---

## FlexDB Operator Tools

Two browser-based tools ship in `crates/flexdb/tools/`. Open them directly in a browser — no server needed, just a running flexdb endpoint.

Open `crates/flexdb/tools/flexdb-query.html` in a browser, enter your flexdb endpoint URL (e.g. `http://localhost:3000`), and run SQL. The tool includes map and chart panels for geo/time data — no server or build step needed.

---

## Ecosystem at a Glance

```
                              ┌─────────────────────────────────┐
                              │           flexhub (this repo)   │
                              │  flex-format  flexdb  flexstream │
                              │  flex-rca     flexlog  pyflex    │
                              │                                  │
                              │  CI builds + pushes Docker images│
                              └───────────────┬─────────────────┘
                                              │ image tag
                              ┌───────────────┼───────────────┐
                              ▼               ▼               ▼
                    ┌─────────────┐  ┌───────────────┐  ┌──────────────┐
                    │  flexdb     │  │ flexstream    │  │  flexlog     │
                    │  deploy repo│  │ pipeline repo │  │  deploy repo │
                    │  k8s/       │  │ envs/         │  │  k8s/        │
                    │  catalogs/  │  │ pipelines/    │  │  manifests/  │
                    └─────────────┘  └───────────────┘  └──────────────┘
                              │               │
                              ▼               ▼
                    ┌─────────────────────────────────┐
                    │      GCS (YOUR_BUCKET)          │
                    │   flex shards: .shd4            │
                    │   (mfb, h3f, gfb, dgf datasets) │
                    └─────────────────────────────────┘
```

---

## Adding a New Dataset End-to-End

1. **Write data** — use flexstream (streaming from Kafka) or pyflex (batch) to produce `.shd4` shard files in GCS. flexdb locates a dataset's shards through its `*.manifest.json`, which flexstream writes.
2. **Add a catalog entry** — add a dataset block to your catalog YAML in your flexdb deployment repo.
3. **Deploy flexdb** — apply your updated ConfigMap; flexdb hot-reloads the catalog.
4. **Query** — open `flexdb-query.html`, point at your flexdb URL, and run SQL.
