---
description: Scaffold a new FlexStream streaming job from a Kafka topic — extracts the Avro schema, samples the stream, generates pipeline YAML, deployment manifests, dashboard, unit tests, and deploys
---

# Create a New FlexStream Streaming Job

// turbo-all

This workflow creates a complete FlexStream pipeline end-to-end. **You execute every step** — the user only provides the topic and describes what they want.

> [!IMPORTANT]
> **Read the FlexStream skill first**: `.agents/skills/flexstream/SKILL.md`
> **Read the `configuration` skill**: nothing environment-specific is checked
> into this repo. Broker URLs, registry URLs, credentials, buckets and registry
> hosts all come from the environment at runtime.

---

## Step 0: Gather User Input

Ask the user for:

1. **Source topic** — the Kafka topic name or ID
2. **Sink topic** (optional) — if this is a translation/loopback job
3. **Pipeline purpose** — what the streaming ETL should accomplish
4. **Consumption gap threshold** — how long (minutes) without Kafka consumption before alerting (default: `10`)
5. **Production gap threshold** — how long (minutes) without output records before alerting (default: `10`); applies per sink type

If the user provides a sink topic, this is a **translation pipeline** (source schema → sink schema).
If no sink topic, this is an **aggregation/transform pipeline** (source → object store / warehouse output).

---

## Step 1: Reach the Cluster

You need three things, and all three come from the environment — never from a
file in this repo:

| What | Where it comes from |
|---|---|
| Bootstrap brokers | `$KAFKA_BROKERS` (or the deployment's own variable) |
| Schema Registry URL | `$SCHEMA_REGISTRY_URL` |
| Credentials | env vars, or a secret manager via the registered `SecretResolver` |

If the deployment uses a token-based scheme rather than plain SASL, it registers
its own `KafkaAuthProvider` (see the "Authentication is a seam" section of the
FlexStream skill). In that case, follow that deployment's own workflow to obtain
a token before continuing — the rest of this workflow is unchanged.

> [!CAUTION]
> Never write a fetched token, password or JWT into a file inside the repo, and
> never paste one into a commit, a test fixture or a pipeline YAML.

---

## Step 2: Retrieve Avro Schemas

### Source topic schema

```bash
curl -s "$SCHEMA_REGISTRY_URL/subjects/{SOURCE_TOPIC}-value/versions/latest" \
  | jq -r '.schema' | jq '.' > "$WORK/source_schema.json" && \
jq -r '.fields[] | "  \(.name): \(.type | if type == "object" then .type else . end)"' "$WORK/source_schema.json"
```

### Sink topic schema (if loopback/translation)

```bash
curl -s "$SCHEMA_REGISTRY_URL/subjects/{SINK_TOPIC}-value/versions/latest" \
  | jq -r '.schema' | jq '.' > "$WORK/sink_schema.json" && \
jq -r '.fields[] | "  \(.name): \(.type | if type == "object" then .type else . end)"' "$WORK/sink_schema.json"
```

> [!IMPORTANT]
> **Save both schemas as `.avsc` files** alongside the pipeline YAML in your
> deployment repository. They are mounted into the container and referenced by
> the pipeline YAML and stages. They do not belong in this repo.

---

## Step 3: Sample the Source Stream

Tap the source stream and keep a handful of records for unit testing.

**Analyze the sample records:**
- Identify field types and value ranges
- Note any nested structures (records, arrays, maps)
- Check for null handling patterns
- Determine the event timestamp field
- Estimate message rate from timestamps

Print a summary showing field names, types, and sample values.

---

## Step 4: Design the Pipeline Architecture

Based on the schema analysis and user's stated purpose, classify each field and determine which composable stages/blocks are needed.

### Field Classification

| Classification | Description | FlexStream Component |
|---------------|-------------|---------------------|
| **Identifier** | Entity keys | `group_by` or entity tracking |
| **Counter** | Monotonically increasing | LAG delta candidates |
| **Metric** | Numeric values | Aggregation (SUM, AVG, weighted_avg) |
| **Categorical** | String enums | `group_by` dimensions, `column_transforms` |
| **Timestamp** | Epoch fields | `timestamp_field` for event-time windows |
| **Nested** | MAP or JSON | `map_extract` or `json_unnest` |
| **Foreign Key** | References another table | `pre_enrichment` dimension JOIN |

### Composable Blocks

```
Source (Kafka) → [Stages] → [Transform] → [Processing] → Output (object store / Kafka)

Composable stages:              Transform blocks (L1):         Processing blocks (L2):
  ├── avro_decode                  ├── avro_fields                ├── column_transforms
  ├── avro_translate               ├── map_extract                ├── pre_enrichment (dimension JOIN)
  ├── cross_zone_similarity        ├── json_unnest                ├── pre_aggregation (IF/ELSE)
  ├── llm_synthesize               ├── lag (stateful deltas)      ├── window (tumbling | hop)
  └── webhook_dispatch             └── derive                     │     ├── group_by
                                                                  │     ├── aggregations
                                                                  │     └── joins
                                                                  └── post_aggregation
```

### Component Selection Rules

| If pipeline needs... | Use this component |
|---------------------|-------------------|
| Flat Avro → columns | `transform.avro_fields` or `stages: [avro_decode]` |
| Schema translation (int→Fixed, restructure) | `stages: [avro_decode, avro_translate]` + loopback |
| MAP\<STRING,STRING\> keys → columns | `transform.map_extract` |
| JSON array → rows | `transform.json_unnest` with `row_filter` |
| Counter → rate delta | `transform.lag` with composite `key` |
| String normalization | `processing.column_transforms` |
| Warehouse lookup per row | `processing.pre_enrichment` (type: dimension) |
| Lookup table fed by the stream itself | `state_tables` + `stages: [direct_state_update (state_table:), enrich (state_table:)]` |
| Preload that lookup table or a stage's state before the first record | `state_bootstrap` (loads FlexDB snapshots; fetch failures are logged and skipped) |
| Per-row IF/ELSE | `processing.pre_aggregation` |
| Time-windowed aggregation | `processing.window` (tumbling or hop) |
| SUM/AVG/MIN/MAX/COUNT | `processing.window.aggregations` |
| Weighted mean | `weighted_avg` aggregation |
| Computed metrics from results | `processing.post_aggregation` |
| Kafka stream enrichment | `processing.window.joins` (type: stream) |
| Warehouse dimension enrichment | `processing.window.joins` (type: dimension) |
| Republish to Kafka | `loopback` |
| Write to a warehouse table | `bigquery_sink` (streaming inserts) |
| Fuse multi-zone faults | `stages: [cross_zone_similarity]` |
| Global summary narrative | `stages: [llm_synthesize]` |
| Alert routing | `stages: [webhook_dispatch]` (with debounce) |

### Present to User

Present the field classification table and proposed pipeline architecture to the user for approval before generating files.

---

## Step 5: Generate All Artifacts

After user approval, generate these files. All of them are **deployment data**
and belong in a deployment repository, not in this one.

### 5a. Pipeline YAML

**Template:**
```yaml
name: {pipeline-name}
version: 1
tuning_bucket: "${TUNING_URI}"

source:
  type: kafka
  topic_id: "{TOPIC_ID}"
  topic_name: "{from stream metadata}"
  format: avro
  consumer_group: "flexstream-{pipeline-name}"
  batch_size: 2000
  restart_strategy: resume
  max_replay_seconds: 300

auth:
  username_env: KAFKA_SVC_USER
  password_env: KAFKA_SVC_PASSWORD

# ... assemble stages / transform / processing from approved design ...

output:
  format: mfb
  gcs_bucket: "${OUTPUT_URI}/{pipeline-name}/"
  compress: gzip
  merge_partitions: true
  shard_period: "60s"
  epoch_interval: "60s"
  flush_mode: on_close
  allowed_lateness: "10s"
  static_columns: [...]
  temporal_columns: [...]
  manifest:
    live_ttl: "1h"
    merged_interval: "1h"
    merged_ttl: "24h"

monitoring:
  prometheus:
    port: 9090
    enabled: true
```

> [!CAUTION]
> `auth:` carries **variable names**, never values. A password, token or secret
> path written literally into a pipeline YAML is a leak.

### 5b. Deployment manifest

Fill in from your deployment template:

| Placeholder | Description | Sizing Guide |
|------------|-------------|-------------|
| `{{DEPLOYMENT_NAME}}` | K8s deployment name | `flexstream-{short-name}` |
| `{{PIPELINE_LABEL}}` | Pipeline label | `{pipeline-name}` |
| `{{JOB_NAME}}` | Config folder | `{pipeline-name}` |
| `{{CPU_REQUEST}}` | CPU request | L1: `500m`, L2: `1`, L2 large: `2` |
| `{{CPU_LIMIT}}` | CPU limit | L1: `2`, L2: `4`, L2 large: `8` |
| `{{MEMORY_REQUEST}}` | Memory request | L1: `1Gi`, L2: `2Gi`, L2 large: `4Gi` |
| `{{MEMORY_LIMIT}}` | Memory limit | L1: `4Gi`, L2: `12Gi`, L2 large: `24Gi` |

Every deployment must also carry the `NODE_NAME` env var and the `podinfo`
Downward API volume — see the Deployment section of the FlexStream skill.

### 5c. Pod Monitoring

Fill in `pod-monitoring.yaml` and its data-quality annotations:

| Placeholder | Value |
|---|---|
| `{{DEPLOYMENT_NAME}}` | Deployment name |
| `{{PIPELINE_LABEL}}` | Pipeline label |
| `{{DQ_CONSUMED_GAP_MIN}}` | Consumption gap threshold from Step 0 (default `10`) |
| `{{DQ_PRODUCED_GAP_MIN}}` | Production gap threshold from Step 0 (default `10`) |
| `{{DQ_OUTPUT_TABLES_VAR}}` | Comma-separated references to the output table(s) |

**One `no_*_production` alert fires per resolved table name** — list all output tables.

**Sink-type adjustments** (apply after filling placeholders):

- **No warehouse sink** (translation/loopback-only): remove the `dq-produced-gap-minutes`,
  `dq-output-table` and `dq-output-dataset` annotations entirely.
- **Object-store sink**: uncomment `dq-gcs-produced-gap-minutes` and set it to the production
  gap threshold. If the output is table-scoped, also uncomment `dq-gcs-output-table`.
- **Kafka loopback**: uncomment `dq-loopback-produced-gap-minutes` and set it to the production
  gap threshold. If the loopback is table-scoped, also uncomment `dq-loopback-output-table`.

### 5d. Dashboard

Render the dashboard from your template, replacing `{{PIPELINE_NAME}}`, `{{DEPLOYMENT_NAME}}` and `{{POD_REGEX}}`.

If the pipeline has no `loopback:` section, remove the loopback tile and adjust `yPos` values.

---

## Step 6: Write Unit Tests and Verify

Using the sampled source records from Step 3, write a unit test in the relevant
stage's tests module that:

1. Feeds the real source record through the stage chain
2. Prints the **INPUT** (source record) and **OUTPUT** (sink record) side by side
3. Asserts that every source field has a corresponding sink field
4. Verifies type coercion if applicable

**Run the tests:**
```bash
cargo test -p flexstream --lib engine::stages::{stage_module}::tests -- --nocapture
```

> [!NOTE]
> Sampled records must be sanitised before they become a checked-in fixture. If
> the test needs a live topic, gate it behind the `integration-tests` feature.

**Present the test output to the user** for visual verification before proceeding to deploy.

---

## Step 7: Deploy

Present the deployment commands and ask the user if they want you to execute them.

### 7a. Build and push the image

> [!CAUTION]
> **Production deployments:** if you are deploying to production or working on a
> `release-*` branch, **do not** build or push the image by hand. The release
> image is built exclusively by CI. **Skip this step completely.**

```bash
docker build --platform linux/amd64 \
  -f crates/flexstream/Dockerfile \
  -t "$REGISTRY/flexstream:latest" . && \
docker push "$REGISTRY/flexstream:latest"
```

Run from the **workspace root**.

### 7b. Publish the pipeline config

```bash
gcloud storage cp {pipeline-name}.yaml "$CONFIG_URI/{pipeline-name}/pipeline.yaml"
```

### 7c. Apply the manifests

```bash
source envs/{env}/global.env && source envs/{env}/{job-name}.env && \
envsubst < k8s/{job-name}/deployment.yaml.template     | kubectl apply -f - && \
envsubst < k8s/{job-name}/pod-monitoring.yaml.template | kubectl apply -f -
```

### 7d. Deploy the dashboard

Use your deployment repository's dashboard script.

### 7e. Wait for rollout

```bash
kubectl rollout status deployment/{deployment-name} -n "$NS" --timeout=180s
```

---

## Step 8: Verify

### 8a. Check pod status

```bash
kubectl get pods -n "$NS" -l pipeline={pipeline-label} -o wide
```

### 8b. Check startup logs

```bash
kubectl logs -n "$NS" deployment/{deployment-name} --tail=50 | \
  grep -iE "stage_factory|stage chain|shard flush|produced|error|WARN" | head -15
```

### 8c. Wait for the first shard flush

```bash
sleep 30 && kubectl logs -n "$NS" deployment/{deployment-name} --tail=20 | \
  grep -iE "shard|produced|error|WARN" | head -5
```

### 8d. Confirm no errors

```bash
kubectl logs -n "$NS" deployment/{deployment-name} --tail=100 | \
  grep -ciE "error|panic|WARN"
```

If errors are found, show them to the user. Otherwise, confirm the job is running successfully with the partition count, consumed/produced counts, and any relevant metrics.
