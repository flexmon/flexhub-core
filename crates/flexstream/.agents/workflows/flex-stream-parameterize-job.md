---
description: Automates the parameterization of an existing unparameterized FlexStream job to support multi-environment rolling via envsubst templates.
---

# Parameterize a FlexStream Job

This workflow instructs agents on how to convert a hardcoded `pipelines/*.yaml` job into an environment-aware template (`.yaml.template`) capable of being deployed to DEV, PREPROD, and PROD.

## Steps

### 1. Identify Target Files
Locate the specific job files that need parameterization:
- `pipelines/{job-name}.yaml`
- `k8s/{job-name}/deployment.yaml`
- `k8s/{job-name}/pod-monitoring.yaml`

### 2. Extract Variables into Job-Specific `.env`
Read the `pipelines/{job-name}.yaml` and identify environment-specific values. Create the `.env` files in `envs/dev/`, `envs/preprod/`, and `envs/prod/`.
Name the file `envs/{env}/{job-name}.env`.

**Important Variable Naming Rules:**
- Avoid indexed arrays (`SOURCE_0_TOPIC_ID`). Use semantic names based on the source alias/purpose (`SOURCE_PRIMARY_TOPIC_ID`, `SOURCE_NDR_TOPIC_ID`, `LOOPBACK_FLQ_TOPIC_ID`).
- **Do not** redefine global variables (`GCP_PROJECT_ID`, `GCS_BUCKET_NAME`, `TARGET_NAMESPACE`, `KAFKA_SVC_USER`) — these are already in `envs/{env}/global.env`.

**Example Extraction:**
```bash
# envs/dev/level1-example.env
export SOURCE_PRIMARY_ENV="GCPEUDEV"
export SOURCE_PRIMARY_TOPIC_ID="<hash>"
export SOURCE_PRIMARY_TOPIC_NAME="device-telemetry.raw"

export BQ_SINK_DATASET="l1_device_telemetry_silver"
export BQ_SINK_TABLE_FLQ="l1_device_telemetry_flq"
export BQ_SINK_TABLE_RLQ="l1_device_telemetry_rlq"
```

### 3. Convert YAMLs to `.template`
Copy the target files to `.template` suffix and replace hardcoded values with `${VARIABLE}` syntax.

**Pipeline YAML (`pipelines/{job-name}.yaml.template`)**:
Replace bucket paths, topic IDs, topic names, environments, and BigQuery destinations:
```yaml
source:
  env: ${SOURCE_PRIMARY_ENV}
  topic_id: "${SOURCE_PRIMARY_TOPIC_ID}"

bq_sink:
  project: "${GCP_PROJECT_ID}"
  dataset: "${BQ_SINK_DATASET}"
  tables:
    flq: "${BQ_SINK_TABLE_FLQ}"
```

**Deployment YAML (`k8s/{job-name}/deployment.yaml.template`)**:
```yaml
  namespace: ${TARGET_NAMESPACE}
...
          image: us-docker.pkg.dev/${GCP_PROJECT_ID}/flexstream/flexstream:${IMAGE_TAG}
          args: ["--config", "gs://${GCS_BUCKET_NAME}/flexstream/job_configuration/{job-name}.yaml"]
...
            - name: KAFKA_SVC_USER
              value: ${KAFKA_SVC_USER}
```

**PodMonitoring YAML (`k8s/{job-name}/pod-monitoring.yaml.template`)**:
```yaml
  namespace: ${TARGET_NAMESPACE}
```

### 4. Remove Hardcoded YAMLs
Delete the old, hardcoded files to prevent duplicate file conflicts:
```bash
rm pipelines/{job-name}.yaml
rm k8s/{job-name}/deployment.yaml
rm k8s/{job-name}/pod-monitoring.yaml
```

### 5. Validation
Perform a dry-run to ensure the variables substitute correctly:
```bash
source envs/dev/global.env
source envs/dev/{job-name}.env
envsubst < pipelines/{job-name}.yaml.template
```

### 6. Notify the User
Inform the user that the job has been parameterized and is ready for rollout using `./k8s/scripts/deploy-job.sh`.
