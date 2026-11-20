---
description: Generate and deploy a Google Cloud Monitoring dashboard for a FlexStream pipeline job — scaffold the k8s folder, register the job, regenerate from template, and push to GCP
---

# Generate & Deploy a FlexStream Dashboard

Creates a per-pipeline Google Cloud Monitoring dashboard from the standard template and deploys it to GCP. Use this whenever a new FlexStream job is stood up or when you need to bootstrap a missing dashboard for an existing job.

All commands run from the **workspace root** (the flexstream crate is at `crates/flexstream/`).

> [!IMPORTANT]
> Read `.agents/skills/flexstream-metrics/SKILL.md` before starting. The dashboard template uses specific MQL metric names and label conventions (`pipeline="{name}"`, namespace `flexstream`) that must match what the running pod emits.

// turbo-all

## 1. Determine job parameters

Ask the user (or infer from context) the following values — you will need all three:

| Variable | Description | Example |
|----------|-------------|---------|
| `JOB_FOLDER` | Folder name under `k8s/` (convention: `level{N}-{short-description}`) | `level2-usage-metrics` |
| `PIPELINE_NAME` | Exact `name:` field from the pipeline YAML config | `level2-usage-metrics` |
| `DEPLOYMENT_NAME` | Kubernetes deployment name (convention: `flexstream-{short}`) | `flexstream-usage-metrics` |

Derive `POD_REGEX` automatically as `{DEPLOYMENT_NAME}.*`.

If the pipeline YAML already exists, confirm the `name:` field by running:
```bash
grep '^name:' pipelines/<pipeline-file>.yaml
```

## 2. Create the k8s job folder

```bash
mkdir -p k8s/<JOB_FOLDER>
```

## 3. Register the job in generate-dashboards.sh

Open `k8s/scripts/generate-dashboards.sh` and add the new job to the `JOBS` dict inside the Python heredoc. Add it in alphabetical order alongside the existing entries:

```python
"<JOB_FOLDER>": {
    "PIPELINE_NAME": "<PIPELINE_NAME>",
    "DEPLOYMENT_NAME": "<DEPLOYMENT_NAME>",
    "POD_REGEX": "<DEPLOYMENT_NAME>.*",
},
```

> [!CAUTION]
> Never hand-edit `k8s/<JOB_FOLDER>/dashboard.json` directly. It is always generated from `k8s/templates/dashboard.json`. Any manual edits will be overwritten on the next `generate-dashboards.sh` run.

## 4. Generate the dashboard from the template

```bash
source ~/.profile && ./k8s/scripts/generate-dashboards.sh
```

Expected output:
```
📊 Generating dashboards from template...

✅ <JOB_FOLDER>: regenerated dashboard.json
...

Done. Next step: ./k8s/scripts/deploy-dashboard.sh all
```

Verify the generated file exists and contains the correct pipeline name:
```bash
python3 -c "import json; d=json.load(open('k8s/<JOB_FOLDER>/dashboard.json')); print(d['displayName'])"
```

Expected: `FlexStream: <PIPELINE_NAME>`

## 5. Deploy the dashboard to Google Cloud Monitoring

Deploy only the new job's dashboard (faster than deploying all):
```bash
source ~/.profile && ./k8s/scripts/deploy-dashboard.sh <JOB_FOLDER>
```

Expected output:
```
📊 <JOB_FOLDER>: Creating new dashboard 'FlexStream: <PIPELINE_NAME>'...
✅ <JOB_FOLDER>: Created successfully
```

If the dashboard already exists in Cloud Monitoring (e.g. you are re-deploying after a template change), the script will automatically fetch the current etag and issue a PATCH update instead of creating a duplicate.

## 6. Verify in Cloud Monitoring

```bash
source ~/.profile && gcloud monitoring dashboards list \
  --project="$GCP_PROJECT_ID" \
  --format="value(displayName)" \
  | grep "<PIPELINE_NAME>"
```

Expected: `FlexStream: <PIPELINE_NAME>` is listed.

Open the dashboard in the GCP console to confirm all widgets are loading. If charts show "No data":

| Symptom | Check |
|---------|-------|
| All charts empty | Is the pipeline pod running? `kubectl get pods -n flexstream` |
| All charts empty | Is GMP collector running? `kubectl get pods -n gmp-system` |
| All charts empty | Does `pod-monitoring.yaml` exist and match pod labels? |
| `pipeline` filter wrong | Does `PIPELINE_NAME` exactly match the `name:` in the YAML config? |

> [!TIP]
> If GMP shows stale data or the collector missed the pod, restart it: `kubectl rollout restart daemonset/collector -n gmp-system`

## 7. Commit the generated files

```bash
git add k8s/<JOB_FOLDER>/dashboard.json k8s/scripts/generate-dashboards.sh
git commit -m "chore: add Cloud Monitoring dashboard for <PIPELINE_NAME>"
```

---

## Re-deploying an Existing Dashboard After Template Changes

If you modified `k8s/templates/dashboard.json` and want to push the change to a single job:

```bash
# Regenerate all dashboards from updated template
source ~/.profile && ./k8s/scripts/generate-dashboards.sh

# Deploy only the affected job
source ~/.profile && ./k8s/scripts/deploy-dashboard.sh <JOB_FOLDER>
```

To push to all jobs at once:
```bash
source ~/.profile && ./k8s/scripts/deploy-dashboard.sh all
```

See `/flex-update-dashboards` for the template-editing workflow.
