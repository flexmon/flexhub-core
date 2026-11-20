---
description: Update FlexStream monitoring dashboards — edit template, regenerate per-job configs, and deploy to Cloud Monitoring
---

# Update FlexStream Dashboards

**Single source of truth**: `k8s/templates/dashboard.json`. NEVER edit per-job `dashboard.json` files directly — they are generated from the template.

All commands run from `services/flexstream/`.

// turbo-all

## 1. Edit the dashboard template

Make your changes to the **template only**:

```
k8s/templates/dashboard.json
```

Template placeholders (substituted per-job automatically):
- `{{PIPELINE_NAME}}` — Pipeline name from YAML config
- `{{DEPLOYMENT_NAME}}` — K8s deployment name
- `{{POD_REGEX}}` — Pod name regex for K8s metrics

## 2. Regenerate all per-job dashboard configs

This script reads the template, substitutes placeholders for each job, preserves existing etags, and writes each job's `dashboard.json`:

```bash
source ~/.profile && ./k8s/scripts/generate-dashboards.sh
```

Output:
```
✅ level1-device-telemetry: regenerated dashboard.json
✅ level1-flight-tracks: regenerated dashboard.json
...
```

To preview without writing:
```bash
source ~/.profile && ./k8s/scripts/generate-dashboards.sh --dry-run
```

## 3. Deploy dashboards to Cloud Monitoring

Push all regenerated dashboards to GCP:

```bash
source ~/.profile && ./k8s/scripts/deploy-dashboard.sh all
```

Or deploy a single job:
```bash
source ~/.profile && ./k8s/scripts/deploy-dashboard.sh level2-usage-metrics
```

## Adding a new job

1. Add the job to the `JOBS` dict in `k8s/scripts/generate-dashboards.sh`
2. Create the job folder under `k8s/` (e.g., `k8s/level1-new-job/`)
3. Run steps 2 and 3 above

> [!CAUTION]
> Never hand-edit individual `k8s/level*/dashboard.json` files. Changes will be overwritten by `generate-dashboards.sh`.
