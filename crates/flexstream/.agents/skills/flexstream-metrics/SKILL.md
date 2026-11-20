---
name: flexstream-metrics
description: FlexStream Prometheus metrics architecture — BatchMetricsGuard aspect-oriented pattern, metric naming conventions, dashboard integration, GMP scraping, and per-stage instrumentation contracts.
---

# FlexStream Metrics — Prometheus Instrumentation Architecture

Comprehensive metrics instrumentation for FlexStream pipelines using Google Managed Prometheus (GMP). **All common per-batch metrics are emitted via the aspect-oriented `BatchMetricsGuard` pattern** — individual code paths must NOT duplicate metric emission logic.

> [!IMPORTANT]
> When adding new processing stages or code paths, **always use `BatchMetricsGuard`** for common metrics. Never emit `batches_processed`, `batch_latency_ms`, `event_time_skew_seconds`, or `avro_decode_latency_ms` directly. The guard handles all of these automatically.

## When to Use This Skill

- Adding new processing stages or pipeline code paths
- Adding custom per-stage Prometheus metrics
- Creating or modifying GMP dashboards for pipelines
- Debugging metric scraping or dashboard "no data" issues
- Understanding how metrics flow from Rust → Prometheus → GMP → Cloud Monitoring dashboards

## Architecture Overview

```
┌─────────────────────────────┐
│      FlexStream Pod         │
│                             │
│  ┌───────────────────────┐  │        ┌──────────────┐
│  │  BatchMetricsGuard    │──┼───────▶│ /metrics:9090│
│  │  (per-batch aspect)   │  │        │ (Prometheus)  │
│  └───────────────────────┘  │        └──────┬───────┘
│                             │               │
│  ┌───────────────────────┐  │               ▼
│  │  Per-Stage Metrics    │──┤        ┌──────────────┐
│  │  (stage_duration,     │  │        │ GMP Collector │
│  │   stage_rows_in/out)  │  │        │ (DaemonSet)   │
│  └───────────────────────┘  │        └──────┬───────┘
│                             │               │
│  ┌───────────────────────┐  │               ▼
│  │  Domain Metrics       │──┤        ┌──────────────┐
│  │  (bytes_written,      │  │        │ Google Cloud  │
│  │   shards_written,     │  │        │ Monitoring    │
│  │   checkpoint_*)       │  │        └──────────────┘
│  └───────────────────────┘  │
└─────────────────────────────┘
```

## Key Files

| File | Purpose |
|------|---------|
| `src/metrics/batch_guard.rs` | `BatchMetricsGuard` — aspect-oriented per-batch metric emission |
| `src/metrics/prometheus.rs` | `FlexStreamMetrics` — all metric definitions + HTTP server |
| `src/metrics/mod.rs` | Module exports |
| `src/engine/pipeline.rs` | Guard construction + `finish()` calls in partition loop |
| `k8s/{job}/pod-monitoring.yaml` | GMP PodMonitoring CRD for scrape config |
| `k8s/{job}/dashboard.json` | GCP Cloud Monitoring dashboard definition |

## BatchMetricsGuard Pattern

### Core Contract

The `BatchMetricsGuard` is the **single point of truth** for common per-batch metrics. It is constructed at the top of every batch iteration and emits all metrics on `finish()`:

```rust
use crate::metrics::batch_guard::BatchMetricsGuard;

while let Some(batch) = rx.recv().await {
    // ─── Construct guard at batch start ───
    let mut guard = BatchMetricsGuard::new(shared.metrics.clone(), partition);

    // ... Avro decode ...
    guard.record_decode(decode_start.elapsed().as_millis());

    // ... processing (any code path) ...
    guard.set_event_time(max_event_time);  // watermark tracking

    // ... loopback publish (optional) ...
    guard.record_loopback(count, "table_name");

    // ... shard flush, etc. ...

    // ─── Emit all metrics (REQUIRED at end of every path) ───
    guard.set_batch_processing_ms(total_processing_ms);  // optional override
    guard.finish();
}
```

### What `finish()` Emits

| Metric | Type | Labels | Emitted When |
|--------|------|--------|-------------|
| `flexstream_batches_processed` | Counter | `{partition}` | Always |
| `flexstream_batch_latency_ms` | Histogram | `{partition}` | Always |
| `flexstream_event_time_skew_seconds` | Gauge | `{partition}` | When `set_event_time()` called |
| `flexstream_avro_decode_latency_ms` | Histogram | — | When `record_decode()` called |
| `flexstream_loopback_published_total` | Counter | `{table}` | When `record_loopback()` called |

### Safety Nets

- **Debug mode:** `Drop` logs an error if `finish()` was never called — catches forgotten paths during development
- **Release mode:** `Drop` silently emits `batches_processed` and `event_time_skew` as a safety net to avoid metric loss in production

### Rules for New Code Paths

1. **ALWAYS** construct `BatchMetricsGuard` at the top of the batch loop
2. **ALWAYS** call `guard.finish()` before `continue`, `break`, or loop end
3. **NEVER** emit `batches_processed`, `batch_latency_ms`, `event_time_skew_seconds`, or `avro_decode_latency_ms` directly — the guard owns these
4. If a path hits an error and `continue`s, either call `guard.finish()` or `drop(guard)` explicitly (the Drop safety net will handle it)
5. Domain-specific metrics (GCS writes, shard counts, enrichment) remain inline — they are NOT part of the guard

## Metric Naming Conventions

All metrics use the `flexstream_` prefix and snake_case naming per Prometheus best practices.

### Metric Categories

#### Throughput Counters
```
flexstream_records_consumed_total{partition}        # Kafka records consumed
flexstream_records_produced_total{partition, table}  # Output records produced
flexstream_bytes_consumed_total{partition}           # Kafka bytes consumed
flexstream_bytes_written_total{table}                # GCS bytes written
flexstream_shards_written_total{table}               # GCS shard writes
flexstream_loopback_published_total{table}           # Kafka loopback records
flexstream_batches_processed_total{partition}        # Batches processed
```

#### Latency Histograms
```
flexstream_batch_latency_ms{partition}               # End-to-end batch latency
flexstream_gcs_write_latency_ms                      # GCS write latency
flexstream_avro_decode_latency_ms                    # Avro decode latency
flexstream_transform_latency_ms                      # JSON/MAP transform latency
flexstream_lag_latency_ms                            # LAG delta computation
flexstream_encode_latency_ms                         # *Flex encode latency
```

#### State Gauges
```
flexstream_lag_state_keys                            # LAG entity count
flexstream_lag_state_bytes                           # LAG memory estimate
flexstream_partition_count                           # Assigned partitions
flexstream_consumer_lag{partition}                   # Per-partition consumer lag
flexstream_event_time_skew_seconds{partition}        # Event time freshness
```

#### Composable Stage Metrics
```
flexstream_stage_duration_seconds{stage_type, stage_index}  # Per-stage duration
flexstream_stage_errors_total{stage_type, error_policy}     # Per-stage errors
flexstream_stage_rows_in{stage_type, stage_index}           # Stage input rows
flexstream_stage_rows_out{stage_type, stage_index}          # Stage output rows
```

### Adding New Metrics

When adding a new metric:

1. **Define** it in `FlexStreamMetrics` struct in `prometheus.rs`
2. **Register** it in the `FlexStreamMetrics::new()` constructor
3. **Add to registry** via `Box::new(metric.clone())` in the registration vec
4. **Export** by adding the field assignment at the end of `new()`
5. **Decide scope:**
   - **Common per-batch metric?** → Add to `BatchMetricsGuard` via a new accumulator method + emission in `finish()`
   - **Domain-specific metric?** → Emit directly at the call site (e.g., `shared.metrics.bytes_written.inc_by()`)

### Constant Labels

Every metric automatically carries a `pipeline` const_label set to the pipeline name from YAML config. This enables dashboard filtering by pipeline:

```yaml
# Dashboard MQL query
fetch prometheus_target
| metric 'prometheus.googleapis.com/flexstream_batches_processed_total/counter'
| filter resource.namespace == 'flexstream'
      && metric.pipeline == 'level1-device-stats-metrics-v2'
```

## GMP Scraping Configuration

### PodMonitoring CRD

Each pipeline needs a `PodMonitoring` resource in the `flexstream` namespace:

```yaml
apiVersion: monitoring.googleapis.com/v1
kind: PodMonitoring
metadata:
  name: flexstream-{job-short-name}-monitoring
  namespace: flexstream
spec:
  selector:
    matchLabels:
      app: flexstream
      pipeline: {pipeline-name}
  endpoints:
    - port: metrics  # Must match container port name
      path: /metrics
      interval: 30s
```

### Pod Labels Required

Deployments must have these labels for GMP discovery:

```yaml
metadata:
  labels:
    app: flexstream
    pipeline: {pipeline-name}  # Must match PodMonitoring selector
spec:
  containers:
    - ports:
        - name: metrics        # Must match PodMonitoring endpoint port
          containerPort: 9090
```

### Debugging "No Data" in Dashboards

Common causes and fixes:

| Symptom | Check | Fix |
|---------|-------|-----|
| All charts empty | GMP collector running? | `kubectl get pods -n gmp-system` |
| All charts empty | Collector exporting? | Check logs for `DeadlineExceeded` → restart collector |
| Specific chart empty | Metric being emitted? | Code path may skip metric (use BatchMetricsGuard) |
| Specific chart empty | PodMonitoring selector match? | Compare pod labels with PodMonitoring selector |
| Chart shows wrong pipeline | `metric.pipeline` filter | Check const_label matches pipeline name in YAML |
| Data stops after deploy | GMP collector restart needed? | `kubectl rollout restart daemonset/collector -n gmp-system` |

## Dashboard Integration

Dashboards are JSON definitions in `k8s/{job}/dashboard.json`. Deploy with:

```bash
./k8s/scripts/deploy-dashboard.sh {job-name}
# Or deploy all:
./k8s/scripts/deploy-dashboard.sh all
```

### Dashboard Query Patterns (MQL)

```sql
-- Rate of records consumed per second
fetch prometheus_target
| metric 'prometheus.googleapis.com/flexstream_records_consumed_total/counter'
| filter resource.namespace == 'flexstream'
      && metric.pipeline == '{pipeline-name}'
| align rate(1m)
| group_by [metric.partition], [value_records_consumed_total_aggregate: aggregate(value.records_consumed_total)]

-- Event time skew (freshness)
fetch prometheus_target
| metric 'prometheus.googleapis.com/flexstream_event_time_skew_seconds/gauge'
| filter resource.namespace == 'flexstream'
      && metric.pipeline == '{pipeline-name}'
| group_by [metric.partition], [value_event_time_skew_seconds_mean: mean(value.event_time_skew_seconds)]
```

## Loopback Map Lookup Pattern

For pipelines with Kafka loopback, the producer map uses:
- **Table-specific key**: when loopback config has `table: some_table`
- **`__passthrough__` key**: when loopback config has no `table` field (flat Avro-to-Avro translation)

The composable stages path falls back from table-specific to `__passthrough__`:

```rust
if let Some(producer) = loopback_map.get(table_name.as_str())
    .or_else(|| loopback_map.get("__passthrough__")) {
    // publish batch
    guard.record_loopback(published, &table_name);
}
```

> [!CAUTION]
> If adding a new loopback path, always use the `.or_else(|| loopback_map.get("__passthrough__"))` pattern. Without it, passthrough loopback configs silently fail to publish.
