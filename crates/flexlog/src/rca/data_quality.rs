use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use chrono::Utc;
use gcp_auth::TokenProvider;
use serde_json::json;
use tracing::{info, warn};

use kube::{Api, Client as KubeClient};
use kube::api::{ApiResource, DynamicObject, ListParams};

use crate::config::{DataQualityConfig, DataQualityPipeline};

pub async fn check_all(
    config: &DataQualityConfig,
    slack_channels: &HashMap<String, String>,
    client: &KubeClient,
    cooldown: &mut HashMap<String, Instant>,
    firing_since: &mut HashMap<String, Instant>,
    dashboard_cache: &mut HashMap<String, (String, Instant)>,
) {
    let pipelines = discover_pipelines(client, &config.namespace).await;
    if pipelines.is_empty() {
        info!("DQ: no pipelines discovered with flexstream.io/data-quality=true label");
        return;
    }
    let project_id = std::env::var("GEMINI_PROJECT_ID")
        .unwrap_or_else(|_| "".to_string());

    // Initialize token provider once; used for dashboard auto-discovery across all pipelines.
    let token_provider: Option<Arc<dyn TokenProvider>> = gcp_auth::provider().await
        .map_err(|e| warn!("DQ: failed to init GCP token provider for dashboard lookup: {}", e))
        .ok();
    let http_client = reqwest::Client::new();
    let cache_ttl = std::time::Duration::from_secs(600);

    for pipeline in &pipelines {
        let dashboard_url = if let Some(ref id) = pipeline.dashboard_id {
            // Annotation override takes priority over auto-discovery.
            Some(format!(
                "https://console.cloud.google.com/monitoring/dashboards/builder/{}?project={}",
                id, project_id
            ))
        } else {
            let cached_id = dashboard_cache
                .get(&pipeline.name)
                .filter(|(_, t)| t.elapsed() < cache_ttl)
                .map(|(id, _)| id.clone());

            let resolved_id = if let Some(id) = cached_id {
                Some(id)
            } else if let Some(ref tp) = token_provider {
                let id = lookup_dashboard_id(&pipeline.name, &project_id, &http_client, tp).await;
                if let Some(ref id) = id {
                    dashboard_cache.insert(pipeline.name.clone(), (id.clone(), Instant::now()));
                }
                id
            } else {
                None
            };

            resolved_id.map(|id| format!(
                "https://console.cloud.google.com/monitoring/dashboards/builder/{}?project={}",
                id, project_id
            ))
        };

        check_pipeline(pipeline, config, slack_channels, cooldown, firing_since, &project_id, dashboard_url).await;
    }
}

/// Queries the GCP Cloud Monitoring Dashboards API to find the dashboard ID for a pipeline.
/// Dashboards are matched by the `labels.pipeline` label set at creation time.
/// Returns the UUID portion of the dashboard resource name, or None if not found / on error.
async fn lookup_dashboard_id(
    pipeline_name: &str,
    project_id: &str,
    http_client: &reqwest::Client,
    token_provider: &Arc<dyn TokenProvider>,
) -> Option<String> {
    let token = token_provider
        .token(&["https://www.googleapis.com/auth/monitoring.read"])
        .await
        .map_err(|e| warn!("DQ: failed to get GCP token for dashboard lookup: {}", e))
        .ok()?;
    let url = format!(
        "https://monitoring.googleapis.com/v1/projects/{}/dashboards",
        project_id
    );
    let resp = http_client
        .get(&url)
        .bearer_auth(token.as_str())
        .send()
        .await
        .map_err(|e| warn!("DQ: dashboard API request failed for pipeline={}: {}", pipeline_name, e))
        .ok()?;
    let body: serde_json::Value = resp.json().await
        .map_err(|e| warn!("DQ: failed to parse dashboard API response: {}", e))
        .ok()?;
    for dash in body.get("dashboards")?.as_array()? {
        let label_match = dash.get("labels")
            .and_then(|l| l.as_object())
            .and_then(|l| l.get("pipeline"))
            .and_then(|v| v.as_str())
            == Some(pipeline_name);
        if label_match {
            return dash.get("name")?.as_str()?.split('/').last().map(|s| s.to_string());
        }
    }
    info!("DQ: no dashboard found with labels.pipeline={}", pipeline_name);
    None
}

/// Discovers pipeline data quality config from PodMonitoring CRDs in the given namespace.
/// Only resources labelled `flexstream.io/data-quality: "true"` are returned.
/// Each annotation is optional — its presence enables the corresponding check.
async fn discover_pipelines(client: &KubeClient, namespace: &str) -> Vec<DataQualityPipeline> {
    let ar = ApiResource {
        group: "monitoring.googleapis.com".into(),
        version: "v1".into(),
        api_version: "monitoring.googleapis.com/v1".into(),
        kind: "PodMonitoring".into(),
        plural: "podmonitorings".into(),
    };
    let api: Api<DynamicObject> = Api::namespaced_with(client.clone(), namespace, &ar);
    let lp = ListParams::default().labels("flexstream.io/data-quality=true");

    let list = match api.list(&lp).await {
        Ok(l) => l,
        Err(e) => {
            warn!("DQ: failed to list PodMonitoring resources in namespace={}: {}", namespace, e);
            return vec![];
        }
    };

    let mut pipelines = vec![];
    for obj in list.items {
        let resource_name = obj.metadata.name.as_deref().unwrap_or("unknown").to_string();
        let annotations = obj.metadata.annotations.as_ref();

        let pipeline_name = obj.data
            .get("spec")
            .and_then(|s| s.get("selector"))
            .and_then(|s| s.get("matchLabels"))
            .and_then(|l| l.get("pipeline"))
            .and_then(|p| p.as_str())
            .map(|s| s.to_string());

        let pipeline_name = match pipeline_name {
            Some(n) => n,
            None => {
                warn!("DQ: PodMonitoring {} has no pipeline label in spec.selector.matchLabels — skipping", resource_name);
                continue;
            }
        };

        let ann = |key: &str| -> Option<String> {
            annotations?.get(key).cloned()
        };

        // dq-output-tables (plural, new) wins; fall back to dq-output-table (singular, compat).
        let output_tables = ann("flexstream.io/dq-output-tables")
            .map(|v| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect::<Vec<_>>())
            .or_else(|| ann("flexstream.io/dq-output-table").map(|v| vec![v]))
            .unwrap_or_default();

        pipelines.push(DataQualityPipeline {
            name: pipeline_name,
            source_topic:                ann("flexstream.io/dq-source-topic"),
            output_tables,
            output_dataset:              ann("flexstream.io/dq-output-dataset"),
            consumed_gap_minutes:        ann("flexstream.io/dq-consumed-gap-minutes").and_then(|v| v.parse().ok()),
            produced_gap_minutes:        ann("flexstream.io/dq-produced-gap-minutes").and_then(|v| v.parse().ok()),
            gcs_produced_gap_minutes:    ann("flexstream.io/dq-gcs-produced-gap-minutes").and_then(|v| v.parse().ok()),
            gcs_output_table:            ann("flexstream.io/dq-gcs-output-table"),
            gcs_output_path:             ann("flexstream.io/dq-gcs-output-path"),
            loopback_produced_gap_minutes: ann("flexstream.io/dq-loopback-produced-gap-minutes").and_then(|v| v.parse().ok()),
            loopback_output_tables:      ann("flexstream.io/dq-loopback-output-tables")
                .map(|v| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect::<Vec<_>>())
                .or_else(|| ann("flexstream.io/dq-loopback-output-table").map(|v| vec![v]))
                .unwrap_or_default(),
            loopback_output_topic:       ann("flexstream.io/dq-loopback-output-topic"),
            loopback_output_topic_id:    ann("flexstream.io/dq-loopback-output-topic-id"),
            source_topic_id:             ann("flexstream.io/dq-source-topic-id"),
            skew_threshold_seconds:      ann("flexstream.io/dq-skew-threshold-seconds").and_then(|v| v.parse().ok()),
            cooldown_minutes:            ann("flexstream.io/dq-cooldown-minutes").and_then(|v| v.parse().ok()),
            lag_state_keys_max:          ann("flexstream.io/dq-lag-state-keys-max").and_then(|v| v.parse().ok()),
            lag_eviction_rate_per_min:   ann("flexstream.io/dq-lag-eviction-rate-per-min").and_then(|v| v.parse().ok()),
            batch_latency_p99_ms:        ann("flexstream.io/dq-batch-latency-p99-ms").and_then(|v| v.parse().ok()),
            dashboard_id:                ann("flexstream.io/dq-dashboard-id"),
            slack_channel:               ann("flexstream.io/dq-slack-channel"),
        });
    }

    info!("DQ: discovered {} pipeline(s) in namespace={}", pipelines.len(), namespace);
    pipelines
}

async fn check_pipeline(
    pipeline: &DataQualityPipeline,
    config: &DataQualityConfig,
    slack_channels: &HashMap<String, String>,
    cooldown: &mut HashMap<String, Instant>,
    firing_since: &mut HashMap<String, Instant>,
    project_id: &str,
    dashboard_url: Option<String>,
) {
    let cooldown_mins = pipeline.cooldown_minutes.unwrap_or(config.cooldown_minutes);
    let cooldown_dur = std::time::Duration::from_secs(cooldown_mins * 60);
    let now_utc = Utc::now().format("%Y-%m-%d %H:%M UTC").to_string();

    // Each entry: (condition_key, promql_query, severity, bq_table)
    // bq_table is Some only for no_bq_production conditions (used for per-table cooldown + display).
    let mut conditions: Vec<(String, String, &'static str, Option<String>)> = vec![];

    if let Some(gap) = pipeline.consumed_gap_minutes {
        conditions.push((
            "no_consumption".to_string(),
            format!(
                "(sum(rate(flexstream_records_consumed_total{{pipeline=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                pipeline.name, gap
            ),
            "CRITICAL",
            None,
        ));
    }

    if let Some(gap) = pipeline.produced_gap_minutes {
        for table in &pipeline.output_tables {
            conditions.push((
                "no_bq_production".to_string(),
                format!(
                    "(sum(rate(flexstream_bq_rows_written_total{{pipeline=\"{}\",table=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                    pipeline.name, table, gap
                ),
                "CRITICAL",
                Some(table.clone()),
            ));
        }
    }

    if let Some(gap) = pipeline.gcs_produced_gap_minutes {
        let query = match pipeline.gcs_output_table.as_deref() {
            Some(table) => format!(
                "(sum(rate(flexstream_shards_written_total{{pipeline=\"{}\",table=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                pipeline.name, table, gap
            ),
            None => format!(
                "(sum(rate(flexstream_shards_written_total{{pipeline=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                pipeline.name, gap
            ),
        };
        conditions.push(("no_gcs_production".to_string(), query, "CRITICAL", None));
    }

    if let Some(gap) = pipeline.loopback_produced_gap_minutes {
        if pipeline.loopback_output_tables.is_empty() {
            conditions.push((
                "no_loopback_production".to_string(),
                format!(
                    "(sum(rate(flexstream_loopback_published_total{{pipeline=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                    pipeline.name, gap
                ),
                "CRITICAL",
                None,
            ));
        } else {
            for table in &pipeline.loopback_output_tables {
                conditions.push((
                    "no_loopback_production".to_string(),
                    format!(
                        "(sum(rate(flexstream_loopback_published_total{{pipeline=\"{}\",table=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                        pipeline.name, table, gap
                    ),
                    "CRITICAL",
                    Some(table.clone()),
                ));
            }
        }
    }

    if let Some(threshold) = pipeline.skew_threshold_seconds {
        conditions.push((
            "skew_high".to_string(),
            format!(
                "max(flexstream_event_time_skew_seconds{{pipeline=\"{}\"}}) > {}",
                pipeline.name, threshold
            ),
            "WARNING",
            None,
        ));
    }

    if let Some(max_keys) = pipeline.lag_state_keys_max {
        conditions.push((
            "lag_state_keys_high".to_string(),
            format!(
                "max(flexstream_lag_state_keys{{pipeline=\"{}\"}}) > {}",
                pipeline.name, max_keys
            ),
            "WARNING",
            None,
        ));
    }

    if let Some(rate_threshold) = pipeline.lag_eviction_rate_per_min {
        conditions.push((
            "lag_eviction_rate_high".to_string(),
            format!(
                "rate(flexstream_lag_evicted_total{{pipeline=\"{}\"}}[5m]) * 60 > {}",
                pipeline.name, rate_threshold
            ),
            "CRITICAL",
            None,
        ));
    }

    if let Some(p99_ms) = pipeline.batch_latency_p99_ms {
        conditions.push((
            "batch_latency_high".to_string(),
            format!(
                "histogram_quantile(0.99, rate(flexstream_batch_latency_ms_bucket{{pipeline=\"{}\"}}[5m])) > {}",
                pipeline.name, p99_ms
            ),
            "WARNING",
            None,
        ));
    }

    for (condition_key, query, severity, bq_table) in &conditions {
        // BQ conditions include the table name in the cooldown key so each table tracks independently.
        let cooldown_key = match bq_table {
            Some(t) => format!("{}-{}-{}", pipeline.name, condition_key, t),
            None => format!("{}-{}", pipeline.name, condition_key),
        };

        if let Some(last_fired) = cooldown.get(&cooldown_key) {
            if last_fired.elapsed() < cooldown_dur {
                continue;
            }
        }

        match condition_is_firing(query).await {
            Ok(Some(actual_value)) => {
                info!(
                    "DQ alert firing: pipeline={} condition={} severity={} value={}",
                    pipeline.name, condition_key, severity, actual_value
                );
                // Track when condition first started firing; preserve start time across poll cycles.
                let already_firing = firing_since.contains_key(&cooldown_key);
                let fire_start = firing_since.entry(cooldown_key.clone()).or_insert_with(Instant::now);
                let firing_duration = if already_firing { Some(fire_start.elapsed()) } else { None };

                let condition_label = condition_display(condition_key, pipeline, bq_table.as_deref());
                let source_sink = condition_source_sink(condition_key, pipeline, project_id, bq_table.as_deref());
                let viz_query = condition_viz_query(condition_key, pipeline, bq_table.as_deref());
                let blocks = build_dq_blocks(
                    &pipeline.name,
                    &condition_label,
                    severity,
                    &now_utc,
                    Some(actual_value),
                    firing_duration,
                    project_id,
                    &viz_query,
                    dashboard_url.as_deref(),
                    source_sink,
                );
                let webhook = pipeline.slack_channel
                    .as_deref()
                    .or(config.slack_default_channel.as_deref())
                    .and_then(|ch| {
                        let url = slack_channels.get(ch);
                        if url.is_none() {
                            warn!("DQ: unknown slack_channel '{}' for pipeline={}, falling back to global webhook", ch, pipeline.name);
                        }
                        url
                    })
                    .map(String::as_str)
                    .unwrap_or(&config.slack_webhook);
                if let Err(e) = send_dq_alert(webhook, &blocks).await {
                    warn!("DQ Slack alert failed: pipeline={} condition={} err={}", pipeline.name, condition_key, e);
                } else {
                    cooldown.insert(cooldown_key, Instant::now());
                }
            }
            Ok(None) => {
                // Condition resolved — clear cooldown so a re-fire is treated as a new incident (IMP-3),
                // and clear firing_since so duration resets for the next incident (IMP-4).
                cooldown.remove(&cooldown_key);
                firing_since.remove(&cooldown_key);
            }
            Err(e) => {
                warn!("DQ PromQL query failed (pipeline={} condition={}): {}", pipeline.name, condition_key, e);
            }
        }
    }
}

/// Returns the actual metric value if the condition is currently firing, or None if not.
async fn condition_is_firing(query: &str) -> anyhow::Result<Option<f64>> {
    let raw = crate::telemetry::prometheus::query_prometheus(query).await?;
    let v: serde_json::Value = serde_json::from_str(&raw)?;
    let results = v
        .get("data")
        .and_then(|d| d.get("result"))
        .and_then(|r| r.as_array());

    match results {
        Some(arr) if !arr.is_empty() => {
            let val = arr[0]
                .get("value")
                .and_then(|v| v.as_array())
                .and_then(|a| a.get(1))
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<f64>().ok());
            Ok(Some(val.unwrap_or(0.0)))
        }
        _ => Ok(None),
    }
}

fn condition_source_sink(key: &str, pipeline: &DataQualityPipeline, project_id: &str, bq_table: Option<&str>) -> Option<(&'static str, String)> {
    match key {
        "no_consumption" => {
            let name = pipeline.source_topic.as_deref()?;
            let display = match pipeline.source_topic_id.as_deref() {
                Some(id) => format!("{} ({})", name, id),
                None => name.to_string(),
            };
            Some(("Source (Kafka)", display))
        }
        "no_bq_production" => bq_table.map(|table| {
            let display = match pipeline.output_dataset.as_deref() {
                Some(ds) => format!("{}.{}.{}", project_id, ds, table),
                None => table.to_string(),
            };
            ("Sink (BQ)", display)
        }),
        "no_gcs_production" => {
            let display = pipeline.gcs_output_path.as_deref()
                .or(pipeline.gcs_output_table.as_deref())
                .map(|s| s.to_string())
                .unwrap_or_else(|| "(any table)".to_string());
            Some(("Sink (GCS)", display))
        }
        "no_loopback_production" => {
            let display = match (pipeline.loopback_output_topic.as_deref(), pipeline.loopback_output_topic_id.as_deref(), bq_table) {
                (Some(topic), Some(id), Some(table)) if pipeline.loopback_output_tables.len() > 1 => {
                    format!("{} ({}) ({})", topic, id, table)
                }
                (Some(topic), Some(id), _) => format!("{} ({})", topic, id),
                (Some(topic), None, Some(table)) if pipeline.loopback_output_tables.len() > 1 => {
                    format!("{} ({})", topic, table)
                }
                (Some(topic), None, _) => topic.to_string(),
                (None, _, Some(table)) => table.to_string(),
                (None, _, None) => "(any table)".to_string(),
            };
            Some(("Sink (Kafka)", display))
        }
        _ => None,
    }
}

fn condition_viz_query(key: &str, pipeline: &DataQualityPipeline, bq_table: Option<&str>) -> String {
    match key {
        "no_consumption" => format!(
            "rate(flexstream_records_consumed_total{{pipeline=\"{}\"}}[5m])",
            pipeline.name
        ),
        "no_bq_production" => format!(
            "rate(flexstream_records_produced_total{{pipeline=\"{}\",table=\"{}\"}}[5m])",
            pipeline.name,
            bq_table.unwrap_or("")
        ),
        "no_gcs_production" => match pipeline.gcs_output_table.as_deref() {
            Some(table) => format!(
                "rate(flexstream_shards_written_total{{pipeline=\"{}\",table=\"{}\"}}[5m])",
                pipeline.name, table
            ),
            None => format!(
                "rate(flexstream_shards_written_total{{pipeline=\"{}\"}}[5m])",
                pipeline.name
            ),
        },
        "no_loopback_production" => match bq_table {
            Some(table) => format!(
                "rate(flexstream_loopback_published_total{{pipeline=\"{}\",table=\"{}\"}}[5m])",
                pipeline.name, table
            ),
            None => format!(
                "rate(flexstream_loopback_published_total{{pipeline=\"{}\"}}[5m])",
                pipeline.name
            ),
        },
        "skew_high" => format!(
            "max(flexstream_event_time_skew_seconds{{pipeline=\"{}\"}})",
            pipeline.name
        ),
        "lag_state_keys_high" => format!(
            "max(flexstream_lag_state_keys{{pipeline=\"{}\"}})",
            pipeline.name
        ),
        "lag_eviction_rate_high" => format!(
            "rate(flexstream_lag_evicted_total{{pipeline=\"{}\"}}[5m]) * 60",
            pipeline.name
        ),
        "batch_latency_high" => format!(
            "histogram_quantile(0.99, rate(flexstream_batch_latency_ms_bucket{{pipeline=\"{}\"}}[5m]))",
            pipeline.name
        ),
        _ => format!("flexstream_pipeline_info{{pipeline=\"{}\"}}", pipeline.name),
    }
}

fn condition_display(key: &str, pipeline: &DataQualityPipeline, bq_table: Option<&str>) -> String {
    match key {
        "no_consumption"   => format!("No Kafka consumption in last {}m", pipeline.consumed_gap_minutes.unwrap_or(0)),
        "no_bq_production" => {
            let gap = pipeline.produced_gap_minutes.unwrap_or(0);
            // When a pipeline has multiple BQ tables, disambiguate the table in the issue text.
            if pipeline.output_tables.len() > 1 {
                format!("No records written to BQ table `{}` in last {}m", bq_table.unwrap_or("?"), gap)
            } else {
                format!("No records written to BQ in last {}m", gap)
            }
        }
        "no_gcs_production"    => format!("No GCS shards written in last {}m", pipeline.gcs_produced_gap_minutes.unwrap_or(0)),
        "no_loopback_production" => {
            let gap = pipeline.loopback_produced_gap_minutes.unwrap_or(0);
            if pipeline.loopback_output_tables.len() > 1 {
                format!("No Kafka loopback records published for table `{}` in last {}m", bq_table.unwrap_or("?"), gap)
            } else {
                format!("No Kafka loopback records published in last {}m", gap)
            }
        }
        "skew_high"            => format!("Event time skew > {}s", pipeline.skew_threshold_seconds.unwrap_or(0.0)),
        "lag_state_keys_high" => format!(
            "Lag state keys > {} (accumulating without flush)",
            pipeline.lag_state_keys_max.unwrap_or(0)
        ),
        "lag_eviction_rate_high" => format!(
            "Lag eviction rate > {}/min (keys expiring before match — possible data loss)",
            pipeline.lag_eviction_rate_per_min.unwrap_or(0.0)
        ),
        "batch_latency_high" => format!(
            "Batch p99 latency > {}ms (processing slowdown)",
            pipeline.batch_latency_p99_ms.unwrap_or(0.0)
        ),
        other => other.to_string(),
    }
}

fn format_duration(d: std::time::Duration) -> String {
    let secs = d.as_secs();
    if secs < 60 {
        format!("{}s", secs)
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else {
        format!("{}h {}m", secs / 3600, (secs % 3600) / 60)
    }
}

fn build_dq_blocks(
    pipeline: &str,
    condition: &str,
    severity: &str,
    detected_at: &str,
    actual_value: Option<f64>,
    firing_duration: Option<std::time::Duration>,
    project_id: &str,
    viz_query: &str,
    dashboard_url: Option<&str>,
    source_sink: Option<(&str, String)>,
) -> serde_json::Value {
    let header_emoji = if severity == "CRITICAL" { "🔴" } else { "🟡" };

    let mut lines = vec![
        format!("*Pipeline:* {}", pipeline),
        format!("*Issue:* {}", condition),
    ];

    if let Some((label, value)) = source_sink {
        lines.push(format!("*{}:* {}", label, value));
    }

    lines.push(format!("*Detected:* {}", detected_at));

    if let Some(value) = actual_value {
        lines.push(format!("*Actual value:* {:.4}", value));
    }

    if let Some(duration) = firing_duration {
        lines.push(format!("*Firing for:* {}", format_duration(duration)));
    }

    let link_url = if let Some(url) = dashboard_url {
        url.to_string()
    } else {
        // Fall back to Metrics Explorer with the viz query pre-populated
        let page_state = format!(
            r#"{{"xyChart":{{"dataSets":[{{"timeSeriesQuery":{{"prometheusQuery":"{}"}}}}]}}}}"#,
            viz_query.replace('\\', "\\\\").replace('"', "\\\"")
        );
        format!(
            "https://console.cloud.google.com/monitoring/metrics-explorer;duration=PT1H?project={}&pageState={}",
            project_id,
            urlencoding::encode(&page_state)
        )
    };
    let link_label = if dashboard_url.is_some() { "View Pipeline Dashboard" } else { "View in GMP Metrics Explorer" };

    json!({
        "blocks": [
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": format!("{} Data Quality Alert", header_emoji)
                }
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": lines.join("\n")
                }
            },
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": format!("<{}|{}>", link_url, link_label)
                    }
                ]
            }
        ]
    })
}

async fn send_dq_alert(webhook: &str, blocks: &serde_json::Value) -> Result<(), String> {
    let client = reqwest::Client::new();
    let resp = client
        .post(webhook)
        .header("Content-Type", "application/json")
        .json(blocks)
        .send()
        .await
        .map_err(|e| format!("HTTP request failed: {}", e))?;

    if resp.status().is_success() {
        Ok(())
    } else {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        Err(format!("HTTP {} — {}", status, text))
    }
}
