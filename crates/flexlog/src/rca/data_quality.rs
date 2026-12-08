use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use chrono::Utc;
use gcp_auth::TokenProvider;
use serde_json::json;
use tracing::{info, warn};

use kube::{Api, Client as KubeClient};
use kube::api::{ApiResource, DynamicObject, ListParams};

use crate::config::{DataQualityConfig, DataQualityPipeline, DqSource, DqXMattersOptIn};

/// Resolved credentials for the DQ-specific xMatters HTTP trigger.
#[derive(Debug, Clone)]
pub struct DqXMatters {
    pub url: String,
    pub api_key: String,
    pub secret: String,
    /// Agent zone (CN-1 / CN-2), included in the payload so on-call knows which cluster.
    pub zone_id: String,
}

/// Splits a comma-separated annotation value, trimming whitespace.
/// Empty entries are kept as "" so positional alignment is preserved.
fn split_csv(v: &str) -> Vec<String> {
    v.split(',').map(|s| s.trim().to_string()).collect()
}

/// Builds the per-source list from annotation values.
///
/// `topics` / `topic_ids` are the plural, comma-separated annotations
/// (dq-source-topics / dq-source-topic-ids); position N maps to FlexStream
/// source_index N (0 = primary, 1+ = union_sources order). When the plural
/// form is absent, the singular dq-source-topic / dq-source-topic-id pair is
/// used as source 0. An empty ID entry (or a missing one) means "no ID".
/// Empty topic entries are dropped but still consume their index.
fn parse_sources(
    topics: Option<&str>,
    topic_ids: Option<&str>,
    topic: Option<&str>,
    topic_id: Option<&str>,
) -> Vec<DqSource> {
    let non_empty = |s: &str| if s.is_empty() { None } else { Some(s.to_string()) };
    match topics {
        Some(names) => {
            let ids = topic_ids.map(split_csv).unwrap_or_default();
            split_csv(names)
                .into_iter()
                .enumerate()
                .filter(|(_, name)| !name.is_empty())
                .map(|(index, name)| DqSource {
                    index,
                    name,
                    id: ids.get(index).and_then(|s| non_empty(s)),
                })
                .collect()
        }
        None => topic
            .map(str::trim)
            .and_then(non_empty)
            .map(|name| vec![DqSource {
                index: 0,
                name,
                id: topic_id.map(str::trim).and_then(non_empty),
            }])
            .unwrap_or_default(),
    }
}

pub async fn check_all(
    config: &DataQualityConfig,
    slack_channels: &HashMap<String, String>,
    xmatters: Option<&DqXMatters>,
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

        check_pipeline(pipeline, config, slack_channels, xmatters, cooldown, firing_since, &project_id, dashboard_url).await;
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

        // dq-source-topics (plural, positional by source_index) wins; fall back to
        // dq-source-topic (singular) as source 0.
        let sources = parse_sources(
            ann("flexstream.io/dq-source-topics").as_deref(),
            ann("flexstream.io/dq-source-topic-ids").as_deref(),
            ann("flexstream.io/dq-source-topic").as_deref(),
            ann("flexstream.io/dq-source-topic-id").as_deref(),
        );

        let (xmatters, unknown_checks) = DqXMattersOptIn::parse(ann("flexstream.io/dq-xmatters").as_deref());
        if !unknown_checks.is_empty() {
            warn!(
                "DQ: pipeline={} dq-xmatters has unknown check(s) {:?} (ignored); valid: all, critical, {}",
                pipeline_name, unknown_checks, DqXMattersOptIn::KNOWN_CHECKS.join(", ")
            );
        }

        pipelines.push(DataQualityPipeline {
            name: pipeline_name,
            sources,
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
            skew_threshold_seconds:      ann("flexstream.io/dq-skew-threshold-seconds").and_then(|v| v.parse().ok()),
            cooldown_minutes:            ann("flexstream.io/dq-cooldown-minutes").and_then(|v| v.parse().ok()),
            lag_state_keys_max:          ann("flexstream.io/dq-lag-state-keys-max").and_then(|v| v.parse().ok()),
            lag_eviction_rate_per_min:   ann("flexstream.io/dq-lag-eviction-rate-per-min").and_then(|v| v.parse().ok()),
            batch_latency_p99_ms:        ann("flexstream.io/dq-batch-latency-p99-ms").and_then(|v| v.parse().ok()),
            dashboard_id:                ann("flexstream.io/dq-dashboard-id"),
            slack_channel:               ann("flexstream.io/dq-slack-channel"),
            xmatters,
        });
    }

    info!("DQ: discovered {} pipeline(s) in namespace={}", pipelines.len(), namespace);
    pipelines
}

async fn check_pipeline(
    pipeline: &DataQualityPipeline,
    config: &DataQualityConfig,
    slack_channels: &HashMap<String, String>,
    xmatters: Option<&DqXMatters>,
    cooldown: &mut HashMap<String, Instant>,
    firing_since: &mut HashMap<String, Instant>,
    project_id: &str,
    dashboard_url: Option<String>,
) {
    let cooldown_mins = pipeline.cooldown_minutes.unwrap_or(config.cooldown_minutes);
    let cooldown_dur = std::time::Duration::from_secs(cooldown_mins * 60);
    let now_utc = Utc::now().format("%Y-%m-%d %H:%M UTC").to_string();

    // Each entry: (condition_key, promql_query, severity, target)
    // target is Some when one condition key fans out to several resources (used for
    // per-target cooldown + display): the BQ / loopback table name for production
    // conditions, or the source_index (as a string) for multi-source no_consumption.
    let mut conditions: Vec<(String, String, &'static str, Option<String>)> = vec![];

    if let Some(gap) = pipeline.consumed_gap_minutes {
        conditions.extend(no_consumption_conditions(pipeline, gap));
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
        // Fan-out conditions include their target in the cooldown key so each table /
        // source tracks independently.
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
                // Per-check opt-in: this check pages only if listed in dq-xmatters and the
                // agent has DQ xMatters credentials; otherwise it is Slack-only.
                let page_xmatters = xmatters.filter(|_| pipeline.xmatters.pages(condition_key, severity));
                // xMatters goes first so the Slack message can show the paging outcome.
                // None = Slack-only check; Some(true/false) = page sent / failed.
                let xmatters_result: Option<bool> = match page_xmatters {
                    None => None,
                    Some(xm) => {
                        let (link_url, _) = alert_link(dashboard_url.as_deref(), project_id, &viz_query);
                        let payload = build_dq_xmatters_payload(
                            &xm.zone_id,
                            &pipeline.name,
                            condition_key,
                            &condition_label,
                            severity,
                            &now_utc,
                            actual_value,
                            firing_duration,
                            source_sink.as_ref(),
                            &link_url,
                            &cooldown_key,
                        );
                        match send_dq_xmatters(xm, &payload).await {
                            Ok(()) => {
                                info!("DQ xMatters alert dispatched: pipeline={} condition={}", pipeline.name, condition_key);
                                Some(true)
                            }
                            Err(e) => {
                                warn!("DQ xMatters alert failed: pipeline={} condition={} err={}", pipeline.name, condition_key, e);
                                Some(false)
                            }
                        }
                    }
                };
                let xmatters_ok = xmatters_result == Some(true);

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
                    xmatters_result,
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
                let slack_ok = match send_dq_alert(webhook, &blocks).await {
                    Ok(()) => true,
                    Err(e) => {
                        warn!("DQ Slack alert failed: pipeline={} condition={} err={}", pipeline.name, condition_key, e);
                        false
                    }
                };

                // Start cooldown if any channel delivered, so a Slack outage doesn't
                // re-page xMatters every check cycle (and vice versa).
                if slack_ok || xmatters_ok {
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

/// Builds the no_consumption condition(s) for a pipeline.
///
/// Single-source pipelines (0 or 1 declared sources) keep the pipeline-wide
/// query with no source_index filter. That keeps them compatible with
/// FlexStream images that predate the `source_index` label: filtering on a
/// missing label would match nothing, and `OR on() vector(0)` would turn
/// that into a false alert.
///
/// Multi-source pipelines get one condition per source, filtered by
/// source_index. Otherwise a dead union source is hidden by a live primary,
/// because the pipeline-wide sum stays above zero. The target is the
/// source_index as a string.
fn no_consumption_conditions(
    pipeline: &DataQualityPipeline,
    gap: u64,
) -> Vec<(String, String, &'static str, Option<String>)> {
    if pipeline.sources.len() <= 1 {
        return vec![(
            "no_consumption".to_string(),
            format!(
                "(sum(rate(flexstream_records_consumed_total{{pipeline=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
                pipeline.name, gap
            ),
            "CRITICAL",
            None,
        )];
    }
    pipeline.sources.iter().map(|src| (
        "no_consumption".to_string(),
        format!(
            "(sum(rate(flexstream_records_consumed_total{{pipeline=\"{}\",source_index=\"{}\"}}[{}m])) OR on() vector(0)) == 0",
            pipeline.name, src.index, gap
        ),
        "CRITICAL",
        Some(src.index.to_string()),
    )).collect()
}

/// Resolves a no_consumption target (source_index string) back to its source.
/// With no target (single-source pipeline), returns the first declared source.
fn consumption_source<'a>(pipeline: &'a DataQualityPipeline, target: Option<&str>) -> Option<&'a DqSource> {
    match target {
        Some(t) => pipeline.sources.iter().find(|s| s.index.to_string() == t),
        None => pipeline.sources.first(),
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
            let src = consumption_source(pipeline, bq_table)?;
            let display = match src.id.as_deref() {
                Some(id) => format!("{} ({})", src.name, id),
                None => src.name.clone(),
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
        "no_consumption" => match bq_table {
            Some(idx) => format!(
                "rate(flexstream_records_consumed_total{{pipeline=\"{}\",source_index=\"{}\"}}[5m])",
                pipeline.name, idx
            ),
            None => format!(
                "rate(flexstream_records_consumed_total{{pipeline=\"{}\"}}[5m])",
                pipeline.name
            ),
        },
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
        "no_consumption" => {
            let gap = pipeline.consumed_gap_minutes.unwrap_or(0);
            // Multi-source pipelines: name the dead source so it's clear which one stalled.
            match (bq_table, consumption_source(pipeline, bq_table)) {
                (Some(_), Some(src)) => format!(
                    "No Kafka consumption from source `{}` (source_index {}) in last {}m",
                    src.name, src.index, gap
                ),
                (Some(idx), None) => format!(
                    "No Kafka consumption from source_index {} in last {}m", idx, gap
                ),
                (None, _) => format!("No Kafka consumption in last {}m", gap),
            }
        }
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
    xmatters_result: Option<bool>,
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

    // Only shown for xMatters opted-in checks; Slack-only checks have no line.
    match xmatters_result {
        Some(true) => lines.push("*xMatters:* 📟 on-call paged".to_string()),
        Some(false) => lines.push("*xMatters:* ⚠️ page FAILED — check rca-agent logs".to_string()),
        None => {}
    }

    let (link_url, link_label) = alert_link(dashboard_url, project_id, viz_query);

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

/// Link shown on an alert: the pipeline dashboard if known, otherwise GMP Metrics
/// Explorer pre-populated with the condition's viz query.
fn alert_link(dashboard_url: Option<&str>, project_id: &str, viz_query: &str) -> (String, &'static str) {
    if let Some(url) = dashboard_url {
        return (url.to_string(), "View Pipeline Dashboard");
    }
    let page_state = format!(
        r#"{{"xyChart":{{"dataSets":[{{"timeSeriesQuery":{{"prometheusQuery":"{}"}}}}]}}}}"#,
        viz_query.replace('\\', "\\\\").replace('"', "\\\"")
    );
    (
        format!(
            "https://console.cloud.google.com/monitoring/metrics-explorer;duration=PT1H?project={}&pageState={}",
            project_id,
            urlencoding::encode(&page_state)
        ),
        "View in GMP Metrics Explorer",
    )
}

/// Flat JSON payload for the DQ xMatters HTTP trigger. Every value is a string so the
/// trigger's body-parsing script can map fields 1:1 onto `output['body.<key>']`.
#[allow(clippy::too_many_arguments)]
fn build_dq_xmatters_payload(
    zone_id: &str,
    pipeline: &str,
    condition_key: &str,
    issue: &str,
    severity: &str,
    detected_at: &str,
    actual_value: f64,
    firing_duration: Option<std::time::Duration>,
    source_sink: Option<&(&str, String)>,
    link_url: &str,
    cooldown_key: &str,
) -> serde_json::Value {
    let (source, sink) = match source_sink {
        Some((label, value)) if label.starts_with("Source") => (format!("{}: {}", label, value), String::new()),
        Some((label, value)) => (String::new(), format!("{}: {}", label, value)),
        None => (String::new(), String::new()),
    };
    json!({
        "severity": severity.to_lowercase(),
        "zone_id": zone_id,
        "pipeline": pipeline,
        "condition": condition_key,
        "issue": issue,
        "source": source,
        "sink": sink,
        "actual_value": format!("{:.4}", actual_value),
        "firing_for": firing_duration.map(format_duration).unwrap_or_default(),
        "detected_at": detected_at,
        "dashboard_url": link_url,
        // Stable per pipeline+condition+target so xMatters can dedupe repeat notifications.
        "correlation_id": format!("flexlog-dq-{}-{}", zone_id, cooldown_key),
    })
}

async fn send_dq_xmatters(xm: &DqXMatters, payload: &serde_json::Value) -> Result<(), String> {
    let resp = reqwest::Client::new()
        .post(&xm.url)
        .basic_auth(&xm.api_key, Some(&xm.secret))
        .json(payload)
        .timeout(std::time::Duration::from_secs(15))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline_with(sources: Vec<DqSource>) -> DataQualityPipeline {
        DataQualityPipeline {
            name: "p".to_string(),
            sources,
            output_tables: vec![],
            output_dataset: None,
            consumed_gap_minutes: Some(10),
            produced_gap_minutes: None,
            gcs_produced_gap_minutes: None,
            gcs_output_table: None,
            gcs_output_path: None,
            loopback_produced_gap_minutes: None,
            loopback_output_tables: vec![],
            loopback_output_topic: None,
            loopback_output_topic_id: None,
            skew_threshold_seconds: None,
            cooldown_minutes: None,
            lag_state_keys_max: None,
            lag_eviction_rate_per_min: None,
            batch_latency_p99_ms: None,
            dashboard_id: None,
            slack_channel: None,
            xmatters: DqXMattersOptIn::None,
        }
    }

    #[test]
    fn xmatters_opt_in_parse_and_pages() {
        let parse = DqXMattersOptIn::parse;

        for off in [None, Some(""), Some("false"), Some("NONE")] {
            let (o, u) = parse(off);
            assert_eq!(o, DqXMattersOptIn::None);
            assert!(u.is_empty());
            assert!(!o.pages("no_consumption", "CRITICAL"));
        }

        let (all, _) = parse(Some("all"));
        assert!(all.pages("skew_high", "WARNING"));

        let (crit, _) = parse(Some(" Critical "));
        assert!(crit.pages("no_bq_production", "CRITICAL"));
        assert!(!crit.pages("skew_high", "WARNING"));

        // Explicit list: listed checks page regardless of severity; others are Slack-only.
        let (list, unknown) = parse(Some("no_consumption, skew_high,bogus_check,"));
        assert_eq!(list, DqXMattersOptIn::Checks(vec!["no_consumption".into(), "skew_high".into()]));
        assert_eq!(unknown, vec!["bogus_check".to_string()]);
        assert!(list.pages("no_consumption", "CRITICAL"));
        assert!(list.pages("skew_high", "WARNING"));
        assert!(!list.pages("no_bq_production", "CRITICAL"));

        // Only unknown names → treated as not opted in.
        let (none, unknown) = parse(Some("typo"));
        assert_eq!(none, DqXMattersOptIn::None);
        assert_eq!(unknown, vec!["typo".to_string()]);
    }

    #[test]
    fn slack_blocks_show_xmatters_status_only_when_opted_in() {
        let text = |r| {
            build_dq_blocks("p", "issue", "CRITICAL", "t", None, None, "proj", "q", Some("https://d"), None, r)
                ["blocks"][1]["text"]["text"].as_str().unwrap().to_string()
        };
        assert!(!text(None).contains("xMatters"));
        assert!(text(Some(true)).contains("on-call paged"));
        assert!(text(Some(false)).contains("page FAILED"));
    }

    #[test]
    fn xmatters_payload_splits_source_and_sink() {
        let src_pair = ("Source (Kafka)", "smac.stats (abc)".to_string());
        let p = build_dq_xmatters_payload(
            "CN-2", "pipe", "no_consumption", "No Kafka consumption in last 10m", "CRITICAL",
            "2026-11-10 12:00 UTC", 0.0, Some(std::time::Duration::from_secs(600)),
            Some(&src_pair), "https://dash", "pipe-no_consumption",
        );
        assert_eq!(p["severity"], "critical");
        assert_eq!(p["zone_id"], "CN-2");
        assert_eq!(p["source"], "Source (Kafka): smac.stats (abc)");
        assert_eq!(p["sink"], "");
        assert_eq!(p["actual_value"], "0.0000");
        assert_eq!(p["correlation_id"], "flexlog-dq-CN-2-pipe-no_consumption");
        assert!(p.as_object().unwrap().values().all(|v| v.is_string()));

        let sink_pair = ("Sink (BQ)", "proj.ds.tbl".to_string());
        let p = build_dq_xmatters_payload(
            "CN-1", "pipe", "no_bq_production", "x", "CRITICAL", "t", 0.0, None,
            Some(&sink_pair), "u", "k",
        );
        assert_eq!(p["source"], "");
        assert_eq!(p["sink"], "Sink (BQ): proj.ds.tbl");
        assert_eq!(p["firing_for"], "");
    }

    fn src(index: usize, name: &str, id: Option<&str>) -> DqSource {
        DqSource { index, name: name.to_string(), id: id.map(str::to_string) }
    }

    #[test]
    fn parse_sources_singular_backward_compat() {
        assert_eq!(
            parse_sources(None, None, Some("smac.stats.ut"), Some("abc")),
            vec![src(0, "smac.stats.ut", Some("abc"))]
        );
        assert_eq!(parse_sources(None, None, None, Some("abc")), vec![]);
        assert_eq!(parse_sources(None, None, Some("  "), None), vec![]);
    }

    #[test]
    fn parse_sources_plural_wins_and_is_positional() {
        let got = parse_sources(
            Some("sched, dec ,"),
            Some("id0,,id2"),
            Some("ignored"),
            Some("ignored-id"),
        );
        assert_eq!(got, vec![src(0, "sched", Some("id0")), src(1, "dec", None)]);
    }

    #[test]
    fn parse_sources_empty_slot_keeps_index() {
        // Skipping a source must not shift later indices.
        let got = parse_sources(Some("a,,c"), Some("x"), None, None);
        assert_eq!(got, vec![src(0, "a", Some("x")), src(2, "c", None)]);
    }

    #[test]
    fn single_source_keeps_pipeline_wide_query() {
        for sources in [vec![], vec![src(0, "a", None)]] {
            let conds = no_consumption_conditions(&pipeline_with(sources), 10);
            assert_eq!(conds.len(), 1);
            assert!(!conds[0].1.contains("source_index"), "{}", conds[0].1);
            assert_eq!(conds[0].3, None);
        }
    }

    #[test]
    fn multi_source_fans_out_per_source_index() {
        let p = pipeline_with(vec![src(0, "sched", None), src(1, "dec", Some("id1"))]);
        let conds = no_consumption_conditions(&p, 10);
        assert_eq!(conds.len(), 2);
        assert!(conds[1].1.contains("source_index=\"1\""), "{}", conds[1].1);
        assert_eq!(conds[1].3.as_deref(), Some("1"));

        assert_eq!(
            condition_source_sink("no_consumption", &p, "", Some("1")),
            Some(("Source (Kafka)", "dec (id1)".to_string()))
        );
        assert!(condition_display("no_consumption", &p, Some("1")).contains("`dec`"));
        assert!(condition_viz_query("no_consumption", &p, Some("1")).contains("source_index=\"1\""));
    }
}
