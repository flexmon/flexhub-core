//! Webhook Dispatch Stage — Hive-Mind Correlator Phase 3
//!
//! Terminal sink for synthesized global fault clusters. Performs dual-channel
//! dispatch with severity-gated escalation:
//!
//!   - **Slack**: always fires, Block Kit message with narrative + topology
//!   - **PagerDuty**: fires only when `zone_count ≥ 2 AND total_hosts ≥ min_hosts_for_pagerduty`
//!
//! Configuration (env vars, resolved at runtime):
//!   SLACK_WEBHOOK_URL           — Slack incoming webhook URL
//!   PAGERDUTY_ROUTING_KEY       — PagerDuty Events API v2 routing key
//!
//! Hardened:
//!   - Global dedup key per cluster (prevents duplicate P1s across overlapping windows)
//!   - Non-blocking: Slack failure does NOT prevent PagerDuty dispatch
//!   - Always passes the batch downstream (non-destructive terminal stage)

use anyhow::Result;
use arrow::array::*;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use reqwest::Client;
use std::sync::Arc;
use std::time::Instant;
use tracing::{error, info, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

pub struct WebhookDispatchStage {
    /// Minimum hosts affected across cluster to escalate to PagerDuty
    pub min_hosts_for_pagerduty: i64,
    /// Cooldown window in seconds
    pub cooldown_seconds: u64,
    /// Cache: cluster_id -> Instant
    cache: Arc<DashMap<u32, Instant>>,
    /// Reusable HTTP client — avoids TLS/connection pool rebuild per batch (W-4 fix).
    client: Client,
}

impl Default for WebhookDispatchStage {
    fn default() -> Self { 
        Self { 
            min_hosts_for_pagerduty: 5,
            cooldown_seconds: 1800,
            cache: Arc::new(DashMap::new()),
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("reqwest::Client must build"),
        } 
    }
}

impl WebhookDispatchStage {
    pub fn new() -> Self {
        Self::default()
    }

    fn evict_stale_cache(&self) {
        let now = Instant::now();
        self.cache.retain(|_, ts| now.duration_since(*ts).as_secs() < self.cooldown_seconds);
    }
}

struct WebhookColumns<'a> {
    rca_narrative: Option<&'a StringArray>,
    zones_affected: Option<&'a StringArray>,
    zone_count: Option<&'a UInt32Array>,
    temporal_spark_zone: Option<&'a StringArray>,
    temporal_spark_epoch: Option<&'a Int64Array>,
    spark_error: Option<&'a StringArray>,
    dominant_zone: Option<&'a StringArray>,
    dominant_error: Option<&'a StringArray>,
    total_hosts_affected: Option<&'a Int64Array>,
    max_blast_radius: Option<&'a Int64Array>,
    avg_confidence: Option<&'a Float32Array>,
    min_confidence: Option<&'a Float32Array>,
    cluster_id: Option<&'a UInt32Array>,
    parent_cluster_id: Option<&'a UInt32Array>,
    recurrence_count: Option<&'a UInt32Array>,
    propagation_json: Option<&'a StringArray>,
    zone_errors_json: Option<&'a StringArray>,
    severity_json: Option<&'a StringArray>,
    zone_incident_counts_json: Option<&'a StringArray>,
}

impl<'a> WebhookColumns<'a> {
    fn new(batch: &'a RecordBatch) -> Self {
        let schema = batch.schema();
        let get_str = |name: &str| schema.index_of(name).ok().and_then(|i| batch.column(i).as_any().downcast_ref::<StringArray>());
        let get_i64 = |name: &str| schema.index_of(name).ok().and_then(|i| batch.column(i).as_any().downcast_ref::<Int64Array>());
        let get_u32 = |name: &str| schema.index_of(name).ok().and_then(|i| batch.column(i).as_any().downcast_ref::<UInt32Array>());
        let get_f32 = |name: &str| schema.index_of(name).ok().and_then(|i| batch.column(i).as_any().downcast_ref::<Float32Array>());

        Self {
            rca_narrative: get_str("rca_narrative"),
            zones_affected: get_str("zones_affected"),
            zone_count: get_u32("zone_count"),
            temporal_spark_zone: get_str("temporal_spark_zone"),
            temporal_spark_epoch: get_i64("temporal_spark_epoch"),
            spark_error: get_str("spark_error"),
            dominant_zone: get_str("dominant_zone"),
            dominant_error: get_str("dominant_error"),
            total_hosts_affected: get_i64("total_hosts_affected"),
            max_blast_radius: get_i64("max_blast_radius"),
            avg_confidence: get_f32("avg_confidence"),
            min_confidence: get_f32("min_confidence"),
            cluster_id: get_u32("cluster_id"),
            parent_cluster_id: get_u32("parent_cluster_id"),
            recurrence_count: get_u32("recurrence_count"),
            propagation_json: get_str("propagation_json"),
            zone_errors_json: get_str("zone_errors_json"),
            severity_json: get_str("severity_json"),
            zone_incident_counts_json: get_str("zone_incident_counts_json"),
        }
    }

    fn str_val(&self, row: usize, arr: Option<&'a StringArray>) -> &'a str {
        arr.map(|a| if a.is_null(row) { "" } else { a.value(row) }).unwrap_or("")
    }

    fn i64_val(&self, row: usize, arr: Option<&'a Int64Array>) -> i64 {
        arr.map(|a| if a.is_null(row) { 0 } else { a.value(row) }).unwrap_or(0)
    }

    fn u32_val(&self, row: usize, arr: Option<&'a UInt32Array>) -> u32 {
        arr.map(|a| if a.is_null(row) { 0 } else { a.value(row) }).unwrap_or(0)
    }

    fn f32_val(&self, row: usize, arr: Option<&'a Float32Array>) -> f32 {
        arr.map(|a| if a.is_null(row) { 0.0 } else { a.value(row) }).unwrap_or(0.0)
    }
}

// ─── Slack Block Kit payload ───

fn slack_payload(cols: &WebhookColumns, row: usize) -> serde_json::Value {
    let narrative         = cols.str_val(row, cols.rca_narrative);
    let zones_affected    = cols.str_val(row, cols.zones_affected);
    let zone_count        = cols.u32_val(row, cols.zone_count);
    let spark_zone        = cols.str_val(row, cols.temporal_spark_zone);
    let spark_epoch       = cols.i64_val(row, cols.temporal_spark_epoch);
    let spark_error       = cols.str_val(row, cols.spark_error);
    let dominant_zone     = cols.str_val(row, cols.dominant_zone);
    let dominant_error    = cols.str_val(row, cols.dominant_error);
    let total_hosts       = cols.i64_val(row, cols.total_hosts_affected);
    let max_blast         = cols.i64_val(row, cols.max_blast_radius);
    let avg_conf          = cols.f32_val(row, cols.avg_confidence);
    let min_conf          = cols.f32_val(row, cols.min_confidence);
    let cluster_id        = cols.u32_val(row, cols.cluster_id);
    let prop_json_str     = cols.str_val(row, cols.propagation_json);
    let zone_errors_str   = cols.str_val(row, cols.zone_errors_json);
    let severity_str      = cols.str_val(row, cols.severity_json);
    let zone_counts_str   = cols.str_val(row, cols.zone_incident_counts_json);

    let ts_str = chrono::DateTime::from_timestamp(spark_epoch, 0)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| format!("epoch:{}", spark_epoch));

    let dedup_key = format!("hivemind-{:08x}", cluster_id);

    let summary = format!(
        "[P1 GLOBAL] {} zone(s) — {} host(s) affected — {}",
        zone_count, total_hosts,
        if spark_error.len() > 100 { &spark_error[..100] } else { spark_error }
    );

    // ── Block Kit Sections (compact, always visible) ──
    let mut blocks = Vec::new();

    // Section 1: Header
    blocks.push(serde_json::json!({ "type": "divider" }));

    blocks.push(serde_json::json!({
        "type": "header",
        "text": {
            "type": "plain_text",
            "text": format!("🌐 Hive-Mind — Global Incident: {} Zone(s) Affected", zone_count),
            "emoji": true
        }
    }));

    // Section 2: Context
    blocks.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!(
                "*📍 Zones:* `{}`  |  *🕒 Spark Time:* `{}`\n*🔗 Cluster ID:* `{:08x}`  |  *🔗 Dedup Key:* `{}`",
                zones_affected, ts_str, cluster_id, dedup_key
            )
        }
    }));

    // Section 3: Summary
    blocks.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!("*{}*", summary)
        }
    }));

    blocks.push(serde_json::json!({ "type": "divider" }));

    // Section 4: RCA Narrative
    if !narrative.is_empty() {
        let truncated = if narrative.len() > 2800 {
            format!("{}…", &narrative[..2800])
        } else {
            narrative.to_string()
        };
        blocks.push(serde_json::json!({
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": format!("*Root Cause Analysis (gemini-2.5-flash):*\n{}", truncated)
            }
        }));
    }

    // Section 5: Spark / Dominant Impact
    blocks.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!(
                "• *⚡️ Temporal Spark:* `{}` — _{}_\n• *🔥 Dominant Impact:* `{}` — _{}_ ({} host(s))\n• *📉 Total Hosts Affected:* {}",
                spark_zone, spark_error, dominant_zone, dominant_error, max_blast, total_hosts
            )
        }
    }));

    // Section 6: Cross-Zone Correlation Math
    blocks.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!(
                "*📐 Cross-Zone Correlation Math*\n• *Algorithm:* O(N²) pairwise cosine + Union-Find clustering\n• *Avg Confidence:* `{:.0}%`  |  *Min Confidence:* `{:.0}%`\n• *Cluster ID:* `{:08x}`",
                avg_conf * 100.0, min_conf * 100.0, cluster_id
            )
        }
    }));

    // Section 7: Blast Radius (compact, stays in blocks)
    // Parse zone incident counts for per-zone host counts
    let mut zone_host_parts = Vec::new();
    if let Ok(counts) = serde_json::from_str::<serde_json::Value>(zone_counts_str) {
        if let Some(obj) = counts.as_object() {
            for (zone, count) in obj {
                zone_host_parts.push(format!("`{}`: {} incident(s)", zone, count));
            }
            zone_host_parts.sort();
        }
    }
    let zone_host_str = if zone_host_parts.is_empty() {
        String::new()
    } else {
        format!("\n{}", zone_host_parts.join("  |  "))
    };

    // Parse severity distribution
    let mut sev_parts = Vec::new();
    if let Ok(sev_map) = serde_json::from_str::<serde_json::Value>(severity_str) {
        if let Some(obj) = sev_map.as_object() {
            let mut entries: Vec<_> = obj.iter().collect();
            entries.sort_by_key(|(k, _)| k.to_string());
            for (k, v) in entries {
                sev_parts.push(format!("{}={}", k, v));
            }
        }
    }
    let sev_str = if sev_parts.is_empty() { String::new() } else { format!("\n*Severity Mix:* {}", sev_parts.join(", ")) };

    blocks.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!("*💥 Blast Radius: {} Host(s) across {} Zone(s)*{}{}", total_hosts, zone_count, zone_host_str, sev_str)
        }
    }));

    // Footer
    blocks.push(serde_json::json!({
        "type": "context",
        "elements": [{
            "type": "mrkdwn",
            "text": "FlexStream Hive-Mind Correlator • #incidents-global"
        }]
    }));

    blocks.push(serde_json::json!({ "type": "divider" }));

    // ── Collapsible Attachments ──
    let mut attachments: Vec<serde_json::Value> = Vec::new();

    // Attachment 1: Per-Zone Propagation Timeline (blue sidebar)
    if let Ok(prop_arr) = serde_json::from_str::<Vec<serde_json::Value>>(prop_json_str) {
        if !prop_arr.is_empty() {
            let mut timeline_lines = Vec::new();
            for (i, p) in prop_arr.iter().enumerate() {
                let zone = p.get("zone").and_then(|z| z.as_str()).unwrap_or("unknown");
                let first_seen = p.get("first_seen").and_then(|f| f.as_str())
                    .or_else(|| p.get("epoch").and_then(|e| e.as_i64()).map(|_| {
                        // Can't return &str from i64, format inline
                        ""
                    }))
                    .unwrap_or("");
                let epoch_val = p.get("epoch").and_then(|e| e.as_i64()).unwrap_or(0);
                let epoch_str = if !first_seen.is_empty() {
                    first_seen.to_string()
                } else {
                    chrono::DateTime::from_timestamp(epoch_val, 0)
                        .map(|dt| dt.format("%H:%M:%SZ").to_string())
                        .unwrap_or_else(|| format!("{}", epoch_val))
                };

                let incidents = p.get("incidents").and_then(|v| v.as_i64()).unwrap_or(0);
                let blast = p.get("blast_radius").and_then(|v| v.as_i64()).unwrap_or(0);

                let mut line = format!("{}. `{}` @ {} — {} incident(s), {} host(s)", i + 1, zone, epoch_str, incidents, blast);

                // Correlation IDs
                if let Some(c_ids) = p.get("correlation_ids").and_then(|v| v.as_array()) {
                    let ids: Vec<&str> = c_ids.iter().filter_map(|v| v.as_str()).take(3).collect();
                    if !ids.is_empty() {
                        line.push_str(&format!("\n   ├ 🔗 {}", ids.iter().map(|id| format!("`{}`", id)).collect::<Vec<_>>().join(", ")));
                    }
                }

                // Per-zone RCA narrative snippet
                if let Some(narrs) = p.get("rca_narratives").and_then(|v| v.as_array()) {
                    if let Some(first_narr) = narrs.first().and_then(|v| v.as_str()) {
                        let snip = if first_narr.len() > 150 { format!("{}…", &first_narr[..150]) } else { first_narr.to_string() };
                        line.push_str(&format!("\n   └ _{}_", snip));
                    }
                }

                timeline_lines.push(line);
            }
            attachments.push(serde_json::json!({
                "color": "#2196F3",
                "mrkdwn_in": ["text"],
                "text": format!("*🌐 Zone Propagation Timeline*\n{}", timeline_lines.join("\n"))
            }));
        }
    }

    // Attachment 2: Per-Zone Top Errors (purple sidebar)
    if let Ok(zone_errors) = serde_json::from_str::<serde_json::Value>(zone_errors_str) {
        if let Some(obj) = zone_errors.as_object() {
            let mut error_lines = Vec::new();
            let mut zones: Vec<_> = obj.keys().collect();
            zones.sort();
            for zone in zones {
                if let Some(errors) = obj.get(zone).and_then(|v| v.as_array()) {
                    let error_strs: Vec<String> = errors.iter()
                        .filter_map(|e| {
                            let sig = e.get("signature").or_else(|| e.get("error")).and_then(|s| s.as_str()).unwrap_or("unknown");
                            let count = e.get("count").and_then(|c| c.as_i64()).unwrap_or(0);
                            let snip = if sig.len() > 80 { format!("{}…", &sig[..80]) } else { sig.to_string() };
                            Some(format!("_{}_  ({}x)", snip, count))
                        })
                        .take(3)
                        .collect();
                    if !error_strs.is_empty() {
                        error_lines.push(format!("• *{}:* {}", zone, error_strs.join(", ")));
                    }
                }
            }
            if !error_lines.is_empty() {
                attachments.push(serde_json::json!({
                    "color": "#9C27B0",
                    "mrkdwn_in": ["text"],
                    "text": format!("*🔥 Top Errors by Zone*\n{}", error_lines.join("\n"))
                }));
            }
        }
    }

    let mut payload = serde_json::json!({
        "text": summary,
        "blocks": blocks
    });
    if !attachments.is_empty() {
        payload["attachments"] = serde_json::json!(attachments);
    }
    payload
}

// ─── PagerDuty Events API v2 payload ───

fn pagerduty_payload(
    routing_key: &str,
    cols: &WebhookColumns,
    row: usize,
) -> serde_json::Value {
    let cluster_id        = cols.u32_val(row, cols.cluster_id);
    let zones_affected    = cols.str_val(row, cols.zones_affected);
    let zone_count        = cols.u32_val(row, cols.zone_count);
    let spark_zone        = cols.str_val(row, cols.temporal_spark_zone);
    let spark_epoch       = cols.i64_val(row, cols.temporal_spark_epoch);
    let spark_error       = cols.str_val(row, cols.spark_error);
    let dominant_zone     = cols.str_val(row, cols.dominant_zone);
    let dominant_error    = cols.str_val(row, cols.dominant_error);
    let total_hosts       = cols.i64_val(row, cols.total_hosts_affected);
    let max_blast         = cols.i64_val(row, cols.max_blast_radius);
    let avg_conf          = cols.f32_val(row, cols.avg_confidence);
    let narrative         = cols.str_val(row, cols.rca_narrative);

    let ts_str = chrono::DateTime::from_timestamp(spark_epoch, 0)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());

    let summary = format!(
        "[P1 GLOBAL] {} zone(s) — {}",
        zone_count,
        if spark_error.len() > 80 { &spark_error[..80] } else { spark_error }
    );

    // Dedup key: stable per cluster across overlapping windows
    let dedup_key = format!("hivemind-{:08x}", cluster_id);

    serde_json::json!({
        "routing_key": routing_key,
        "event_action": "trigger",
        "dedup_key": dedup_key,
        "payload": {
            "summary": summary,
            "severity": "critical",
            "source": "flexstream-hive-mind-correlator",
            "timestamp": ts_str,
            "custom_details": {
                "cluster_id": format!("{:08x}", cluster_id),
                "zones_affected": zones_affected,
                "zone_count": zone_count,
                "temporal_spark": {
                    "zone": spark_zone,
                    "epoch_unix_s": spark_epoch,
                    "error": spark_error
                },
                "dominant_impact": {
                    "zone": dominant_zone,
                    "blast_radius_hosts": max_blast,
                    "error": dominant_error
                },
                "total_hosts_affected": total_hosts,
                "avg_confidence": format!("{:.2}", avg_conf),
                "rca_narrative": narrative
            }
        }
    })
}

// ─── HTTP dispatch helpers ───

async fn post_slack(client: &Client, url: &str, payload: &serde_json::Value) {
    match client.post(url).json(payload).send().await {
        Ok(resp) => {
            if resp.status().is_success() {
                info!("Slack dispatch: OK");
            } else {
                warn!(status = %resp.status(), "Slack dispatch: non-success status");
            }
        }
        Err(e) => error!(error = %e, "Slack dispatch: request failed"),
    }
}

async fn post_pagerduty(client: &Client, payload: &serde_json::Value) {
    const PD_URL: &str = "https://events.pagerduty.com/v2/enqueue";
    match client.post(PD_URL).json(payload).send().await {
        Ok(resp) => {
            if resp.status().is_success() {
                info!("PagerDuty dispatch: OK (Events API v2)");
            } else {
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                warn!(status = %status, body = %body, "PagerDuty dispatch: non-success");
            }
        }
        Err(e) => error!(error = %e, "PagerDuty dispatch: request failed"),
    }
}

#[async_trait]
impl Stage for WebhookDispatchStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        if batch.num_rows() == 0 {
            return Ok(vec![input]);
        }

        let slack_url = std::env::var("SLACK_WEBHOOK_URL").ok();
        let pd_key    = std::env::var("PAGERDUTY_ROUTING_KEY").ok();

        self.evict_stale_cache();

        let client = &self.client;

        let cols = WebhookColumns::new(batch);

        for row in 0..batch.num_rows() {
            let zone_count   = cols.u32_val(row, cols.zone_count);
            let total_hosts  = cols.i64_val(row, cols.total_hosts_affected);
            let cluster_id   = cols.u32_val(row, cols.cluster_id);
            // Use parent_cluster_id for cooldown (stable across ongoing evaluations).
            // Falls back to cluster_id if parent_cluster_id column is absent (backward compat).
            let cooldown_key = cols.parent_cluster_id
                .map(|a| if a.is_null(row) { cluster_id } else { a.value(row) })
                .unwrap_or(cluster_id);
            let recurrence   = cols.u32_val(row, cols.recurrence_count);

            if let Some(ts) = self.cache.get(&cooldown_key) {
                let age = Instant::now().duration_since(*ts).as_secs();
                info!(
                    parent_cluster_id = format!("{:08x}", cooldown_key),
                    recurrence,
                    age_secs = age,
                    "WebhookDispatch: incident is in cooldown, skipping dispatch"
                );
                continue;
            }

            self.cache.insert(cooldown_key, Instant::now());

            info!(
                cluster_id = format!("{:08x}", cluster_id),
                zone_count,
                total_hosts,
                "WebhookDispatch: dispatching cluster"
            );

            // ── Slack ──
            let s_payload = slack_payload(&cols, row);
            if let Some(ref url) = slack_url {
                post_slack(&client, url, &s_payload).await;
            } else {
                info!(
                    "[SLACK STUB] Dispatching webhook: {}",
                    serde_json::to_string(&s_payload).unwrap_or_default()
                );
            }

            // ── PagerDuty: severity-gated ──
            let pd_eligible = zone_count >= 2 && total_hosts >= self.min_hosts_for_pagerduty;
            if pd_eligible {
                let routing_key = pd_key.as_deref().unwrap_or("mock_routing_key_pending_configuration");
                let p_payload = pagerduty_payload(routing_key, &cols, row);
                if pd_key.is_some() {
                    post_pagerduty(&client, &p_payload).await;
                } else {
                    info!(
                        "[PAGERDUTY STUB] Dispatching incident: {}",
                        serde_json::to_string(&p_payload).unwrap_or_default()
                    );
                }
            } else {
                info!(
                    "PagerDuty threshold not met: zone_count={} total_hosts={} (requires zones≥2, hosts≥{})",
                    zone_count, total_hosts, self.min_hosts_for_pagerduty
                );
            }
        }

        // Pass-through: downstream MFB sink receives the full cluster batch
        Ok(vec![input])
    }

    fn name(&self) -> &str {
        "webhook_dispatch"
    }

    fn evict_state(&self, _flushed_epoch: i64) {
        // Delegate to the existing cache eviction logic which removes entries
        // older than cooldown_seconds. This ensures cleanup happens on epoch
        // advance even if no new batches arrive for an extended period.
        let before = self.cache.len();
        self.evict_stale_cache();
        let evicted = before.saturating_sub(self.cache.len());
        if evicted > 0 {
            tracing::debug!(evicted, remaining = self.cache.len(), "webhook_dispatch: evicted stale cache entries");
        }
    }
}
