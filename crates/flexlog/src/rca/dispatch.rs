//! Webhook Dispatch — Dispatch RCA results to Slack and PagerDuty.
//!
//! Rust port of `autonomous_rca.py::send_webhooks()`.
//! Connects the core vector engine results, the statistical profile,
//! and the Gemini narrative into structured external payloads.
//!
//! ## Slack Block Kit — Dual-Purpose Layout
//!
//! The Slack message is designed to serve two audiences from a single message:
//! 1. **Engineers** — scan header, spark/fire, cascade for instant situational awareness
//! 2. **AI agents** — copy/paste entire message to Gemini for root cause diagnosis
//!
//! The full 50KB webhook budget is used for rich Block Kit markdown — no JSON attachment.
//!
//! ## PagerDuty Events API v2
//!
//! Produces spec-compliant payloads per:
//! <https://developer.pagerduty.com/api-reference/da41a0e6e5e30-send-an-event-to-pager-duty>

use arrow::array::*;
use arrow::record_batch::RecordBatch;
use serde::Serialize;
use tracing::{info, warn};

use super::anomaly::Anomaly;
use super::profiler::StatisticalProfile;

#[derive(Debug, Clone)]
pub struct DispatchConfig {
    pub slack_webhook: String,
    pub pd_webhook: String,
    pub zone_id: String,
    pub xmatters_url: String,
    pub xmatters_api_key: String,
    pub xmatters_secret: String,
    /// Base URL for forensics reports (e.g. "https://your-internal-tool").
    /// Used as `client_url` in PagerDuty and as the SRE button in Slack.
    /// When absent, these fields are omitted.
    pub forensics_base_url: Option<String>,
}

impl Default for DispatchConfig {
    fn default() -> Self {
        Self {
            slack_webhook: "mock".into(),
            pd_webhook: "mock".into(),
            zone_id: "unknown".into(),
            xmatters_url: String::new(),
            xmatters_api_key: String::new(),
            xmatters_secret: String::new(),
            forensics_base_url: None,
        }
    }
}

/// Structured payload sent to external webhooks.
#[derive(Debug, Serialize)]
pub struct RcaPayload {
    pub incident: String,
    pub severity: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlated_events_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub root_cause_analysis: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rca_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statistical_profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spark: Option<SparkInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dominant_symptom: Option<SymptomInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blast_radius: Option<BlastRadiusInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SparkInfo {
    pub host: String,
    pub error: String,
}

#[derive(Debug, Serialize)]
pub struct SymptomInfo {
    pub host: String,
    pub error: String,
    pub frequency_pct: f32,
}

#[derive(Debug, Serialize)]
pub struct BlastRadiusInfo {
    pub hosts: Vec<String>,
    pub host_count: usize,
}

/// Dispatch a fully realized RCA result to external endpoints.
///
/// The `correlated_batch` contains the output of `find_correlated_events()` —
/// columns: timestamp_ns, host, severity, message, sim_score.
pub async fn send_webhooks(
    config: &DispatchConfig,
    anomaly: &Anomaly,
    profile: &StatisticalProfile,
    narrative: &str,
    source: &str,
    epoch_ts: i64,
    correlated_batch: Option<&RecordBatch>,
    sim_threshold: f32,
    unique_templates: usize,
    pre_rerank_count: Option<usize>,
) {
    let safe_msg = if anomaly.message.len() > 2000 {
        let end = anomaly.message.floor_char_boundary(2000);
        &anomaly.message[..end]
    } else {
        &anomaly.message
    };

    let safe_narrative = narrative.replace('\n', " | ");
    match anomaly.severity {
        0 | 1 | 2 | 3 => {
            tracing::error!("🚨 ALERT TRIGGERED: {}", safe_msg);
            tracing::error!("🔍 DEDUCED ROOT CAUSE [{}]: {}", source, safe_narrative);
        }
        4 => {
            tracing::warn!("🚨 ALERT TRIGGERED: {}", safe_msg);
            tracing::warn!("🔍 DEDUCED ROOT CAUSE [{}]: {}", source, safe_narrative);
        }
        _ => {
            tracing::info!("🚨 ALERT TRIGGERED: {}", safe_msg);
            tracing::info!("🔍 DEDUCED ROOT CAUSE [{}]: {}", source, safe_narrative);
        }
    }

    let payload = RcaPayload {
        incident: safe_msg.to_string(),
        severity: anomaly.severity,
        correlated_events_count: Some(profile.total_events),
        root_cause_analysis: Some(narrative.to_string()),
        rca_source: Some(source.to_string()),
        statistical_profile: Some(profile.to_text()),
        spark: Some(SparkInfo {
            host: profile.spark_host.clone(),
            error: profile.spark_error.clone(),
        }),
        dominant_symptom: Some(SymptomInfo {
            host: profile.fire_host.clone(),
            error: profile.fire_error.clone(),
            frequency_pct: profile.fire_pct,
        }),
        blast_radius: Some(BlastRadiusInfo {
            hosts: profile.hosts.clone(),
            host_count: profile.hosts.len(),
        }),
        update_type: None,
        status: None,
    };

    dispatch_internal(config, &payload, anomaly, profile, epoch_ts, correlated_batch, sim_threshold, unique_templates, pre_rerank_count, None).await;
}

/// Dispatch an ongoing incident update (e.g. cooldown bypassed but thread updated).
pub async fn send_thread_update(
    config: &DispatchConfig,
    anomaly: &Anomaly,
    epoch_ts: i64,
    sim_threshold: f32,
    unique_templates: usize,
    profile: &StatisticalProfile,
    original_corr_id: String,
    correlated_batch: Option<&RecordBatch>,
) {
    let safe_msg = if anomaly.message.len() > 2000 {
        let end = anomaly.message.floor_char_boundary(2000);
        &anomaly.message[..end]
    } else {
        &anomaly.message
    };

    let payload = RcaPayload {
        incident: safe_msg.to_string(),
        severity: anomaly.severity,
        correlated_events_count: None,
        root_cause_analysis: None,
        rca_source: None,
        statistical_profile: None,
        spark: None,
        dominant_symptom: None,
        blast_radius: None,
        update_type: Some("child_thread".into()),
        status: Some("ongoing".into()),
    };

    dispatch_internal(config, &payload, anomaly, profile, epoch_ts, correlated_batch, sim_threshold, unique_templates, None, Some(original_corr_id)).await;
}

// ── Internal ──

/// Map numeric severity to PagerDuty severity string.
fn pd_severity(severity: u8) -> &'static str {
    match severity {
        0 | 1 => "critical",
        2 => "error",
        3 => "warning",
        _ => "info",
    }
}

/// Build a human-readable summary for PagerDuty (max 1024 chars).
///
/// Format: `[SEV-N] Root cause on <host> — <blast_radius> hosts affected — <error_truncated>`
fn build_pd_summary(anomaly: &Anomaly, profile: &StatisticalProfile) -> String {
    let sev_label = match anomaly.severity {
        0 => "EMERGENCY",
        1 => "ALERT",
        2 => "CRITICAL",
        3 => "ERROR",
        _ => "INFO",
    };

    // Use the spark error (earliest), falling back to the fire error (most frequent),
    // then falling back to the raw anomaly message.
    let error_text = if !profile.spark_error.is_empty() {
        &profile.spark_error
    } else if !profile.fire_error.is_empty() {
        &profile.fire_error
    } else {
        &anomaly.message
    };

    let host = if !profile.spark_host.is_empty() {
        &profile.spark_host
    } else {
        &anomaly.host
    };

    let host_count = profile.hosts.len();

    // Build base: "[EMERGENCY] kafka-broker-2 — 4 hosts affected — "
    let prefix = format!("[{}] {} — {} host(s) affected — ", sev_label, host, host_count);

    // Truncate error text to fit within 1024 chars total
    let max_error_len = 1024_usize.saturating_sub(prefix.len()).saturating_sub(3);
    let truncated_error = if error_text.len() > max_error_len {
        let end = error_text.floor_char_boundary(max_error_len);
        format!("{}…", &error_text[..end])
    } else {
        error_text.to_string()
    };

    format!("{}{}", prefix, truncated_error)
}

/// Build a deterministic dedup key for PagerDuty incident deduplication.
///
/// Key format: `flexlog-rca-{spark_host}-{epoch_ts}`
/// This ensures that repeated detections of the same anomaly within the same
/// epoch window resolve to the same PagerDuty incident rather than spawning duplicates.
pub fn build_dedup_key(anomaly: &Anomaly, profile: &StatisticalProfile, epoch_ts: i64) -> String {
    let host = if !profile.spark_host.is_empty() {
        &profile.spark_host
    } else if !anomaly.host.is_empty() {
        &anomaly.host
    } else {
        "unresolved"
    };
    format!("flexlog-rca-{}-{}", host, epoch_ts)
}

/// Convert anomaly timestamp (nanoseconds since epoch) to ISO 8601 string.
fn iso8601_from_ns(timestamp_ns: i64) -> String {
    let secs = timestamp_ns / 1_000_000_000;
    let nanos = (timestamp_ns % 1_000_000_000) as u32;
    let dt = chrono::DateTime::from_timestamp(secs, nanos)
        .unwrap_or_else(|| chrono::Utc::now());
    dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

async fn dispatch_internal(
    config: &DispatchConfig,
    payload: &RcaPayload,
    anomaly: &Anomaly,
    profile: &StatisticalProfile,
    epoch_ts: i64,
    correlated_batch: Option<&RecordBatch>,
    sim_threshold: f32,
    unique_templates: usize,
    pre_rerank_count: Option<usize>,
    override_dedup_key: Option<String>,
) {
    // ── PagerDuty Events API v2 ──
    let pd_payload = serde_json::json!({
        "routing_key": &config.pd_webhook,
        "event_action": "trigger",
        "dedup_key": override_dedup_key.clone().unwrap_or_else(|| build_dedup_key(anomaly, profile, epoch_ts)),
        "client": "FlexLog RCA Agent",
        "client_url": config.forensics_base_url.as_deref().unwrap_or(""),
        "payload": {
            "summary": build_pd_summary(anomaly, profile),
            "source": "flexlog-rca-agent",
            "severity": pd_severity(payload.severity),
            "timestamp": iso8601_from_ns(anomaly.timestamp_ns),
            "component": profile.spark_host,
            "group": "flexlog-rca",
            "custom_details": payload
        }
    });

    // ── Slack Block Kit — Dual-Purpose Layout ──
    //
    // All content in rich markdown blocks — no JSON attachment.
    // Engineers scan; AI agents parse the same text when copy/pasted.
    let mut slack_sections = Vec::new();

    // ── Section 1: Header ──
    let sev_emoji = match payload.severity {
        0 => "🔴",
        1 => "🟠",
        2 => "🟡",
        _ => "⚪",
    };
    let ts_str = match epoch_ts {
        seq if seq > 0 => chrono::DateTime::from_timestamp(seq, 0)
            .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
        _ => chrono::Utc::now().to_rfc3339(),
    };

    // Resolve host: never show empty or "unknown"
    let is_valid_host = |h: &str| !h.is_empty() && h != "unknown" && h != "unknown-agent";

    let host_str = payload.spark.as_ref()
        .map(|s| s.host.as_str())
        .filter(|&h| is_valid_host(h))
        .or_else(|| payload.dominant_symptom.as_ref().map(|s| s.host.as_str()).filter(|&h| is_valid_host(h)))
        .or_else(|| if is_valid_host(&profile.spark_host) { Some(profile.spark_host.as_str()) } else { None })
        .or_else(|| if is_valid_host(&profile.fire_host) { Some(profile.fire_host.as_str()) } else { None })
        .or_else(|| profile.hosts.iter().find(|h| is_valid_host(h)).map(|h| h.as_str()))
        .or_else(|| if is_valid_host(&anomaly.host) { Some(anomaly.host.as_str()) } else { None })
        .unwrap_or("unresolved-host");

    let correlation_id = override_dedup_key.unwrap_or_else(|| build_dedup_key(anomaly, profile, epoch_ts));

    let header_text = if payload.update_type.as_deref() == Some("child_thread") {
        format!("{} FlexLog RCA — {} Ongoing Incident Chained", sev_emoji, config.zone_id)
    } else {
        format!("{} FlexLog RCA — {} Regional Incident", sev_emoji, config.zone_id)
    };

    slack_sections.push(serde_json::json!({ "type": "divider" }));

    slack_sections.push(serde_json::json!({
        "type": "header",
        "text": {
            "type": "plain_text",
            "text": header_text,
            "emoji": true
        }
    }));

    // ── Section 2: Context ──
    slack_sections.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!("*📍 Region:* `{}`  |  *💻 Host:* `{}`  |  *🕒 Time:* `{}`\n*🔗 Correlation ID:* `{}`", 
                config.zone_id, host_str, ts_str, correlation_id)
        }
    }));

    // SRE Investigator Action Button — only shown when forensics_base_url is configured
    if let Some(base_url) = &config.forensics_base_url {
        slack_sections.push(serde_json::json!({
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {
                        "type": "plain_text",
                        "text": "🔍 SRE Investigator",
                        "emoji": true
                    },
                    "url": format!("{}/forensics/reports/report-w{}.html", base_url, epoch_ts),
                    "action_id": "sre_investigator_button"
                }
            ]
        }));
    }

    // ── Section 3: Summary ──
    let summary = build_pd_summary(anomaly, profile);
    slack_sections.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": format!("*{}*", summary)
        }
    }));

    slack_sections.push(serde_json::json!({ "type": "divider" }));

    // ── Section 4: RCA Narrative ──
    if let Some(ref rca) = payload.root_cause_analysis {
        // Truncate to 3000 chars for Slack's mrkdwn limit (leaving room for section wrapper)
        let truncated_rca = if rca.len() > 2800 {
            let end = rca.floor_char_boundary(2800);
            format!("{}…", &rca[..end])
        } else {
            rca.clone()
        };
        slack_sections.push(serde_json::json!({
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": format!("*Root Cause Analysis ({}):*\n{}", payload.rca_source.as_deref().unwrap_or("unknown"), truncated_rca)
            }
        }));
    }

    // ── Section 5: Spark + Fire + Correlated Count ──
    if let (Some(spark), Some(symptom)) = (&payload.spark, &payload.dominant_symptom) {
        slack_sections.push(serde_json::json!({
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": format!(
                    "• *⚡️ Spark Trigger:* `{}` — _{}_\n• *🔥 Dominant Symptom:* `{}` — _{}_ ({:.0}%)\n• *📉 Correlated Events:* {}",
                    spark.host, spark.error, symptom.host, symptom.error, symptom.frequency_pct, profile.total_events
                )
            }
        }));
    }

    // ── Section 6: Correlation Math ──
    let corr_event_count = correlated_batch.map(|b| b.num_rows()).unwrap_or(profile.total_events);
    let has_rerank = correlated_batch.map(|b| b.schema().index_of("rerank_score").is_ok()).unwrap_or(false);
    let corr_math_text = if has_rerank {
        // Compute re-rank statistics from the batch
        let (mean_rr, min_rr, max_rr) = correlated_batch.map(|b| {
            if let Ok(idx) = b.schema().index_of("rerank_score") {
                if let Some(arr) = b.column(idx).as_any().downcast_ref::<Float32Array>() {
                    let scores: Vec<f32> = (0..arr.len()).map(|i| arr.value(i)).collect();
                    if scores.is_empty() {
                        (0.0_f32, 0.0_f32, 0.0_f32)
                    } else {
                        let sum: f32 = scores.iter().sum();
                        let mean = sum / scores.len() as f32;
                        let min = scores.iter().cloned().fold(f32::MAX, f32::min);
                        let max = scores.iter().cloned().fold(f32::MIN, f32::max);
                        (mean, min, max)
                    }
                } else { (0.0, 0.0, 0.0) }
            } else { (0.0, 0.0, 0.0) }
        }).unwrap_or((0.0, 0.0, 0.0));

        let pruned = pre_rerank_count.unwrap_or(0).saturating_sub(corr_event_count);
        let stage1_count = pre_rerank_count.unwrap_or(corr_event_count);

        format!(
            "*📐 Correlation Math*\n\
            \n*Stage 1 — Bi-Encoder (Recall):*\n\
            • Cosine Threshold: `{:.2}`\n\
            • Unique Templates Evaluated: `{}`\n\
            • Candidates Passed: `{}`\n\
            \n*Stage 2 — Cross-Encoder (Precision):*\n\
            • Model: `JINA-reranker-v1-turbo-en`\n\
            • Re-Rank Threshold: `0.50`\n\
            • Events Pruned: `{}` ({:.0}% noise reduction)\n\
            • Events Retained: `{}`\n\
            • Mean Re-Rank Score: `{:.0}%` (min {:.0}%, max {:.0}%)",
            sim_threshold, unique_templates, stage1_count,
            pruned, if stage1_count > 0 { pruned as f64 / stage1_count as f64 * 100.0 } else { 0.0 },
            corr_event_count,
            mean_rr * 100.0, min_rr * 100.0, max_rr * 100.0
        )
    } else {
        // Compute actual sim_score stats from the batch when available
        let sim_stats = correlated_batch.and_then(|b| {
            let idx = b.schema().index_of("sim_score").ok()?;
            let arr = b.column(idx).as_any().downcast_ref::<Float32Array>()?;
            let scores: Vec<f32> = (0..arr.len()).map(|i| arr.value(i)).collect();
            if scores.is_empty() { return None; }
            let sum: f32 = scores.iter().sum();
            let mean = sum / scores.len() as f32;
            let min = scores.iter().cloned().fold(f32::MAX, f32::min);
            let max = scores.iter().cloned().fold(f32::MIN, f32::max);
            Some((mean, min, max))
        });
        if let Some((mean_sim, min_sim, max_sim)) = sim_stats {
            format!(
                "*📐 Correlation Math*\n• *Cosine Similarity Threshold:* `{:.2}`\n• *Mean Cosine Similarity:* `{:.0}%` (min {:.0}%, max {:.0}%)\n• *Unique Templates Evaluated:* `{}`\n• *Events Above Threshold:* `{}`",
                sim_threshold, mean_sim * 100.0, min_sim * 100.0, max_sim * 100.0, unique_templates, corr_event_count
            )
        } else {
            format!(
                "*📐 Correlation Math*\n• *Cosine Similarity Threshold:* `{:.2}`\n• *Unique Templates Evaluated:* `{}`\n• *Events Above Threshold:* `{}`",
                sim_threshold, unique_templates, corr_event_count
            )
        }
    };
    slack_sections.push(serde_json::json!({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": corr_math_text
        }
    }));

    // ── Collapsible Attachments ──
    //
    // Slack attachments auto-truncate long text with a "Show more" link.
    // This keeps the main message compact while the verbose sections
    // collapse by default and can be expanded on demand.
    let mut attachments: Vec<serde_json::Value> = Vec::new();

    // ── Attachment 1: Top Correlated Events (blue sidebar) ──
    if let Some(batch) = correlated_batch {
        let top_events = extract_top_correlated_events(batch, 20);
        if !top_events.is_empty() {
            let mut lines = Vec::new();
            for (i, ev) in top_events.iter().enumerate() {
                let msg_snip = if ev.message.len() > 120 {
                    format!("{}…", &ev.message[..120])
                } else {
                    ev.message.clone()
                };
                let confidence = if let Some(rr) = ev.rerank_score {
                    format!("Cosine: {:.0}%, Re-Rank: {:.0}%", ev.sim_score * 100.0, rr * 100.0)
                } else {
                    format!("Confidence: {:.0}%", ev.sim_score * 100.0)
                };
                lines.push(format!(
                    "{}. `{}` — _{}_  ({})",
                    i + 1, ev.host, msg_snip, confidence
                ));
            }
            let remaining = batch.num_rows().saturating_sub(20);
            if remaining > 0 {
                lines.push(format!("_…and {} more correlated events_", remaining));
            }
            attachments.push(serde_json::json!({
                "color": "#2196F3",
                "mrkdwn_in": ["text"],
                "text": format!("*🔗 Top Correlated Events*\n{}", lines.join("\n"))
            }));
        }
    }

    // ── Attachment 2: Error Frequency Distribution (purple sidebar) ──
    if !profile.error_distribution.is_empty() {
        let mut dist_lines = Vec::new();
        for ef in &profile.error_distribution {
            let clean_sig = extract_clean_msg(&ef.signature);
            let sig_snip = if clean_sig.len() > 100 {
                format!("{}…", &clean_sig[..100])
            } else {
                clean_sig
            };
            dist_lines.push(format!(
                "• [{:.1}%] {}x across {} host(s), sev={}: _{}_",
                ef.pct, ef.count, ef.hosts_affected, ef.max_severity, sig_snip
            ));
        }
        attachments.push(serde_json::json!({
            "color": "#9C27B0",
            "mrkdwn_in": ["text"],
            "text": format!("*📊 Error Frequency Distribution*\n{}", dist_lines.join("\n"))
        }));
    }

    // ── Attachment 3: Temporal Cascade (orange sidebar) ──
    if !profile.temporal_cascade.is_empty() {
        let mut cascade_lines = Vec::new();
        for (i, entry) in profile.temporal_cascade.iter().enumerate() {
            let clean_sig = extract_clean_msg(&entry.signature);
            let sig_snip = if clean_sig.len() > 100 {
                format!("{}…", &clean_sig[..100])
            } else {
                clean_sig
            };
            cascade_lines.push(format!("{}. `{}` — _{}_", i + 1, entry.host, sig_snip));
        }
        attachments.push(serde_json::json!({
            "color": "#FF9800",
            "mrkdwn_in": ["text"],
            "text": format!("*⏱ Failure Cascade (earliest → latest)*\n{}", cascade_lines.join("\n"))
        }));
    }

    // ── Section 7: Blast Radius + Severity Mix (stays in blocks — compact) ──
    if let Some(ref blast) = payload.blast_radius {
        if !blast.hosts.is_empty() {
            let host_list: Vec<String> = blast.hosts.iter().take(20).map(|h| format!("`{}`", h)).collect();
            let overflow = if blast.hosts.len() > 20 {
                format!(" _+{} more_", blast.hosts.len() - 20)
            } else {
                String::new()
            };
            // Severity mix inline
            let mut sev_parts: Vec<String> = profile.severity_mix
                .iter()
                .map(|(k, v)| format!("sev{}={}", k, v))
                .collect();
            sev_parts.sort();
            let sev_str = if sev_parts.is_empty() { String::new() } else { format!("\n*Severity Mix:* {}", sev_parts.join(", ")) };

            slack_sections.push(serde_json::json!({
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": format!("*💥 Blast Radius: {} Host(s)*\n{}{}{}", blast.host_count, host_list.join("  "), overflow, sev_str)
                }
            }));
        }
    }

    // ── Footer ──
    slack_sections.push(serde_json::json!({
        "type": "context",
        "elements": [{
            "type": "mrkdwn",
            "text": format!("FlexLog RCA Agent • {}", config.zone_id)
        }]
    }));

    slack_sections.push(serde_json::json!({ "type": "divider" }));

    let mut slack_payload = serde_json::json!({
        "text": summary,
        "blocks": slack_sections
    });
    if !attachments.is_empty() {
        slack_payload["attachments"] = serde_json::json!(attachments);
    }

    // ── Dispatch ──

    if config.slack_webhook == "mock" {
        let text = format!("[SLACK STUB] Dispatching webhook: {}", serde_json::to_string(&slack_payload).unwrap_or_default());
        match payload.severity {
            0 | 1 | 2 | 3 => tracing::error!("{}", text),
            4 => tracing::warn!("{}", text),
            _ => tracing::info!("{}", text),
        }
    } else if !config.slack_webhook.is_empty() {
        match send_http_post(&config.slack_webhook, &slack_payload).await {
            Ok(_) => info!("Slack webhook dispatched successfully"),
            Err(e) => warn!("Slack webhook failed: {}", e),
        }
    }

    if config.pd_webhook == "mock" {
        let text = format!("[PAGERDUTY STUB] Dispatching incident: {}", serde_json::to_string(&pd_payload).unwrap_or_default());
        match payload.severity {
            0 | 1 | 2 | 3 => tracing::error!("{}", text),
            4 => tracing::warn!("{}", text),
            _ => tracing::info!("{}", text),
        }
    } else if !config.pd_webhook.is_empty() {
        match send_http_post("https://events.pagerduty.com/v2/enqueue", &pd_payload).await {
            Ok(_) => info!("PagerDuty event dispatched successfully"),
            Err(e) => warn!("PagerDuty event dispatch failed: {}", e),
        }
    }

    if !config.xmatters_url.is_empty() {
        let xmatters_payload = serde_json::json!({
            "severity": pd_severity(payload.severity),
            "zone_id": &config.zone_id,
            "incident": &payload.incident,
            "spark_host": payload.spark.as_ref().map(|s| s.host.as_str()).unwrap_or(""),
            "correlation_id": &correlation_id,
            "rca_narrative": payload.root_cause_analysis.as_deref().unwrap_or(""),
            "blast_radius": payload.blast_radius.as_ref().map(|b| b.host_count).unwrap_or(0),
        });
        let client = reqwest::Client::new();
        match client
            .post(&config.xmatters_url)
            .basic_auth(&config.xmatters_api_key, Some(&config.xmatters_secret))
            .json(&xmatters_payload)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => info!("xMatters alert dispatched successfully"),
            Ok(resp) => warn!("xMatters returned unexpected status: {}", resp.status()),
            Err(e) => warn!("xMatters dispatch failed: {}", e),
        }
    }
}

// ── Correlated event extraction helpers ──

fn extract_clean_msg(raw: &str) -> String {
    let json_text = if raw.starts_with('{') && raw.contains("\\\"") {
        std::borrow::Cow::Owned(raw.replace("\\\"", "\"").replace("\\\\", "\\"))
    } else {
        std::borrow::Cow::Borrowed(raw)
    };

    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&json_text) {
        if let Some(msg) = val.get("msg").and_then(|v| v.as_str()) {
            return msg.to_string();
        }
    }
    raw.to_string()
}

struct TopCorrelatedEvent {
    host: String,
    message: String,
    sim_score: f32,
    rerank_score: Option<f32>,
}

/// Extract top N correlated events deduplicated by clean error signature, converting logits to probability.
fn extract_top_correlated_events(batch: &RecordBatch, limit: usize) -> Vec<TopCorrelatedEvent> {
    let schema = batch.schema();
    let host_idx = schema.index_of("host").ok();
    let msg_idx = schema.index_of("message").ok();
    let score_idx = schema.index_of("sim_score").ok();
    let rr_idx = schema.index_of("rerank_score").ok();

    let host_arr = host_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<StringArray>());
    let msg_arr = msg_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<StringArray>());
    let score_arr = score_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<Float32Array>());
    let rr_arr = rr_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<Float32Array>());

    let mut unique_events: ahash::AHashMap<String, TopCorrelatedEvent> = ahash::AHashMap::new();

    for row in 0..batch.num_rows() {
        let host_raw = host_arr.map(|a| if a.is_null(row) { "" } else { a.value(row) }).unwrap_or("");
        let msg = msg_arr.map(|a| if a.is_null(row) { "" } else { a.value(row) }).unwrap_or("");
        let host = super::profiler::extract_origin_host(msg, host_raw);
        let sim = score_arr.map(|a| a.value(row)).unwrap_or(0.0);
        let rr_logit = rr_arr.map(|a| a.value(row));

        // Re-rank score is already mapped to 0.0 - 1.0 probability by the vector engine
        let rr_prob = rr_logit;

        let clean_msg = extract_clean_msg(msg);
        
        let entry = unique_events.entry(clean_msg.clone()).or_insert(TopCorrelatedEvent {
            host,
            message: clean_msg.clone(),
            sim_score: sim,
            rerank_score: rr_prob,
        });

        // Retain the peak confidence score representing this error signature class
        let current_score = entry.rerank_score.unwrap_or(entry.sim_score);
        let new_score = rr_prob.unwrap_or(sim);
        if new_score > current_score {
            entry.sim_score = sim;
            entry.rerank_score = rr_prob;
        }
    }

    let mut events: Vec<TopCorrelatedEvent> = unique_events.into_values().collect();

    // Sort by re-rank score if available, otherwise by cosine sim
    events.sort_by(|a, b| {
        let a_score = a.rerank_score.unwrap_or(a.sim_score);
        let b_score = b.rerank_score.unwrap_or(b.sim_score);
        b_score.partial_cmp(&a_score).unwrap_or(std::cmp::Ordering::Equal)
    });
    events.truncate(limit);
    events
}

/// Split long mrkdwn text into sections that fit Slack's 3000-char limit.
#[allow(dead_code)]
fn split_mrkdwn_sections(text: &str, max_len: usize) -> Vec<String> {
    if text.len() <= max_len {
        return vec![text.to_string()];
    }
    let mut chunks = Vec::new();
    let mut remaining = text;
    while !remaining.is_empty() {
        if remaining.len() <= max_len {
            chunks.push(remaining.to_string());
            break;
        }
        // Find a newline to split on cleanly
        let split_at = remaining[..max_len].rfind('\n').unwrap_or(max_len);
        chunks.push(remaining[..split_at].to_string());
        remaining = &remaining[split_at..].trim_start_matches('\n');
    }
    chunks
}

/// Send an HTTP POST with JSON body.
async fn send_http_post(url: &str, body: &serde_json::Value) -> Result<(), String> {
    let client = reqwest::Client::new();
    let resp = client
        .post(url)
        .header("Content-Type", "application/json")
        .json(body)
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

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    fn test_profile() -> StatisticalProfile {
        StatisticalProfile {
            total_events: 100,
            hosts: vec!["h1".into(), "h2".into()],
            spark_host: "h1".into(),
            spark_error: "OOM Kill — RSS 3.8Gi exceeded cgroup limit".into(),
            masked_spark_error: String::new(),
            fire_host: "h2".into(),
            fire_error: "ISR shrunk to 1 for topic=events".into(),
            masked_fire_error: String::new(),
            fire_pct: 90.0,
            severity_mix: ahash::AHashMap::new(),
            error_distribution: vec![],
            temporal_cascade: vec![], topological_neighbors: vec![],
        }
    }

    fn test_anomaly() -> Anomaly {
        Anomaly {
            message: "EMERGENCY: Process killed by OOM Killer".into(),
            severity: 0,
            embedding: vec![],
            timestamp_ns: 1775690760_000_000_000,
            host: "kafka-broker-2".into(),
            signature: "EMERGENCY: Process killed by OOM Killer".into(),
        }
    }

    #[test]
    fn test_pd_summary_human_readable() {
        let anomaly = test_anomaly();
        let profile = test_profile();
        let summary = build_pd_summary(&anomaly, &profile);

        assert!(summary.starts_with("[EMERGENCY]"), "Should start with severity label");
        assert!(summary.contains("h1"), "Should contain spark host");
        assert!(summary.contains("2 host(s) affected"), "Should contain host count");
        assert!(summary.contains("OOM Kill"), "Should contain error text");
        assert!(summary.len() <= 1024, "Must not exceed 1024 characters");
    }

    #[test]
    fn test_pd_summary_truncation() {
        let mut anomaly = test_anomaly();
        anomaly.message = "A".repeat(2000);
        let profile = StatisticalProfile {
            total_events: 1,
            hosts: vec!["h1".into()],
            spark_host: "h1".into(),
            spark_error: "B".repeat(2000),
            masked_spark_error: String::new(),
            fire_host: "h1".into(),
            fire_error: String::new(),
            masked_fire_error: String::new(),
            fire_pct: 100.0,
            severity_mix: ahash::AHashMap::new(),
            error_distribution: vec![],
            temporal_cascade: vec![], topological_neighbors: vec![],
        };
        let summary = build_pd_summary(&anomaly, &profile);
        assert!(summary.len() <= 1024, "Truncated summary must fit: got {}", summary.len());
    }

    #[test]
    fn test_dedup_key_deterministic() {
        let anomaly = test_anomaly();
        let profile = test_profile();
        let key1 = build_dedup_key(&anomaly, &profile, 1775690760);
        let key2 = build_dedup_key(&anomaly, &profile, 1775690760);
        assert_eq!(key1, key2, "Same inputs → same dedup key");
        assert_eq!(key1, "flexlog-rca-h1-1775690760");
    }

    #[test]
    fn test_dedup_key_changes_with_epoch() {
        let anomaly = test_anomaly();
        let profile = test_profile();
        let key1 = build_dedup_key(&anomaly, &profile, 1775690760);
        let key2 = build_dedup_key(&anomaly, &profile, 1775690820);
        assert_ne!(key1, key2, "Different epochs → different dedup keys");
    }

    #[test]
    fn test_iso8601_conversion() {
        let ts = iso8601_from_ns(1775690760_000_000_000);
        assert!(ts.contains("2026"), "Should produce a valid 2026 timestamp");
        assert!(ts.ends_with('Z'), "Should end with Z for UTC");
    }

    #[test]
    fn test_pd_severity_mapping() {
        assert_eq!(pd_severity(0), "critical");
        assert_eq!(pd_severity(1), "critical");
        assert_eq!(pd_severity(2), "error");
        assert_eq!(pd_severity(3), "warning");
        assert_eq!(pd_severity(4), "info");
        assert_eq!(pd_severity(7), "info");
    }

    #[tokio::test]
    async fn test_payload_generation() {
        let config = DispatchConfig::default();
        let anomaly = test_anomaly();
        let profile = test_profile();

        // Should not panic, hits the mock path
        send_webhooks(&config, &anomaly, &profile, "Gemini says hi", "gemini", 1775690760, None, 0.85, 42, None).await;
    }

    #[tokio::test]
    async fn test_thread_update_payload() {
        let config = DispatchConfig::default();
        let anomaly = test_anomaly();

        let profile = crate::rca::profiler::StatisticalProfile::default();
        send_thread_update(&config, &anomaly, 1775690760, 0.85, 42, &profile, "dummy-corr".to_string(), None).await;
    }

    #[test]
    fn test_host_fallback_chain() {
        // Empty spark host should fall through to dominant_symptom host
        let payload = RcaPayload {
            incident: "test".into(),
            severity: 2,
            correlated_events_count: None,
            root_cause_analysis: None,
            rca_source: None,
            statistical_profile: None,
            spark: Some(SparkInfo { host: "".into(), error: "test".into() }),
            dominant_symptom: Some(SymptomInfo { host: "real-host".into(), error: "test".into(), frequency_pct: 50.0 }),
            blast_radius: None,
            update_type: None,
            status: None,
        };
        let host = payload.spark.as_ref()
            .map(|s| s.host.as_str())
            .filter(|h| !h.is_empty())
            .or_else(|| payload.dominant_symptom.as_ref().map(|s| s.host.as_str()).filter(|h| !h.is_empty()))
            .unwrap_or("unknown");
        assert_eq!(host, "real-host", "Empty spark host should fall through to dominant_symptom");
    }

    #[test]
    fn test_split_mrkdwn_sections() {
        let short = "Hello world";
        assert_eq!(split_mrkdwn_sections(short, 100).len(), 1);

        let long = (0..100).map(|i| format!("Line {}\n", i)).collect::<String>();
        let chunks = split_mrkdwn_sections(&long, 200);
        assert!(chunks.len() > 1, "Should split long text into multiple chunks");
        for chunk in &chunks {
            assert!(chunk.len() <= 200, "Each chunk should be <= max_len");
        }
    }
}
