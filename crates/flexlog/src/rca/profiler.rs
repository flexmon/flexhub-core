//! Statistical Profile Builder — Pre-digest correlation results.
//!
//! Rust port of `autonomous_rca.py::build_statistical_profile()`.
//!
//! Takes a correlation RecordBatch (output of `find_correlated_events`)
//! and produces a structured statistical profile: error frequency
//! distributions, temporal cascade, severity mix, blast radius.

use arrow::array::*;
use arrow::record_batch::RecordBatch;
use std::collections::HashSet;
use std::rc::Rc;
use ahash::AHashMap;
use tracing::debug;
use regex::Regex;

use super::correlation;

/// Strip JSON Envelopes to enable structural deduplication and clean UI displays
pub fn clean_json_envelope(raw: &str) -> String {
    let json_text = if raw.starts_with('{') && raw.contains("\\\"") {
        std::borrow::Cow::Owned(raw.replace("\\\"", "\"").replace("\\\\", "\\"))
    } else {
        std::borrow::Cow::Borrowed(raw)
    };

    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&json_text) {
        if let Some(msg) = val.get("msg").or_else(|| val.get("message")).and_then(|v| v.as_str()) {
            return msg.to_string();
        }
    }
    raw.to_string()
}

/// Structured statistical profile of a correlated event window.
#[derive(Debug, Clone)]
#[derive(Default)]
pub struct StatisticalProfile {
    /// Total number of correlated events
    pub total_events: usize,
    /// Unique hosts in the blast radius
    pub hosts: Vec<String>,
    /// The spark: host reporting the earliest error
    pub spark_host: String,
    /// The spark: error signature of the earliest error
    pub spark_error: String,
    pub masked_spark_error: String,
    /// The fire: host with the highest event frequency (volume dominant)
    pub fire_host: String,
    /// The fire: error signature of the most frequent pattern
    pub fire_error: String,
    pub masked_fire_error: String,
    /// The fire: percentage of events attributed to the dominant pattern
    pub fire_pct: f32,
    /// Severity distribution: severity → count
    pub severity_mix: AHashMap<u8, usize>,
    /// Top error signatures with frequency counts
    pub error_distribution: Vec<ErrorFrequency>,
    /// Temporal cascade: earliest-first ordered error appearance
    pub temporal_cascade: Vec<CascadeEntry>,
    /// Topological neighbors for deterministic graph linkage
    pub topological_neighbors: Vec<String>,
}

/// Error frequency entry for the distribution table.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ErrorFrequency {
    pub signature: String,
    #[serde(skip, default)]
    pub masked_signature: String,
    pub count: usize,
    pub hosts_affected: usize,
    pub hosts: Vec<String>,
    pub max_severity: u8,
    pub pct: f32,
}

/// Temporal cascade entry (when each error signature first appeared).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CascadeEntry {
    pub host: String,
    pub signature: String,
    #[serde(skip, default)]
    pub masked_signature: String,
    pub first_seen_ns: i64,
    /// Syslog severity of this error (0=emergency … 7=debug). Lower = more severe.
    /// Used as a tiebreaker when two events share the same receiver timestamp,
    /// ensuring the causative fault (e.g., PM BOOST_VBULK_FAULT sev-3) sorts
    /// before a consequential event (e.g., shelf_mgr HW_FAILURE sev-4+).
    pub max_severity: u8,
}

impl StatisticalProfile {
    /// Format as a human-readable string for LLM consumption (matches Python output).
    pub fn to_text(&self) -> String {
        let mut sections = vec![
            format!(
                "Correlation Window: {} events across {} hosts",
                self.total_events,
                self.hosts.len()
            ),
            format!(
                "Hosts: {}{}",
                self.hosts.iter().take(8).cloned().collect::<Vec<_>>().join(", "),
                if self.hosts.len() > 8 { "..." } else { "" }
            ),
        ];

        // Severity mix
        let mut sev_parts: Vec<String> = self
            .severity_mix
            .iter()
            .map(|(k, v)| format!("sev{}={}", k, v))
            .collect();
        sev_parts.sort();
        sections.push(format!("Severity Mix: {}", sev_parts.join(", ")));

        // Error frequency distribution
        sections.push(String::new());
        sections.push("Error Frequency Distribution:".into());
        for ef in self.error_distribution.iter().take(5) {
            let per_host = if ef.hosts_affected > 0 { ef.count as f32 / ef.hosts_affected as f32 } else { 0.0 };
            sections.push(format!(
                "  [{:5.1}%] {:>3}x ({:.1} per host) across {} host(s), sev={}: {}",
                ef.pct, ef.count, per_host, ef.hosts_affected, ef.max_severity, ef.masked_signature
            ));
        }

        // Temporal cascade
        sections.push(String::new());
        sections.push("Temporal Cascade (earliest → latest):".into());
        let mut seen_sigs = std::collections::HashSet::new();
        let mut cascade_count = 0;
        for entry in self.temporal_cascade.iter() {
            if seen_sigs.insert(&entry.masked_signature) {
                cascade_count += 1;
                sections.push(format!("  {}. [{}] {}", cascade_count, entry.host, entry.masked_signature));
                if cascade_count >= 10 {
                    break;
                }
            }
        }

        sections.join("\n")
    }
}

/// Build a statistical profile from correlated events.
///
/// Input: RecordBatch with columns: timestamp_ns, host, severity, message, sim_score
/// (output of `find_correlated_events`)
pub fn build_statistical_profile(
    batch: &RecordBatch,
    masker: Option<&crate::parser::masking::MaskingEngine>,
    topo: Option<&AHashMap<String, crate::rca::topology::TopologyNode>>
) -> StatisticalProfile {
    let n = batch.num_rows();
    if n == 0 {
        return StatisticalProfile {
            total_events: 0,
            hosts: vec![],
            spark_host: String::new(),
            spark_error: String::new(),
            masked_spark_error: String::new(),
            fire_host: String::new(),
            fire_error: String::new(),
            masked_fire_error: String::new(),
            fire_pct: 0.0,
            severity_mix: AHashMap::new(),
            error_distribution: vec![],
            temporal_cascade: vec![],
            topological_neighbors: vec![],
        };
    }

    let schema = batch.schema();

    // Extract columns
    let ts_col = schema
        .index_of("timestamp_ns")
        .ok()
        .map(|i| batch.column(i));
    let host_col = schema.index_of("host").ok().map(|i| batch.column(i));
    let sev_col = schema
        .index_of("severity")
        .ok()
        .map(|i| batch.column(i));
    let msg_col = schema.index_of("message").ok().map(|i| batch.column(i));
    let sig_col = schema.index_of("signature").ok().map(|i| batch.column(i));
    let mask_col = schema.index_of("mask_args").ok().map(|i| batch.column(i));

    // ── Collect per-row data ──
    let mut rows: Vec<RowData> = Vec::with_capacity(n);

    let ts_arr = ts_col.and_then(|c| c.as_any().downcast_ref::<Int64Array>());
    let sev_arr = sev_col.and_then(|c| c.as_any().downcast_ref::<UInt8Array>());

    let host_ext = host_col.map(|c| correlation::StringExtractor::new(c.as_ref())).unwrap_or(correlation::StringExtractor::None);
    let msg_ext = msg_col.map(|c| correlation::StringExtractor::new(c.as_ref())).unwrap_or(correlation::StringExtractor::None);
    let sig_ext = sig_col.map(|c| correlation::StringExtractor::new(c.as_ref())).unwrap_or(correlation::StringExtractor::None);
    let mask_ext = mask_col.map(|c| correlation::StringExtractor::new(c.as_ref())).unwrap_or(correlation::StringExtractor::None);

    for row in 0..n {
        let ts = ts_arr.map(|a| a.value(row)).unwrap_or(0);

        let host = host_ext.extract(row).unwrap_or_default();

        let sev = sev_arr.map(|a| a.value(row)).unwrap_or(7);

        let message = msg_ext.extract(row).unwrap_or_default();

        let origin_host = extract_origin_host(message, host);
        let cleaned_message = clean_json_envelope(message);
        
        // Skip self-events and agent logs to prevent correlation pollution
        if super::anomaly::is_self_event(&cleaned_message) || origin_host.starts_with("flexlog-rca-agent") || origin_host.starts_with("flexlog-agent") {
            continue;
        }
        
        // Zero-copy signature resolution: Native column > Log Message Fallback
        let sig_raw = sig_ext.extract(row).unwrap_or(message);
        let error_sig_unmasked = clean_json_envelope(sig_raw);
        let error_sig_masked = if let Some(m) = masker {
            m.mask(&error_sig_unmasked).0.into_owned()
        } else {
            error_sig_unmasked.clone()
        };
        
        // Phase 1: Strip syslog RFC5424 envelope + inner device timestamps
        // Phase 2: Extract semantic body from FortiGate logfmt entries
        let error_sig = strip_and_extract(&error_sig_masked);
        
        let mask_args_json = mask_ext.extract(row).unwrap_or_default();
        let example_sig = if !mask_args_json.is_empty() && mask_args_json != "[]" {
            crate::parser::masking::reconstruct_masked_string(&error_sig, mask_args_json)
        } else {
            error_sig.clone()
        };

        // R-3 Performance Fix: wrap in Rc<str> once, then share via
        // cheap ref-count bumps instead of cloning full String data.
        let host_rc: Rc<str> = Rc::from(origin_host.as_str());
        let sig_rc: Rc<str> = Rc::from(error_sig.as_str());

        rows.push(RowData {
            timestamp_ns: ts,
            host: host_rc,
            severity: sev,
            error_sig: sig_rc,
            example_sig,
        });
    }

    // ── Unique hosts ──
    let host_set: Vec<String> = {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut hosts = Vec::new();
        for r in &rows {
            if seen.insert(&r.host) {
                hosts.push(r.host.to_string());
            }
        }
        hosts.sort();
        hosts
    };

    // ── Severity mix ──
    let mut severity_mix: AHashMap<u8, usize> = AHashMap::new();
    for r in &rows {
        *severity_mix.entry(r.severity).or_insert(0) += 1;
    }

    // ── Error frequency distribution (top 5) ──
    let mut sig_stats: AHashMap<(Rc<str>, Option<Rc<str>>), SigAccum> = AHashMap::new();
    for r in &rows {
        let region: Option<Rc<str>> = if let Some(t) = topo {
            t.get(r.host.as_ref()).and_then(|node| node.region.as_ref().map(|s| Rc::from(s.as_str())))
        } else {
            None
        };
        let key = (Rc::clone(&r.error_sig), region);
        let entry = sig_stats.entry(key).or_insert_with(|| SigAccum {
            count: 0,
            hosts: HashSet::new(),
            max_severity: 7,
            example_sig: r.example_sig.clone(),
            min_timestamp_ns: r.timestamp_ns,
        });
        entry.count += 1;
        entry.hosts.insert(Rc::clone(&r.host));
        entry.max_severity = entry.max_severity.min(r.severity);
        // Pin example_sig to the earliest-timestamp occurrence so the dominant
        // error pattern always displays the first instance, not a random one.
        if r.timestamp_ns < entry.min_timestamp_ns {
            entry.min_timestamp_ns = r.timestamp_ns;
            entry.example_sig = r.example_sig.clone();
        }
    }

    let mut error_dist: Vec<ErrorFrequency> = sig_stats
        .iter()
        .map(|((masked_sig_rc, _), acc)| {
            let mut hosts: Vec<String> = acc.hosts.iter().map(|h| h.to_string()).collect();
            hosts.sort();
            ErrorFrequency {
                signature: acc.example_sig.clone(),
                masked_signature: masked_sig_rc.to_string(),
                count: acc.count,
                hosts_affected: acc.hosts.len(),
                hosts,
                max_severity: acc.max_severity,
                pct: (acc.count as f32 / n as f32) * 100.0,
            }
        })
        .collect();
    error_dist.sort_by(|a, b| b.count.cmp(&a.count));
    // Truncate removed so the full distribution is available for LLM clustering

    // ── Temporal cascade (earliest first, tracked per host+signature) ──
    // Value: (min_timestamp_ns, severity_at_min_ts) — severity tiebreaks equal timestamps.
    let mut first_seen: AHashMap<(Rc<str>, Rc<str>), (i64, u8)> = AHashMap::new();
    for r in &rows {
        let key = (Rc::clone(&r.host), Rc::clone(&r.error_sig));
        let entry = first_seen
            .entry(key)
            .or_insert((r.timestamp_ns, r.severity));
        if r.timestamp_ns < entry.0 {
            entry.0 = r.timestamp_ns;
            entry.1 = r.severity;
        } else if r.timestamp_ns == entry.0 && r.severity < entry.1 {
            // Same receiver timestamp: keep the most severe (lowest sev number)
            entry.1 = r.severity;
        }
    }
    let mut cascade: Vec<CascadeEntry> = first_seen
        .into_iter()
        .map(|((host, sig), (ts, sev))| {
            // example_sig is already pinned to the earliest occurrence via SigAccum
            let example_sig = sig_stats
                .iter()
                .find(|((s, _), _)| s == &sig)
                .map(|(_, acc)| acc.example_sig.clone())
                .unwrap_or_else(|| sig.to_string());
            CascadeEntry {
                host: host.to_string(),
                signature: example_sig,
                masked_signature: sig.to_string(),
                first_seen_ns: ts,
                max_severity: sev,
            }
        })
        .collect();
    // Sort by (timestamp, severity): equal receiver timestamps break ties by severity
    // so the causative fault (PM BOOST_VBULK_FAULT sev-3) precedes downstream
    // consequences (shelf_mgr HW_FAILURE sev-4+) within the same shard.
    cascade.sort_by(|a, b| {
        a.first_seen_ns
            .cmp(&b.first_seen_ns)
            .then(a.max_severity.cmp(&b.max_severity))
    });

    // ── Cascade floor: anchor to dominant error's first appearance ──
    // Events that predate the dominant fault's first timestamp are predecessor
    // symptoms (e.g., interface flaps caused by a power fault before IOS-XR
    // formally declares the fault via envmon). Purging them ensures the cascade
    // starts at the true root cause onset, not the earliest received syslog.
    let cascade_floor_ns: i64 = error_dist
        .first()
        .and_then(|dominant| {
            cascade
                .iter()
                .find(|e| e.signature == dominant.signature)
                .map(|e| e.first_seen_ns)
        })
        .unwrap_or(0);
    if cascade_floor_ns > 0 {
        cascade.retain(|e| e.first_seen_ns >= cascade_floor_ns);
    }
    // Full post-floor cascade is available for the dashboard

    // ── Spark and Fire ──
    let spark_host = cascade.first().map(|e| e.host.clone()).unwrap_or_default();
    let spark_error = cascade
        .first()
        .map(|e| e.signature.clone())
        .unwrap_or_default();
    let masked_spark_error = cascade
        .first()
        .map(|e| e.masked_signature.clone())
        .unwrap_or_default();

    let fire_host = error_dist
        .first()
        .and_then(|ef| {
            // Find the host most associated with the dominant error.
            // ef.signature is already the example_sig, so we must find the matching error_sig
            let dominant_error_sig = rows.iter().find(|r| r.example_sig == ef.signature).map(|r| &r.error_sig);
            
            if let Some(target_sig) = dominant_error_sig {
                let mut host_counts: AHashMap<&str, usize> = AHashMap::new();
                for r in &rows {
                    if &r.error_sig == target_sig {
                        *host_counts.entry(&r.host).or_insert(0) += 1;
                    }
                }
                host_counts
                    .into_iter()
                    .max_by_key(|&(_, c)| c)
                    .map(|(h, _)| h.to_string())
            } else {
                None
            }
        })
        .unwrap_or_default();

    let fire_error = error_dist
        .first()
        .map(|ef| ef.signature.clone())
        .unwrap_or_default();
    let masked_fire_error = error_dist
        .first()
        .map(|ef| ef.masked_signature.clone())
        .unwrap_or_default();
    let fire_pct = error_dist.first().map(|ef| ef.pct).unwrap_or(0.0);

    debug!(
        total = n,
        hosts = host_set.len(),
        spark = %spark_host,
        fire = %fire_host,
        "Statistical profile built"
    );

    StatisticalProfile {
        total_events: n,
        hosts: host_set,
        spark_host,
        spark_error,
        masked_spark_error,
        fire_host,
        fire_error,
        masked_fire_error,
        fire_pct,
        severity_mix,
        error_distribution: error_dist,
        temporal_cascade: cascade,
        topological_neighbors: vec![],
    }
}

// ─── Internal Types ──

struct RowData {
    timestamp_ns: i64,
    host: Rc<str>,
    severity: u8,
    error_sig: Rc<str>,
    example_sig: String,
}

struct SigAccum {
    count: usize,
    hosts: HashSet<Rc<str>>,
    max_severity: u8,
    /// The hydrated (unmasked) example of this signature.
    /// Pinned to the EARLIEST-TIMESTAMP occurrence so the displayed
    /// dominant error pattern always shows the first, not an arbitrary instance.
    example_sig: String,
    /// Timestamp of the example_sig row — used to update example_sig when
    /// an earlier occurrence of the same masked signature is encountered.
    min_timestamp_ns: i64,
}

// ─── Host Extraction Helpers (ported from Python) ──

lazy_static::lazy_static! {
    static ref RE_JSON_HOST: Regex = Regex::new(r#""host"\s*:\s*"([^"]+)""#).unwrap();
    static ref RE_LOGFMT_HOST: Regex = Regex::new(r"\bhost=([\w.:-]+)").unwrap();
    static ref RE_PLAINTEXT_HOST: Regex = Regex::new(
        r"\[(?:EMERGENCY|ALERT|CRITICAL|ERROR|WARNING|INFO|DEBUG)\]\s+([\w.:-]+)\s+[\w.:-]+:"
    ).unwrap();

    // ─── Syslog Envelope Stripping (Phase 1) ──────────────────────────────
    //
    // RFC5424 syslog header: <PRI>VERSION TIMESTAMP HOST APP PROCID MSGID SD
    // After masking: <<NUM>><NUM> <TIMESTAMP> <host-tokens> <process> ... - - -
    static ref RE_SYSLOG_ENVELOPE: Regex = Regex::new(
        r"^<+\w+>+<?\w+>?\s+\S+\s+\S+\s+\S+\s+.*?-\s+-\s+(?:-\s+)?"
    ).unwrap();

    // Cisco IOS-XR inner timestamp:  LC/0/2/CPU0:Apr 27 17:00:00.289 UTC:
    // Also matches standalone slot prefix with inner timestamp.
    static ref RE_INNER_TIMESTAMP: Regex = Regex::new(
        r"(?:LC/)?(?:<NUM>/<NUM>/)?(?:<ID>(?:/<ID>)?:?\s*)?(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+<NUM>\s+<NUM>:<NUM>:<NUM>(?:\.<NUM>)?\s+UTC:\s*"
    ).unwrap();

    // Standalone slot prefix (no timestamp):  <NUM>/<ID>/<ID>:
    static ref RE_SLOT_PREFIX: Regex = Regex::new(
        r"^<NUM>/<ID>/<ID>:\s*"
    ).unwrap();

    // SMAC logs have custom unmasked dates like: Fri May  1 12:37:49 2026 SMAC:
    static ref RE_SMAC_ENVELOPE: Regex = Regex::new(
        r"^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)\s+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+\d+\s+\d{2}:\d{2}:\d{2}\s+\d{4}\s+SMAC:\s*"
    ).unwrap();

    // ─── FortiGate Semantic Extraction (Phase 2) ──────────────────────────
    //
    // Detects FortiGate logfmt format: contains devname="..."
    static ref RE_FORTIGATE_DETECT: Regex = Regex::new(
        r#"(?:^|\s)devname="#
    ).unwrap();

    // Extracts key RCA-relevant fields from FortiGate logfmt
    static ref RE_FORTIGATE_FIELD: Regex = Regex::new(
        r#"((?:logdesc|reason|action|status|msg|level|subtype)="[^"]*")"#
    ).unwrap();
}

/// Strip the syslog RFC5424 transport envelope from a masked signature,
/// leaving only the device-level semantic body that Gemini needs for clustering.
///
/// Removes:
/// 1. RFC5424 header: `<<NUM>><NUM> <TIMESTAMP> <host> <process> - - -`
/// 2. Cisco IOS-XR inner timestamp: `LC/<slot>/<bay>/<CPU>:Mon DD HH:MM:SS.fff UTC:`
/// 3. Standalone slot prefix: `<NUM>/<ID>/<ID>:`
pub fn strip_syslog_envelope(sig: &str) -> &str {
    let mut s = sig;
    if let Some(m) = RE_SYSLOG_ENVELOPE.find(s) {
        s = &s[m.end()..];
    }
    if let Some(m) = RE_INNER_TIMESTAMP.find(s) {
        s = &s[m.end()..];
    }
    if let Some(m) = RE_SLOT_PREFIX.find(s) {
        s = &s[m.end()..];
    }
    if let Some(m) = RE_SMAC_ENVELOPE.find(s) {
        s = &s[m.end()..];
    }
    s.trim()
}

/// Extract only the RCA-relevant key-value pairs from FortiGate logfmt entries.
///
/// FortiGate logs are dense key=value format with 20+ fields, but Gemini only needs
/// the semantic fields: `logdesc`, `reason`, `action`, `status`, `msg`, `level`, `subtype`.
///
/// Returns `None` if the signature is not a FortiGate log (passthrough).
pub fn extract_fortigate_semantic(body: &str) -> Option<String> {
    if !RE_FORTIGATE_DETECT.is_match(body) {
        return None;
    }

    let fields: Vec<String> = RE_FORTIGATE_FIELD
        .captures_iter(body)
        .map(|cap| cap[1].to_string())
        .collect();

    if fields.is_empty() {
        return None;
    }

    Some(format!("[FortiGate] {}", fields.join(", ")))
}

/// Combined pipeline: strip syslog envelope, then extract FortiGate semantics if applicable.
/// This is the single integration point called from `build_statistical_profile()`.
pub fn strip_and_extract(masked_sig: &str) -> String {
    let stripped = strip_syslog_envelope(masked_sig);
    extract_fortigate_semantic(stripped)
        .unwrap_or_else(|| stripped.to_string())
}

/// Extract the true originating host from inside a log message.
///
/// FlexLog DaemonSet agents flatten all events to their own pod name.
/// The real source host is embedded in the message body.
pub fn extract_origin_host<'a>(msg: &str, fallback: &str) -> String {
    let mut extracted = None;
    if let Some(cap) = RE_JSON_HOST.captures(msg) {
        extracted = Some(cap[1].to_string());
    } else if let Some(cap) = RE_LOGFMT_HOST.captures(msg) {
        extracted = Some(cap[1].to_string());
    } else if let Some(cap) = RE_PLAINTEXT_HOST.captures(msg) {
        extracted = Some(cap[1].to_string());
    }

    if let Some(h) = extracted {
        // If the extracted string contains a masking token, it means the regex 
        // matched the masked body instead of the real hostname. Fallback to the host column.
        if h.contains("<NUM>") || h.contains("<UUID>") || h.contains("<IP>") {
            return fallback.to_string();
        }
        return h;
    }
    
    fallback.to_string()
}


// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    /// Build a correlated-events batch (output of find_correlated_events).
    fn make_correlated_batch(
        timestamps: Vec<i64>,
        hosts: Vec<&str>,
        severities: Vec<u8>,
        messages: Vec<&str>,
        sim_scores: Vec<f32>,
    ) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, true),
            Field::new("host", DataType::Utf8, true),
            Field::new("severity", DataType::UInt8, true),
            Field::new("message", DataType::Utf8, true),
            Field::new("sim_score", DataType::Float32, false),
        ]);

        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int64Array::from(timestamps)),
                Arc::new(StringArray::from(hosts)),
                Arc::new(UInt8Array::from(severities)),
                Arc::new(StringArray::from(messages)),
                Arc::new(Float32Array::from(sim_scores)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_single_host_single_error() {
        let batch = make_correlated_batch(
            vec![1000, 2000, 3000],
            vec!["host-a", "host-a", "host-a"],
            vec![3, 3, 3],
            vec!["OOM error", "OOM error", "OOM error"],
            vec![0.9, 0.88, 0.85],
        );

        let profile = build_statistical_profile(&batch, None, None);
        assert_eq!(profile.total_events, 3);
        assert_eq!(profile.hosts.len(), 1);
        assert!((profile.fire_pct - 100.0).abs() < 0.1, "Single error = 100%");
    }

    #[test]
    fn test_multiple_hosts_blast_radius() {
        let batch = make_correlated_batch(
            vec![1000, 2000, 3000, 4000],
            vec!["host-a", "host-b", "host-c", "host-d"],
            vec![3, 3, 3, 3],
            vec!["timeout", "timeout", "timeout", "timeout"],
            vec![0.9, 0.88, 0.85, 0.83],
        );

        let profile = build_statistical_profile(&batch, None, None);
        assert_eq!(profile.hosts.len(), 4, "Blast radius = 4 hosts");
    }

    #[test]
    fn test_temporal_cascade_ordered() {
        // "dominant fault" appears on two hosts (count=2) — it's the fire error.
        // "predecessor noise" at ts=1000 predates the dominant fault's first appearance
        // at ts=2000 and should be purged by the cascade floor logic.
        let batch = make_correlated_batch(
            vec![1000, 2000, 3000],
            vec!["host-a", "host-b", "host-c"],
            vec![3, 3, 3],
            vec!["predecessor noise", "dominant fault", "dominant fault"],
            vec![0.90, 0.95, 0.92],
        );

        let profile = build_statistical_profile(&batch, None, None);
        assert_eq!(
            profile.temporal_cascade[0].first_seen_ns, 2000,
            "Cascade floor should be anchored to dominant error's first appearance"
        );
        assert_eq!(profile.temporal_cascade.len(), 2, "Pre-floor entry should be purged");
    }

    #[test]
    fn test_severity_mix_correct() {
        let batch = make_correlated_batch(
            vec![1000, 2000, 3000],
            vec!["host-a", "host-b", "host-c"],
            vec![2, 3, 3],
            vec!["critical", "error1", "error2"],
            vec![0.9, 0.88, 0.85],
        );

        let profile = build_statistical_profile(&batch, None, None);
        assert_eq!(profile.severity_mix[&2], 1);
        assert_eq!(profile.severity_mix[&3], 2);
    }

    #[test]
    fn test_spark_is_first_reporter_of_dominant_error() {
        // "host-early" has a rare early noise event at ts=1000.
        // "dominant fault" appears 3× — first on "host-mid" at ts=3000.
        // New semantics: spark_host = first host to report the dominant error (host-mid),
        // not the host with the globally earliest received log (host-early).
        // The ts=1000 noise entry should be purged from the cascade.
        let batch = make_correlated_batch(
            vec![1000,        3000,            4000,            5000,            6000],
            vec!["host-early", "host-mid",      "host-mid",      "host-mid",      "host-late"],
            vec![3,            3,               3,               3,               3],
            vec!["rare noise", "dominant fault", "dominant fault", "dominant fault", "downstream"],
            vec![0.95,         0.90,            0.88,            0.85,            0.80],
        );

        let profile = build_statistical_profile(&batch, None, None);
        // Dominant error = "dominant fault" (count=3), first seen on host-mid at ts=3000
        assert_eq!(profile.spark_host, "host-mid",
            "spark_host should be first reporter of dominant error, not earliest syslog");
        assert_eq!(profile.temporal_cascade[0].first_seen_ns, 3000,
            "Cascade floor should be the dominant error's first timestamp");
        assert!(
            !profile.temporal_cascade.iter().any(|e| e.first_seen_ns == 1000),
            "Pre-spark rare noise at ts=1000 should be purged from cascade"
        );
    }

    #[test]
    fn test_fire_is_most_frequent() {
        let batch = make_correlated_batch(
            vec![1000, 2000, 3000, 4000, 5000],
            vec!["host-a", "host-a", "host-a", "host-b", "host-c"],
            vec![3, 3, 3, 2, 3],
            vec!["timeout", "timeout", "timeout", "OOM", "disk full"],
            vec![0.9, 0.88, 0.85, 0.92, 0.80],
        );

        let profile = build_statistical_profile(&batch, None, None);
        assert_eq!(profile.fire_error, "timeout");
        assert!((profile.fire_pct - 60.0).abs() < 0.1, "3/5 = 60%");
    }

    #[test]
    fn test_empty_batch_safe() {
        let batch = make_correlated_batch(vec![], vec![], vec![], vec![], vec![]);
        let profile = build_statistical_profile(&batch, None, None);
        assert_eq!(profile.total_events, 0);
        assert!(profile.hosts.is_empty());
        assert!(profile.spark_host.is_empty());
    }

    // ─── Host extraction tests ──

    #[test]
    fn test_extract_host_json() {
        let msg = r#"{"host": "kafka-broker-2", "level": "error"}"#;
        assert_eq!(extract_origin_host(msg, "fallback"), "kafka-broker-2");
    }

    #[test]
    fn test_extract_host_logfmt() {
        let msg = "host=ingress-0 svc=nginx err=timeout";
        assert_eq!(extract_origin_host(msg, "fallback"), "ingress-0");
    }

    #[test]
    fn test_extract_host_fallback() {
        let msg = "some random log message";
        assert_eq!(extract_origin_host(msg, "pod-abc"), "pod-abc");
    }

    // ─── Error signature tests ──

    #[test]
    fn test_error_sig_strips_go_prefix() {
        let msg = "I0405 21:11:51.486839  1 server.go:199] Connection refused";
        let sig = crate::parser::extract_signature_edge(msg);
        assert_eq!(sig, "Connection refused");
    }

    #[test]
    fn test_error_sig_strips_plaintext_prefix() {
        let msg = "[EMERGENCY] kafka-broker-2 kafka: EMERGENCY: Process killed by OOM Killer";
        let sig = crate::parser::extract_signature_edge(msg);
        assert_eq!(sig, "EMERGENCY: Process killed by OOM Killer");
    }

    #[test]
    fn test_error_sig_truncates_long() {
        let long_msg = "A".repeat(3000);
        let sig = crate::parser::extract_signature_edge(&long_msg);
        assert!(sig.len() <= 2048 + 3); // 2048 + "…"
    }

    // ─── Phase 1: Syslog Envelope Stripping Tests ──

    #[test]
    fn test_strip_cisco_iosxr_interface_flap() {
        let sig = "<<NUM>><NUM> <TIMESTAMP> <ID>.<ID>.gi-nw.example.com <NUM> - - -  LC/<NUM>/<NUM>/<ID>:Apr <NUM> <NUM>:<NUM>:<NUM>.<NUM> UTC: ifmgr[<NUM>]: %PKT_INFRA-<ID> : Interface <INTERFACE>, changed state to Down";
        assert_eq!(
            strip_syslog_envelope(sig),
            "ifmgr[<NUM>]: %PKT_INFRA-<ID> : Interface <INTERFACE>, changed state to Down"
        );
    }

    #[test]
    fn test_strip_a10_acos() {
        let sig = "<<NUM>><NUM> <TIMESTAMP> <ID>.<ID>.prod <ID> - - -  [ACOS]<<NUM>> partition-id<<NUM>> <RES_SUB> LSN: UDP user-quota exceeded on pool POOL_A .";
        assert_eq!(
            strip_syslog_envelope(sig),
            "[ACOS]<<NUM>> partition-id<<NUM>> <RES_SUB> LSN: UDP user-quota exceeded on pool POOL_A ."
        );
    }

    #[test]
    fn test_strip_shelf_mgr_with_inner_ts() {
        let sig = "<<NUM>><NUM> <TIMESTAMP> <ID>.<ID>.gi-nw.example.com <NUM> - - -  <NUM>/<ID>/<ID>:Apr <NUM> <NUM>:<NUM>:<NUM>.<NUM> UTC: shelf_mgr[<NUM>]: %INFRA-SHELF_MGR-<NUM>-HW_FAILURE_EVENT : HW failure event";
        assert_eq!(
            strip_syslog_envelope(sig),
            "shelf_mgr[<NUM>]: %INFRA-SHELF_MGR-<NUM>-HW_FAILURE_EVENT : HW failure event"
        );
    }

    #[test]
    fn test_strip_optics_alarm() {
        let sig = "<<NUM>><NUM> <TIMESTAMP> <ID>.<ID>.gi-nw.example.com <NUM> - - -  LC/<NUM>/<NUM>/<ID>:Apr <NUM> <NUM>:<NUM>:<NUM>.<NUM> UTC: optics_driver[<NUM>]: %PKT_INFRA-<ID> : ALARM_MAJOR :OPTICS RX LOL <ID> :DECLARE :<NUM>/<NUM>/<ID>:  <ID>/<NUM>/<NUM>/<NUM>";
        assert_eq!(
            strip_syslog_envelope(sig),
            "optics_driver[<NUM>]: %PKT_INFRA-<ID> : ALARM_MAJOR :OPTICS RX LOL <ID> :DECLARE :<NUM>/<NUM>/<ID>:  <ID>/<NUM>/<NUM>/<NUM>"
        );
    }

    #[test]
    fn test_strip_passthrough_no_envelope() {
        let sig = "some random log without syslog header";
        assert_eq!(strip_syslog_envelope(sig), sig);
    }

    // ─── Phase 2: FortiGate Extraction Tests ──

    #[test]
    fn test_fortigate_extraction() {
        let body = r#"time=<NUM>:<NUM>:<NUM> devname="<ID>" devid="<ID>" eventtime=<NUM> logid="<NUM>" type="event" subtype="system" level="alert" vd="root" logdesc="Admin login failed" sn="<NUM>" user="<ID>" srcip=<IP> action="login" status="failed" reason="too_many_attempts" msg="Administrator login failed""#;
        let result = extract_fortigate_semantic(body).unwrap();
        assert!(result.starts_with("[FortiGate]"));
        assert!(result.contains(r#"logdesc="Admin login failed""#));
        assert!(result.contains(r#"reason="too_many_attempts""#));
        assert!(result.contains(r#"action="login""#));
        assert!(result.contains(r#"status="failed""#));
        assert!(!result.contains("devname="));
        assert!(!result.contains("eventtime="));
    }

    #[test]
    fn test_non_fortigate_passthrough() {
        let body = "ifmgr[<NUM>]: %PKT_INFRA-<ID> : Interface <INTERFACE>, changed state to Down";
        assert!(extract_fortigate_semantic(body).is_none());
    }

    // ─── Combined Pipeline Tests ──

    #[test]
    fn test_strip_and_extract_cisco() {
        let sig = "<<NUM>><NUM> <TIMESTAMP> <ID>.<ID>.gi-nw.example.com <NUM> - - -  LC/<NUM>/<NUM>/<ID>:Apr <NUM> <NUM>:<NUM>:<NUM>.<NUM> UTC: ifmgr[<NUM>]: %PKT_INFRA-<ID> : Interface <INTERFACE>, changed state to Down";
        let result = strip_and_extract(sig);
        assert_eq!(result, "ifmgr[<NUM>]: %PKT_INFRA-<ID> : Interface <INTERFACE>, changed state to Down");
    }

    #[test]
    fn test_strip_and_extract_fortigate() {
        let sig = r#"<<NUM>><NUM> <TIMESTAMP> <ID>.<ID>.gi-nw.example.com date=<NUM>-<NUM>-<NUM> - - -  time=<NUM>:<NUM>:<NUM> devname="<ID>" devid="<ID>" eventtime=<NUM> logid="<NUM>" type="event" subtype="system" level="alert" vd="root" logdesc="Admin login failed" action="login" status="failed" reason="too_many_attempts" msg="Administrator login failed""#;
        let result = strip_and_extract(sig);
        assert!(result.starts_with("[FortiGate]"));
        assert!(result.contains(r#"logdesc="Admin login failed""#));
        assert!(result.contains(r#"reason="too_many_attempts""#));
        assert!(!result.contains("<<NUM>>"));
        assert!(result.len() < 200, "FortiGate extraction should be compact, got {} chars", result.len());
    }
}
