//! Anomaly Detection — Severity gate on FlexLog SHD3 shards.
//!
//! Rust port of `autonomous_rca.py::check_anomalies()`.
//!
//! Reads a RecordBatch from a SHD3 shard, filters for severity ≤ 3
//! (Error, Critical, Alert, Emergency), strips self-events, generates embeddings
//! on-demand using the provided embedder, and returns the first anomaly with its embedding vector.

use arrow::array::*;
use arrow::record_batch::RecordBatch;
use tracing::debug;
use super::correlation;

/// A detected anomaly from a FlexLog shard.
#[derive(Debug, Clone)]
pub struct Anomaly {
    /// Raw log message text
    pub message: String,
    /// Severity level (0=Emergency, 1=Alert, 2=Critical, 3=Error)
    pub severity: u8,
    /// 384-dim semantic embedding vector
    pub embedding: Vec<f32>,
    /// Event timestamp in nanoseconds
    pub timestamp_ns: i64,
    /// Originating host
    pub host: String,
    /// Extracted and masked signature
    pub signature: String,
}

/// Self-event patterns to strip — prevents the RCA agent's own output
/// from being re-ingested and creating recursive correlation loops.
const SELF_EVENT_PATTERNS: &[&str] = &[
    "ALERT TRIGGERED:",
    "DEDUCED ROOT CAUSE",
    "[SLACK STUB]",
    "[PAGERDUTY STUB]",
    "Dispatching webhook:",
    "Dispatching incident:",
    "Vector engine found",
    "Vector engine:",
    "Autonomous RCA Agent",
    "New data:",
    "Semantic anomaly at epoch",
    "FlexLog Agent starting",
];

/// Known non-actionable noise patterns — suppressed before embedding to avoid
/// wasting ONNX inference and Gemini API calls on cosmetic warnings.
const NOISE_PATTERNS: &[&str] = &[
    // pam_env crond: fires on every host every 60s due to a bash conditional in /etc/environment.
    // Purely cosmetic — crond still works. Generates ~40% of all sparks in SMAC clusters.
    "pam_env",
    // Python stack trace child lines — these are continuation frames from parent errors
    // that are already captured. Embedding them separately wastes capacity.
    "Traceback (most recent call last):",
    "File \"/usr/lib/python2.7/site-packages/requests/",
    // Syslog continuation marker — carries zero semantic content for RCA.
    // The actual error it refers to is already captured as its own signature.
    "last message repeated",
];

/// Check if a message matches any known noise pattern that should be suppressed
/// before embedding. These are static, deterministic filters for patterns that
/// are known to be non-actionable — unlike the GCS-based SuppressionManager
/// which uses learned semantic vectors.
pub fn is_noise(message: &str) -> bool {
    let lower = message.to_lowercase();
    NOISE_PATTERNS.iter().any(|pattern| lower.contains(&pattern.to_lowercase()))
}

struct Candidate {
    message: String,
    severity: u8,
    signature: String,
    timestamp_ns: i64,
    host: String,
}

/// Check a shard's RecordBatch for severity ≤ 3 anomalies and dynamically generate their embeddings.
///
/// Returns a list of all distinct anomalies found after stripping self-events.
pub fn find_sparks(batch: &RecordBatch, embedder: &dyn crate::embed::SignatureEmbedder, masker: &crate::parser::masking::MaskingEngine) -> Vec<Anomaly> {
    let schema = batch.schema();

    // Resolve required column indices
    let sev_idx = match schema.index_of("severity") {
        Ok(i) => i,
        Err(_) => return Vec::new(),
    };
    let msg_idx = match schema.index_of("message") {
        Ok(i) => i,
        Err(_) => return Vec::new(),
    };

    let sig_idx = schema.index_of("signature").ok();
    let ts_idx = schema.index_of("timestamp_ns").ok();
    let host_idx = schema.index_of("host").ok();
    let mask_idx = schema.index_of("mask_args").ok();

    let sev_col = batch.column(sev_idx);
    let msg_col = batch.column(msg_idx);

    let ts_arr = ts_idx.and_then(|i| batch.column(i).as_any().downcast_ref::<Int64Array>());
    let sev_ext = SeverityExtractor::new(sev_col.as_ref());
    let msg_ext = correlation::StringExtractor::new(msg_col.as_ref());
    
    let sig_col = sig_idx.map(|i| batch.column(i));
    let sig_ext = if let Some(c) = sig_col { correlation::StringExtractor::new(c.as_ref()) } else { correlation::StringExtractor::None };

    let host_col = host_idx.map(|i| batch.column(i));
    let host_ext = if let Some(c) = host_col { correlation::StringExtractor::new(c.as_ref()) } else { correlation::StringExtractor::None };

    let mask_col = mask_idx.map(|i| batch.column(i));
    let mask_ext = if let Some(c) = mask_col { correlation::StringExtractor::new(c.as_ref()) } else { correlation::StringExtractor::None };

    let mut candidates = Vec::new();
    let mut seen_messages = std::collections::HashSet::new();
    let mut unique_sigs = std::collections::HashSet::new();

    for row in 0..batch.num_rows() {
        // Extract severity
        let severity = sev_ext.extract(row);
        if severity > 3 {
            continue;
        }

        // Extract message and strip ANSI codes to prevent visual pollution in APIs
        let message = match msg_ext.extract(row) {
            Some(m) => strip_ansi(m),
            None => continue,
        };

        // Deduplicate locally so we don't process 50 identical strings
        if !seen_messages.insert(message.clone().into_owned()) {
            continue;
        }

        let mask_args = mask_ext.extract(row).unwrap_or("[]");
        let hydrated_message = crate::parser::masking::reconstruct_masked_string(message.as_ref(), mask_args);

        // Extract host — resolve the true originating device from inside the log body.
        let raw_host = host_ext.extract(row).unwrap_or_default();
        let host = super::profiler::extract_origin_host(&hydrated_message, raw_host);

        let cleaned_message = super::profiler::clean_json_envelope(&hydrated_message);

        // Skip self-events
        if is_self_event(&cleaned_message) || host.starts_with("flexlog-rca-agent") || host.starts_with("flexlog-agent") {
            debug!("Skipping self-event: {}", &cleaned_message[..cleaned_message.len().min(80)]);
            continue;
        }

        // Skip known non-actionable noise (e.g. pam_env crond, stack trace fragments)
        if is_noise(&cleaned_message) || is_noise(&hydrated_message) {
            continue;
        }

        let raw_signature = sig_ext.extract(row).map(|s| s.to_string()).unwrap_or_else(|| strip_ansi(msg_ext.extract(row).unwrap_or_default()).into_owned());

        let cleaned_masked = super::profiler::clean_json_envelope(&raw_signature);
        let (regex_masked, _) = masker.mask(&cleaned_masked);
        let final_masked = super::profiler::strip_and_extract(&regex_masked).to_string();

        if !final_masked.is_empty() {
            unique_sigs.insert(final_masked.clone());
        }

        // Extract timestamp
        let timestamp_ns = ts_arr
            .map(|arr| arr.value(row))
            .unwrap_or(0);

        candidates.push(Candidate {
            message: cleaned_message,
            severity,
            signature: final_masked,
            timestamp_ns,
            host,
        });
    }

    let sig_list: Vec<String> = unique_sigs.into_iter().collect();
    let sig_refs: Vec<&str> = sig_list.iter().map(|s: &String| s.as_str()).collect();

    let embeddings: Vec<Vec<f32>> = if sig_refs.is_empty() {
        Vec::new()
    } else {
        embedder.embed_batch(&sig_refs).unwrap_or_default()
    };
    
    let mut sig_to_emb: ahash::AHashMap<String, Vec<f32>> = ahash::AHashMap::new();
    for (i, sig) in sig_list.iter().enumerate() {
        if i < embeddings.len() {
            sig_to_emb.insert(sig.clone(), embeddings[i].clone());
        }
    }

    let mut sparks = Vec::new();
    for c in candidates {
        let embedding = sig_to_emb.get(&c.signature).cloned().unwrap_or_else(|| vec![0.0; 384]);
        sparks.push(Anomaly {
            message: c.message,
            severity: c.severity,
            embedding,
            timestamp_ns: c.timestamp_ns,
            host: c.host,
            signature: c.signature,
        });
    }

    sparks
}

/// Check if a message matches any self-event pattern.
pub fn is_self_event(message: &str) -> bool {
    SELF_EVENT_PATTERNS
        .iter()
        .any(|pattern| message.contains(pattern))
}

pub fn strip_ansi<'a>(message: &'a str) -> std::borrow::Cow<'a, str> {
    if !message.contains('\x1b') {
        return std::borrow::Cow::Borrowed(message);
    }
    let mut clean = String::with_capacity(message.len());
    let mut in_escape = false;
    for c in message.chars() {
        if c == '\x1b' {
            in_escape = true;
        } else if in_escape {
            if c.is_ascii_alphabetic() {
                in_escape = false;
            }
        } else {
            clean.push(c);
        }
    }
    std::borrow::Cow::Owned(clean)
}

/// Extract severity as u8, handling UInt8 and Int32/Int64 representations.
pub(crate) enum SeverityExtractor<'a> {
    U8(&'a UInt8Array),
    U32(&'a UInt32Array),
    I64(&'a Int64Array),
    None,
}

impl<'a> SeverityExtractor<'a> {
    pub fn new(col: &'a dyn Array) -> Self {
        if let Some(arr) = col.as_any().downcast_ref::<UInt8Array>() {
            return Self::U8(arr);
        }
        if let Some(arr) = col.as_any().downcast_ref::<UInt32Array>() {
            return Self::U32(arr);
        }
        if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
            return Self::I64(arr);
        }
        Self::None
    }

    #[inline]
    pub fn extract(&self, row: usize) -> u8 {
        match self {
            Self::U8(arr) => if arr.is_null(row) { 7 } else { arr.value(row) },
            Self::U32(arr) => if arr.is_null(row) { 7 } else { arr.value(row).min(255) as u8 },
            Self::I64(arr) => if arr.is_null(row) { 7 } else { arr.value(row).max(0).min(255) as u8 },
            Self::None => 7,
        }
    }
}

// ═══════════════════════════════════════════════════════════
// Tests — TDD
// ═══════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    /// Legacy test wrapper returning the worst-severity anomaly (min severity).
    fn check_anomalies(batch: &RecordBatch, embedder: &crate::embed::LogEmbedder) -> Option<Anomaly> {
        let masker = crate::parser::masking::MaskingEngine::new(&crate::config::MaskingConfig::default());
        find_sparks(batch, embedder, &masker).into_iter().min_by_key(|a| a.severity)
    }

    /// Build a test shard-like RecordBatch without embeddings array
    fn make_shard(
        messages: Vec<&str>,
        severities: Vec<u8>,
    ) -> RecordBatch {
        let n = messages.len();

        let msg_array = StringArray::from(messages.iter().map(|s| Some(*s)).collect::<Vec<_>>());
        let sig_array = StringArray::from(messages.iter().map(|s| Some(*s)).collect::<Vec<_>>());
        let sev_array = UInt8Array::from(severities);
        let ts_array = Int64Array::from(vec![1_000_000_000i64; n]);
        let host_array = StringArray::from(vec!["host-a"; n]);

        let schema = Schema::new(vec![
            Field::new("timestamp_ns", DataType::Int64, true),
            Field::new("host", DataType::Utf8, true),
            Field::new("severity", DataType::UInt8, false),
            Field::new("message", DataType::Utf8, true),
            Field::new("signature", DataType::Utf8, true),
        ]);

        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(ts_array),
                Arc::new(host_array),
                Arc::new(sev_array),
                Arc::new(msg_array),
                Arc::new(sig_array),
            ],
        )
        .unwrap()
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_anomaly_detected_severity_lte_3() {
        let batch = make_shard(
            vec!["OOMKilled pod foo", "normal info log"],
            vec![2, 6],
        );
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        let result = check_anomalies(&batch, &embedder);
        assert!(result.is_some(), "Should detect severity=2 anomaly");
        let anomaly = result.unwrap();
        assert_eq!(anomaly.severity, 2);
        assert!(anomaly.message.contains("OOMKilled"));
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_no_anomaly_all_info() {
        let batch = make_shard(
            vec!["info message 1", "info message 2"],
            vec![6, 7],
        );
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        let result = check_anomalies(&batch, &embedder);
        assert!(result.is_none(), "No severity ≤ 3 events → no anomaly");
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_returns_worst_severity() {
        let batch = make_shard(
            vec!["error message", "critical failure", "alert condition"],
            vec![3, 2, 1],
        );
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        let result = check_anomalies(&batch, &embedder);
        assert!(result.is_some());
        assert_eq!(result.unwrap().severity, 1, "Should return severity=1 (Alert)");
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_empty_batch() {
        let batch = make_shard(vec![], vec![]);
        let embedder = crate::embed::LogEmbedder::new().unwrap();
        let result = check_anomalies(&batch, &embedder);
        assert!(result.is_none());
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_anomaly_has_embedding() {
        let batch = make_shard(
            vec!["kernel panic"],
            vec![0],
        );
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        let result = check_anomalies(&batch, &embedder).unwrap();
        assert_eq!(result.embedding.len(), 384);
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_self_event_filtered() {
        let batch = make_shard(
            vec![
                "ALERT TRIGGERED: something bad",
                "DEDUCED ROOT CAUSE: host failure",
                "real error: disk full",
            ],
            vec![2, 2, 3],
        );
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        let result = check_anomalies(&batch, &embedder);
        assert!(result.is_some());
        let anomaly = result.unwrap();
        assert!(
            anomaly.message.contains("disk full"),
            "Should skip self-events and find real error"
        );
    }

    #[test]
    fn test_is_self_event_detection() {
        assert!(is_self_event("ALERT TRIGGERED: something"));
        assert!(is_self_event("DEDUCED ROOT CAUSE [gemini]: foo"));
        assert!(is_self_event("Vector engine found 15 correlated events"));
        assert!(!is_self_event("kernel: out of memory"));
        assert!(!is_self_event("nginx: connection refused"));
    }

    #[cfg(feature = "integration-tests")]
    #[test]
    fn test_chaos_canary_json_anomaly_gate() {
        // Model the exact outputs generated by the cross-region Chaos Canary
        // simulating the environment where Fluent-Bit forwards JSON into the `message` col
        let chaos_logs = vec![
            r#"{"time": "2026-04-24T13:40:00.619Z", "level": "emergency", "host": "storage-gw-01", "msg": "FATAL: iSCSI target dropped - block device disconnected unexpectedly taking storage offline"}"#,
            r#"{"time": "2026-04-24T13:40:00.697Z", "level": "critical", "host": "kafka-broker-01", "msg": "CRITICAL: Segment file write failed - I/O disk error because block device disconnected unexpectedly"}"#,
            r#"{"time": "2026-04-24T13:40:02.000Z", "level": "info", "host": "leaf-sw-01", "msg": "INFO: routing table verified"}"#,
        ];
        
        let severities = vec![0, 2, 6]; // emergency=0, critical=2, info=6 (from flexlog-config)
        let batch = make_shard(chaos_logs, severities);
        let embedder = crate::embed::LogEmbedder::new().unwrap();

        // Verify find_sparks explicitly catches MULTIPLE concurrent anomalies
        let masker = crate::parser::masking::MaskingEngine::new(&crate::config::MaskingConfig::default());
        let mut sparks = find_sparks(&batch, &embedder, &masker);
        
        // Sort by timestamp/severity to guarantee deterministic test assertions
        sparks.sort_by_key(|a| a.severity);

        // It must NOT suppress the chaos payloads! We expect 2 sparks.
        assert_eq!(sparks.len(), 2, "Anomaly engine should have detected the two severity <= 3 chaos payloads and ignored the INFO payload");
        
        // Verify host extraction logic bypasses the `flexlog-agent` envelope and parses JSON
        assert_eq!(sparks[0].host, "storage-gw-01", "Should extract origin host from JSON");
        assert_eq!(sparks[1].host, "kafka-broker-01", "Should extract origin host from JSON");
        
        // Verify legacy wrapper logic correctly surfaces the highest severity (0 = emergency)
        let legacy_worst = check_anomalies(&batch, &embedder);
        assert!(legacy_worst.is_some());
        assert_eq!(legacy_worst.unwrap().severity, 0, "emergency (0) is the lowest numerical severity");
    }
}
