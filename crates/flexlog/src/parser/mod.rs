//! Log parser — manifest-driven structured extraction.
//!
//! Uses named regex capture groups to decompose raw log lines into
//! typed Arrow columns. Supports context extractors and template dedup.

pub mod template_dedup;
pub mod masking;

use anyhow::{Context, Result};
use regex::Regex;
use ahash::AHashMap as HashMap;

use crate::config::ParserConfig;

/// Log parser for a specific source format.
#[derive(Debug, Clone)]
pub struct LogParser {
    /// Main regex pattern with named capture groups.
    pattern: Regex,
    /// Severity string → uint8 mapping.
    severity_map: HashMap<String, u8>,
    /// Timestamp format.
    timestamp_format: String,
    /// Context extractors (sub-regex applied to message body).
    context_extractors: Vec<CompiledExtractor>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
struct CompiledExtractor {
    field: String,
    pattern: Regex,
    field_type: String,
}

/// Parsed log fields from a single line.
#[derive(Debug, Clone)]
pub struct ParsedLogLine {
    /// Named fields extracted by the main pattern.
    pub fields: ahash::AHashMap<String, String>,
    /// Fields extracted by context extractors from the message body.
    pub context: ahash::AHashMap<String, String>,
    /// Mapped severity level (0-7), or None if not found/mapped.
    pub severity: Option<u8>,
    /// Structurally stripped and perfectly bounded trace representation algorithmically isolated locally.
    pub signature: String,
}

impl LogParser {
    /// Create a new parser from manifest config.
    pub fn from_config(config: &ParserConfig) -> Result<Self> {
        let pattern = Regex::new(&config.pattern)
            .context(format!("Invalid parser regex: {}", config.pattern))?;

        let context_extractors: Vec<CompiledExtractor> = config
            .context_extractors
            .iter()
            .map(|ext| {
                Ok(CompiledExtractor {
                    field: ext.field.clone(),
                    pattern: Regex::new(&ext.pattern)
                        .context(format!("Invalid context extractor regex for {}: {}", ext.field, ext.pattern))?,
                    field_type: ext.field_type.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let severity_map: HashMap<String, u8> = config.severity_map.iter().map(|(k, v)| (k.clone(), *v)).collect();

        Ok(Self {
            pattern,
            severity_map,
            timestamp_format: config.timestamp_format.clone(),
            context_extractors,
        })
    }

    pub fn parse(&self, line: &str) -> Result<ParsedLogLine> {
        let mut fields = ahash::AHashMap::new();
        let mut context = ahash::AHashMap::new();
        let mut severity = None;
        let mut signature = String::new();
        let mut json_parsed = false;
        let mut actual_line = std::borrow::Cow::Borrowed(line);

        // Strip CRI log wrapper if present
        let trimmed = actual_line.trim_start();
        if (trimmed.starts_with("20") && trimmed.contains(" stdout F {")) || (trimmed.starts_with("20") && trimmed.contains(" stderr F {")) {
            if let Some(idx) = trimmed.find('{') {
                actual_line = std::borrow::Cow::Owned(trimmed[idx..].to_string());
            }
        }

        // A. Native Structured JSON Pipeline (simd-json / serde fallback)
        loop {
            if actual_line.trim_start().starts_with('{') {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&actual_line) {
                    if v.get("log").is_some() && v.get("stream").is_some() {
                        let unwrapped = v.get("log").unwrap().as_str().unwrap_or("").to_string();
                        if unwrapped.trim_start().starts_with('{') {
                            actual_line = std::borrow::Cow::Owned(unwrapped);
                            continue; // Unwrapped inner payload is also JSON, re-parse!
                        } else {
                            actual_line = std::borrow::Cow::Owned(unwrapped);
                            break;
                        }
                    } else {
                        json_parsed = true;

                        if let Some(msg) = v.get("msg").or_else(|| v.get("message")).and_then(|v| v.as_str()) {
                            signature = msg.to_string();
                            fields.insert("message".to_string(), msg.to_string());
                        }

                        if let Some(host) = v.get("host").or_else(|| v.get("hostname")).and_then(|v| v.as_str()) {
                            fields.insert("host".to_string(), host.to_string());
                        }

                        if let Some(sev) = v.get("level").or_else(|| v.get("severity")).and_then(|v| v.as_str()) {
                            severity = self.severity_map.get(sev)
                                .or_else(|| self.severity_map.get(&sev.to_uppercase()))
                                .copied();
                        }
                        break;
                    }
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        // B. Syslog Appliance / Manifest Regex Pipeline (RFC 5424 compatibility)
        if !json_parsed {
            let caps = self.pattern.captures(&actual_line)
                .context("Log line did not match parser pattern")?;

            for name in self.pattern.capture_names().flatten() {
                if let Some(m) = caps.name(name) {
                    fields.insert(name.to_string(), m.as_str().to_string());
                }
            }

            severity = fields.get("severity")
                .or_else(|| fields.get("priority"))
                .and_then(|s| {
                    self.severity_map.get(s)
                        .or_else(|| self.severity_map.get(&s.to_uppercase()))
                        .copied()
                });

            if let Some(message) = fields.get("message") {
                // Perform aggressive structured trace stripping immediately at the collection edge!
                lazy_static::lazy_static! {
                    static ref RE_GO_PREFIX: Regex = Regex::new(r"^[IWEF]\d{4}\s+[\d:.]+\s+\d+\s+\S+\]\s*").unwrap();
                    static ref RE_LOGFMT_PREFIX: Regex = Regex::new(r#"^(?:[a-zA-Z_]+=\S+\s*)*msg=["']?"#).unwrap();
                    static ref RE_GO_STRUCT: Regex = Regex::new(r"(map\[|&\w+\{).*").unwrap();
                    static ref RE_ISO_TS: Regex = Regex::new(r"(?i)\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\b\s*").unwrap();
                }

                let mut s = RE_ISO_TS.replace(message, "").to_string();
                s = RE_LOGFMT_PREFIX.replace(&s, "").to_string();
                s = RE_GO_PREFIX.replace(&s, "").to_string();
                s = s.trim_end_matches(&['"', '\''][..]).to_string();
                s = RE_GO_STRUCT.replace(&s, "").to_string();
                signature = s.trim().to_string();
            }
        }

        // Filter engine extractors
        if let Some(message) = fields.get("message") {
            for ext in &self.context_extractors {
                if let Some(caps) = ext.pattern.captures(message) {
                    if let Some(val) = caps.get(1) {
                        context.insert(ext.field.clone(), val.as_str().to_string());
                    }
                }
            }
        }

        // Global algorithmic bounds restriction
        let final_sig = if signature.len() > 2048 {
            format!("{}…", &signature[..2048])
        } else if signature.is_empty() {
             line.chars().take(2048).collect()
        } else {
            signature
        };

        Ok(ParsedLogLine {
            fields,
            context,
            severity,
            signature: final_sig,
        })
    }

    /// Get the timestamp format string.
    pub fn timestamp_format(&self) -> &str {
        &self.timestamp_format
    }
}

pub fn extract_signature_edge<'a>(line: &'a str) -> std::borrow::Cow<'a, str> {
    let mut actual_line = std::borrow::Cow::Borrowed(line);
    let mut json_parsed = false;
    let mut extracted_msg: Option<String> = None;

    // Strip CRI log wrapper if present
    let trimmed = actual_line.trim_start();
    if (trimmed.starts_with("20") && trimmed.contains(" stdout F {")) || (trimmed.starts_with("20") && trimmed.contains(" stderr F {")) {
        if let Some(idx) = trimmed.find('{') {
            actual_line = std::borrow::Cow::Owned(trimmed[idx..].to_string());
        }
    }

    // A. Native Structured JSON Pipeline (simd-json / serde fallback)
    loop {
        let trimmed = actual_line.trim_start();
        if trimmed.starts_with('{') {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
                if v.get("log").is_some() && v.get("stream").is_some() {
                    // Docker json-file wrapper! Unwrap it.
                    let unwrapped = v.get("log").unwrap().as_str().unwrap_or("").to_string();
                    if unwrapped.trim_start().starts_with('{') {
                        actual_line = std::borrow::Cow::Owned(unwrapped);
                        continue;
                    } else {
                        actual_line = std::borrow::Cow::Owned(unwrapped);
                        break;
                    }
                } else {
                    json_parsed = true;
                    if let Some(msg) = v.get("msg").or_else(|| v.get("message")).and_then(|v| v.as_str()) {
                        extracted_msg = Some(msg.to_string());
                    }
                    break;
                }
            } else {
                break;
            }
        } else {
            break;
        }
    }

    let signature = if let Some(msg) = extracted_msg {
        std::borrow::Cow::Owned(msg)
    } else if json_parsed {
        std::borrow::Cow::Borrowed("")
    } else {
        // B. Syslog Appliance / Manifest Regex Pipeline
        lazy_static::lazy_static! {
            static ref RE_GO_PREFIX: Regex = Regex::new(r"^[IWEF]\d{4}\s+[\d:.]+\s+\d+\s+\S+\]\s*").unwrap();
            static ref RE_LOGFMT_PREFIX: Regex = Regex::new(r#"^(?:[a-zA-Z_]+=\S+\s*)*msg=["']?"#).unwrap();
            static ref RE_GO_STRUCT: Regex = Regex::new(r"(map\[|&\w+\{).*").unwrap();
            static ref RE_ISO_TS: Regex = Regex::new(r"(?i)\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\b\s*").unwrap();
                        static ref RE_PLAINTEXT_PREFIX: Regex = Regex::new(r"^\[[A-Za-z]+\]\s+[\w.:-]+\s+[\w.:-]+:\s*").unwrap();
            static ref RE_SYSLOG_PREFIX: Regex = Regex::new(r"^<\d+>\d+\s+(?:\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))?\s+[\w.:-]+\s+[\w.:-]+\s+\d+\s+-\s+-\s+\d+\s+[\w.:-]+:\d+\s+").unwrap();
        }

        let s0 = RE_SYSLOG_PREFIX.replace(&actual_line, "");
        let s1 = RE_ISO_TS.replace(&s0, "");
        let s2 = RE_PLAINTEXT_PREFIX.replace(&s1, "");
        let s3 = RE_LOGFMT_PREFIX.replace(&s2, "");
        let s4 = RE_GO_PREFIX.replace(&s3, "");
        let s5 = s4.trim_end_matches(&['"', '\''][..]);
        let s6 = RE_GO_STRUCT.replace(&s5, "");
        std::borrow::Cow::Owned(s6.trim().to_string())
    };

    if signature.len() > 2048 {
        let truncate_at = signature.floor_char_boundary(2048);
        std::borrow::Cow::Owned(format!("{}…", &signature[..truncate_at]))
    } else if signature.is_empty() {
        if actual_line.len() > 2048 {
            let truncate_at = actual_line.floor_char_boundary(2048);
            std::borrow::Cow::Owned(actual_line[..truncate_at].to_string())
        } else {
            actual_line.clone()
        }
    } else {
        signature
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ContextExtractor as CfgExtractor};

    fn syslog_parser_config() -> ParserConfig {
        let mut severity_map = std::collections::HashMap::new();
        severity_map.insert("DEBUG".to_string(), 1);
        severity_map.insert("INFO".to_string(), 2);
        severity_map.insert("WARN".to_string(), 3);
        severity_map.insert("WARNING".to_string(), 3);
        severity_map.insert("ERROR".to_string(), 4);
        severity_map.insert("CRITICAL".to_string(), 5);
        severity_map.insert("CRIT".to_string(), 5);

        ParserConfig {
            pattern: r"^(?P<timestamp>\S+ \S+) (?P<host>\S+) (?P<process>[^\[\s]+)(?:\[(?P<pid>\d+)\])?: (?P<severity>\w+):? (?P<message>.+)$".to_string(),
            timestamp_format: "syslog".to_string(),
            severity_map,
            context_extractors: vec![
                CfgExtractor {
                    field: "beam_id".to_string(),
                    pattern: r"beam[_=](\d+)".to_string(),
                    field_type: "uint32".to_string(),
                },
                CfgExtractor {
                    field: "src_ip".to_string(),
                    pattern: r"src=(\d+\.\d+\.\d+\.\d+)".to_string(),
                    field_type: "string".to_string(),
                },
            ],
        }
    }

    #[test]
    fn test_parse_syslog_line() {
        let config = syslog_parser_config();
        let parser = LogParser::from_config(&config).unwrap();

        let line = "2026-04-03 10:15:22 gateway-01 beam-controller[1234]: ERROR: Handover failed beam=42 src=10.0.1.5";
        let result = parser.parse(line).unwrap();

        assert_eq!(result.fields["host"], "gateway-01");
        assert_eq!(result.fields["process"], "beam-controller");
        assert_eq!(result.fields["pid"], "1234");
        assert_eq!(result.severity, Some(4)); // ERROR → 4
        assert_eq!(result.context["beam_id"], "42");
        assert_eq!(result.context["src_ip"], "10.0.1.5");
    }

    #[test]
    fn test_severity_mapping_case_insensitive() {
        let config = syslog_parser_config();
        let parser = LogParser::from_config(&config).unwrap();

        let line = "2026-04-03 10:15:22 host1 svc[1]: info: Test message";
        let result = parser.parse(line).unwrap();
        assert_eq!(result.severity, Some(2)); // info → INFO → 2
    }

    #[test]
    fn test_context_extractor_beam_id() {
        let config = syslog_parser_config();
        let parser = LogParser::from_config(&config).unwrap();

        let line = "2026-04-03 10:15:22 host1 controller[1]: INFO: Beam allocation beam=99 complete";
        let result = parser.parse(line).unwrap();
        assert_eq!(result.context["beam_id"], "99");
    }

    #[test]
    fn test_context_extractor_missing_field() {
        let config = syslog_parser_config();
        let parser = LogParser::from_config(&config).unwrap();

        let line = "2026-04-03 10:15:22 host1 svc[1]: WARN: No beam info here";
        let result = parser.parse(line).unwrap();
        // beam_id should not be present since the message doesn't contain "beam_id="
        assert!(!result.context.contains_key("beam_id"));
    }

    #[test]
    fn test_unmatched_line_returns_error() {
        let config = syslog_parser_config();
        let parser = LogParser::from_config(&config).unwrap();

        let result = parser.parse("this is not a syslog line");
        assert!(result.is_err());
    }
}
