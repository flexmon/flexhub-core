//! Kubernetes container log file parser.
//!
//! Handles both Docker JSON and CRI log formats used by container runtimes.
//! Extracts pod/namespace/container metadata from the standardized filename.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::Deserialize;

/// Metadata extracted from a K8s container log filename.
#[derive(Debug, Clone, PartialEq)]
pub struct ContainerMeta {
    pub pod_name: String,
    pub namespace: String,
    pub container_name: String,
    pub container_id: String,
}

/// A parsed container log line with metadata.
#[derive(Debug, Clone)]
pub struct ContainerLogLine<'a> {
    /// UTC timestamp of the log line.
    pub timestamp: DateTime<Utc>,
    /// Stream: "stdout" or "stderr".
    pub stream: &'a str,
    /// The actual log message (without trailing newline).
    pub message: std::borrow::Cow<'a, str>,
    /// Whether this is a partial line (CRI 'P' flag).
    pub partial: bool,
}

/// Docker JSON log format.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct DockerJsonLog {
    log: String,
    stream: String,
    time: String,
}

/// Parse metadata from a K8s container log filename.
///
/// Filename format: `{pod_name}_{namespace}_{container_name}-{container_id}.log`
///
/// Examples:
/// - `auth-svc-7b8d4f6c9-x2k4p_default_auth-svc-abc123def456.log`
/// - `gateway-svc-5c9b3d2a1-m7n9q_production_gateway-7890abcdef12.log`
pub fn parse_container_filename(filename: &str) -> Result<ContainerMeta> {
    // Strip directory path — take only the basename
    let basename = std::path::Path::new(filename)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(filename);

    // Strip .log extension
    let stem = basename.strip_suffix(".log")
        .context(format!("Expected .log extension: {}", basename))?;

    // Split on '_' — should produce [pod_name, namespace, container_name-container_id]
    let parts: Vec<&str> = stem.splitn(3, '_').collect();
    if parts.len() != 3 {
        anyhow::bail!(
            "Invalid K8s log filename format (expected pod_namespace_container-id): {}",
            basename
        );
    }

    let pod_name = parts[0].to_string();
    let namespace = parts[1].to_string();

    // The third part is "container_name-container_id"
    // Container IDs are 64-char hex in Docker or 64-char in containerd.
    // The separator is the LAST '-' before the ID.
    let container_part = parts[2];
    let last_dash = container_part.rfind('-')
        .context(format!("No container ID separator in: {}", container_part))?;

    let container_name = container_part[..last_dash].to_string();
    let container_id = container_part[last_dash + 1..].to_string();

    Ok(ContainerMeta {
        pod_name,
        namespace,
        container_name,
        container_id,
    })
}

/// Parse a single container log line.
///
/// Supports two formats:
///
/// **Docker JSON:**
/// ```text
/// {"log":"2026-04-03 INFO Starting server on :8080\n","stream":"stdout","time":"2026-04-03T10:15:22.483Z"}
/// ```
///
/// **CRI (Container Runtime Interface):**
/// ```text
/// 2026-04-03T10:15:22.483Z stdout F 2026-04-03 INFO Starting server on :8080
/// ```
pub fn parse_container_log_line<'a>(line: &'a str) -> Result<ContainerLogLine<'a>> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        anyhow::bail!("Empty log line");
    }

    // Try Docker JSON first (starts with '{')
    if trimmed.starts_with('{') {
        return parse_docker_json_line(trimmed);
    }

    // Fall back to CRI format
    parse_cri_line(trimmed)
}

/// Parse Docker JSON log format.
///
/// Note: Zero-copy lifetime binding is difficult via serde_json deserialization directly.
/// We extract standard slice bindings using string offsets but fallback to naive if complex.
fn parse_docker_json_line<'a>(line: &'a str) -> Result<ContainerLogLine<'a>> {
    let parsed: DockerJsonLog = serde_json::from_str(line)
        .context("Failed to parse Docker JSON log line")?;

    let timestamp = DateTime::parse_from_rfc3339(&parsed.time)
        .context(format!("Invalid timestamp: {}", parsed.time))?
        .with_timezone(&Utc);

    let stream = if line.contains(r#""stream":"stderr""#) { "stderr" } else { "stdout" };
    
    let log_str = parsed.log;
    let message = if log_str.ends_with('\n') {
        std::borrow::Cow::Owned(log_str[..log_str.len() - 1].to_string())
    } else {
        std::borrow::Cow::Owned(log_str)
    };

    Ok(ContainerLogLine {
        timestamp,
        stream,
        message,
        partial: false,
    })
}

/// Parse CRI log format: `<timestamp> <stream> <flag> <message>`
///
/// Flag: 'F' = full line, 'P' = partial (more to follow).
fn parse_cri_line<'a>(line: &'a str) -> Result<ContainerLogLine<'a>> {
    // Split into at most 4 parts: timestamp, stream, flag, message
    let mut parts = line.splitn(4, ' ');

    let ts_str = parts.next().context("Missing timestamp in CRI log")?;
    let stream = parts.next().context("Missing stream in CRI log")?;
    let flag = parts.next().context("Missing flag in CRI log")?;
    let message = parts.next().unwrap_or("");

    let timestamp = DateTime::parse_from_rfc3339(ts_str)
        .context(format!("Invalid CRI timestamp: {}", ts_str))?
        .with_timezone(&Utc);

    Ok(ContainerLogLine {
        timestamp,
        stream,
        message: std::borrow::Cow::Borrowed(message),
        partial: flag == "P",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    // ─── Filename parsing ───

    #[test]
    fn test_parse_container_filename_standard() {
        let meta = parse_container_filename(
            "/var/log/containers/auth-svc-7b8d4f6c9-x2k4p_default_auth-svc-abc123def456.log"
        ).unwrap();

        assert_eq!(meta.pod_name, "auth-svc-7b8d4f6c9-x2k4p");
        assert_eq!(meta.namespace, "default");
        assert_eq!(meta.container_name, "auth-svc");
        assert_eq!(meta.container_id, "abc123def456");
    }

    #[test]
    fn test_parse_container_filename_production_namespace() {
        let meta = parse_container_filename(
            "gateway-svc-5c9b3d2a1-m7n9q_production_gateway-7890abcdef12.log"
        ).unwrap();

        assert_eq!(meta.pod_name, "gateway-svc-5c9b3d2a1-m7n9q");
        assert_eq!(meta.namespace, "production");
        assert_eq!(meta.container_name, "gateway");
        assert_eq!(meta.container_id, "7890abcdef12");
    }

    #[test]
    fn test_parse_container_filename_invalid_no_extension() {
        let result = parse_container_filename("no-extension-file");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_container_filename_invalid_no_underscores() {
        let result = parse_container_filename("bad-filename.log");
        assert!(result.is_err());
    }

    // ─── Docker JSON log line parsing ───

    #[test]
    fn test_parse_docker_json_log_line() {
        let line = r#"{"log":"2026-04-03 INFO Starting server on :8080\n","stream":"stdout","time":"2026-04-03T10:15:22.483Z"}"#;
        let parsed = parse_container_log_line(line).unwrap();

        assert_eq!(parsed.stream, "stdout");
        assert_eq!(parsed.message, "2026-04-03 INFO Starting server on :8080");
        assert!(!parsed.partial);
        assert_eq!(parsed.timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true), "2026-04-03T10:15:22.483Z");
    }

    #[test]
    fn test_parse_docker_json_stderr() {
        let line = r#"{"log":"ERROR: connection refused\n","stream":"stderr","time":"2026-04-03T10:15:23.100Z"}"#;
        let parsed = parse_container_log_line(line).unwrap();

        assert_eq!(parsed.stream, "stderr");
        assert_eq!(parsed.message, "ERROR: connection refused");
    }

    // ─── CRI log line parsing ───

    #[test]
    fn test_parse_cri_full_line() {
        let line = "2026-04-03T10:15:22.483Z stdout F 2026-04-03 INFO Starting server on :8080";
        let parsed = parse_container_log_line(line).unwrap();

        assert_eq!(parsed.stream, "stdout");
        assert_eq!(parsed.message, "2026-04-03 INFO Starting server on :8080");
        assert!(!parsed.partial);
    }

    #[test]
    fn test_parse_cri_partial_line() {
        let line = "2026-04-03T10:15:22.483Z stdout P This is a very long line that gets";
        let parsed = parse_container_log_line(line).unwrap();

        assert!(parsed.partial);
        assert_eq!(parsed.message, "This is a very long line that gets");
    }

    #[test]
    fn test_parse_cri_empty_message() {
        let line = "2026-04-03T10:15:22.483Z stderr F ";
        let parsed = parse_container_log_line(line).unwrap();

        assert_eq!(parsed.stream, "stderr");
        assert_eq!(parsed.message, "");
    }

    // ─── Edge cases ───

    #[test]
    fn test_parse_empty_line_fails() {
        let result = parse_container_log_line("");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_invalid_json_falls_to_cri() {
        // Starts with '{' but isn't valid JSON — should fail
        let line = "{not-valid-json}";
        let result = parse_container_log_line(line);
        assert!(result.is_err());
    }
}
