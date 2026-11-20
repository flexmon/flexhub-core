//! `recompose()` SQL UDF — reconstruct raw log lines from structured columns.
//!
//! Signature:
//!   recompose(source_type, timestamp_ns, severity, host, process, message) → Utf8
//!
//! Built-in templates:
//!   - 'syslog_rfc5424':  `<{priority}> {timestamp} {host} {process}: {message}`
//!   - 'syslog_rfc3164':  `{timestamp} {host} {process}: {message}`
//!   - 'json_app':        `{"ts":"{timestamp}","level":"{severity}","host":"{host}","msg":"{message}"}`
//!   - 'container_cri':   `{timestamp} stdout F {message}`
//!
//! For custom source_type values, falls back to a generic format.

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

/// Determine the output row count from a slice of ColumnarValues.
fn row_count(args: &[ColumnarValue]) -> usize {
    args.iter()
        .map(|a| match a {
            ColumnarValue::Array(arr) => arr.len(),
            ColumnarValue::Scalar(_) => 1,
        })
        .max()
        .unwrap_or(1)
}

/// Extract a string value from a ColumnarValue at a given index.
/// Handles both plain Utf8 and Dictionary(UInt32, Utf8) arrays.
fn get_string_value(col: &ArrayRef, i: usize) -> Option<String> {
    if col.is_null(i) {
        return None;
    }

    // Try plain Utf8
    if let Some(arr) = col.as_any().downcast_ref::<StringArray>() {
        return Some(arr.value(i).to_string());
    }

    // Try Dictionary(UInt32, Utf8)
    if let Some(dict) = col
        .as_any()
        .downcast_ref::<DictionaryArray<arrow::datatypes::UInt32Type>>()
    {
        let values = dict.values().as_any().downcast_ref::<StringArray>()?;
        let key = dict.keys().value(i);
        return Some(values.value(key as usize).to_string());
    }

    // Try LargeUtf8
    if let Some(arr) = col.as_any().downcast_ref::<LargeStringArray>() {
        return Some(arr.value(i).to_string());
    }

    None
}

/// Severity number → string label.
fn severity_label(sev: u8) -> &'static str {
    match sev {
        0 => "TRACE",
        1 => "DEBUG",
        2 => "INFO",
        3 => "WARN",
        4 => "ERROR",
        5 => "CRITICAL",
        _ => "UNKNOWN",
    }
}

/// Format a nanosecond timestamp as ISO8601.
fn format_timestamp_ns(ts_ns: i64) -> String {
    let secs = ts_ns / 1_000_000_000;
    let nanos = (ts_ns % 1_000_000_000) as u32;
    if let Some(dt) = chrono::DateTime::from_timestamp(secs, nanos) {
        dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
    } else {
        format!("{}", ts_ns)
    }
}

// ─── Recompose UDF ───

#[derive(Debug)]
struct Recompose {
    signature: Signature,
}

impl Recompose {
    fn new() -> Self {
        // recompose(source_type, timestamp_ns, severity, host, process, message)
        Self {
            signature: Signature::exact(
                vec![
                    DataType::Utf8,  // source_type
                    DataType::Int64, // timestamp_ns
                    DataType::UInt8, // severity
                    DataType::Utf8,  // host
                    DataType::Utf8,  // process
                    DataType::Utf8,  // message
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Recompose {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        "recompose"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = row_count(&args.args);

        let source_type_arr = args.args[0].clone().into_array(n)?;
        let timestamp_arr = args.args[1].clone().into_array(n)?;
        let severity_arr = args.args[2].clone().into_array(n)?;
        let host_arr = args.args[3].clone().into_array(n)?;
        let process_arr = args.args[4].clone().into_array(n)?;
        let message_arr = args.args[5].clone().into_array(n)?;

        let timestamps = timestamp_arr
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "recompose: timestamp_ns must be Int64".into(),
                )
            })?;

        let severities = severity_arr
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "recompose: severity must be UInt8".into(),
                )
            })?;

        let mut builder = StringBuilder::with_capacity(n, n * 120);

        for i in 0..n {
            if timestamps.is_null(i) {
                builder.append_null();
                continue;
            }

            let source_type = get_string_value(&source_type_arr, i)
                .unwrap_or_else(|| "generic".to_string());
            let ts_ns = timestamps.value(i);
            let sev = severities.value(i);
            let host = get_string_value(&host_arr, i).unwrap_or_default();
            let process = get_string_value(&process_arr, i).unwrap_or_default();
            let message = get_string_value(&message_arr, i).unwrap_or_default();

            let ts_str = format_timestamp_ns(ts_ns);
            let sev_str = severity_label(sev);

            let line = match source_type.as_str() {
                "syslog_rfc5424" => {
                    // RFC 5424: <priority> timestamp host process: message
                    let priority = (sev as u16) + 8; // facility=1 (user) × 8 + severity
                    format!("<{}> {} {} {}: {}", priority, ts_str, host, process, message)
                }
                "syslog_rfc3164" | "syslog" => {
                    // RFC 3164: timestamp host process: message
                    format!("{} {} {}: {}", ts_str, host, process, message)
                }
                "json_app" | "json" => {
                    // JSON: {"ts":"...","level":"...","host":"...","process":"...","msg":"..."}
                    format!(
                        r#"{{"ts":"{}","level":"{}","host":"{}","service":"{}","msg":"{}"}}"#,
                        ts_str, sev_str, host, process, message
                    )
                }
                "container_cri" | "container_logs" | "cri" => {
                    // CRI: timestamp stdout F message
                    format!("{} stdout F {}", ts_str, message)
                }
                _ => {
                    // Generic fallback: timestamp SEVERITY host process: message
                    format!("{} {} {} {}: {}", ts_str, sev_str, host, process, message)
                }
            };

            builder.append_value(&line);
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

/// Register the `recompose` UDF.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(Recompose::new()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::*;

    async fn setup_ctx() -> SessionContext {
        let ctx = SessionContext::new();
        register(&ctx);
        ctx
    }

    #[tokio::test]
    async fn test_recompose_syslog_rfc5424() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql(
                "SELECT recompose(
                    'syslog_rfc5424',
                    CAST(1743678922483000000 AS BIGINT),
                    CAST(4 AS TINYINT UNSIGNED),
                    'gw-west-03',
                    'authd',
                    'Failed to validate token for user u-9842'
                ) AS raw_line",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let line = arr.value(0);

        assert!(line.contains("gw-west-03"), "Should contain host: {}", line);
        assert!(line.contains("authd"), "Should contain process: {}", line);
        assert!(
            line.contains("Failed to validate token"),
            "Should contain message: {}",
            line
        );
        assert!(line.starts_with("<"), "RFC5424 should start with <priority>");
    }

    #[tokio::test]
    async fn test_recompose_json_app() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql(
                "SELECT recompose(
                    'json_app',
                    CAST(1743678922483000000 AS BIGINT),
                    CAST(4 AS TINYINT UNSIGNED),
                    'gateway-01',
                    'auth-svc',
                    'Token validation failed'
                ) AS raw_line",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let line = arr.value(0);

        assert!(line.starts_with("{"), "JSON should start with {{: {}", line);
        assert!(line.contains("\"level\":\"ERROR\""), "Should have ERROR level: {}", line);
        assert!(
            line.contains("\"msg\":\"Token validation failed\""),
            "Should contain message: {}",
            line
        );
    }

    #[tokio::test]
    async fn test_recompose_cri_format() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql(
                "SELECT recompose(
                    'container_cri',
                    CAST(1743678922483000000 AS BIGINT),
                    CAST(2 AS TINYINT UNSIGNED),
                    'node-01',
                    'kubelet',
                    'Request processed in 42ms'
                ) AS raw_line",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let line = arr.value(0);

        assert!(
            line.contains("stdout F"),
            "CRI should have 'stdout F': {}",
            line
        );
        assert!(
            line.contains("Request processed"),
            "Should contain message: {}",
            line
        );
    }

    #[tokio::test]
    async fn test_recompose_custom_falls_to_generic() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql(
                "SELECT recompose(
                    'custom_device',
                    CAST(1743678922483000000 AS BIGINT),
                    CAST(3 AS TINYINT UNSIGNED),
                    'router-01',
                    'ospfd',
                    'Neighbor 10.0.0.2 down'
                ) AS raw_line",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let line = arr.value(0);

        assert!(line.contains("WARN"), "Generic should include severity label: {}", line);
        assert!(line.contains("router-01"), "Should contain host: {}", line);
        assert!(line.contains("Neighbor 10.0.0.2 down"), "Should contain message: {}", line);
    }

    #[tokio::test]
    async fn test_recompose_null_timestamp_returns_null() {
        let ctx = setup_ctx().await;

        let result = ctx
            .sql(
                "SELECT recompose(
                    'syslog',
                    CAST(NULL AS BIGINT),
                    CAST(2 AS TINYINT UNSIGNED),
                    'host',
                    'proc',
                    'msg'
                ) AS raw_line",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let arr = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(arr.is_null(0), "Null timestamp should produce null output");
    }
}
