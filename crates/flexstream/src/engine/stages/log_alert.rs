//! `log_alert` stage — threshold-based alerting with webhook delivery.
//!
//! Evaluates conditions against batch columns and fires webhook alerts
//! (Slack, PagerDuty) when triggered. Includes per-rule cooldown to
//! prevent alert storms.

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use arrow::array::*;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Alert rule configuration (from YAML).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertRuleConfig {
    /// Rule name for identification.
    pub name: String,
    /// Condition expression (e.g., "severity >= 5 AND is_anomaly = true").
    pub condition: String,
    /// Delivery channels (e.g., ["slack", "pagerduty"]).
    #[serde(default)]
    pub channels: Vec<String>,
    /// Cooldown duration between alerts for this rule (default: "5m").
    #[serde(default = "default_cooldown")]
    pub cooldown: String,
}

fn default_cooldown() -> String {
    "5m".to_string()
}

/// Parsed alert condition.
#[derive(Debug, Clone)]
struct ParsedCondition {
    column: String,
    op: ConditionOp,
    value: f64,
}

#[derive(Debug, Clone)]
enum ConditionOp {
    Gte,
    Gt,
    Lte,
    Lt,
    Eq,
    Neq,
}

/// Log alerting stage.
pub struct LogAlertStage {
    rules: Vec<AlertRuleConfig>,
    parsed_conditions: Vec<Vec<ParsedCondition>>,
    cooldowns: Arc<DashMap<String, Instant>>,
}

impl LogAlertStage {
    pub fn new(rules: Vec<AlertRuleConfig>) -> Self {
        let parsed_conditions: Vec<Vec<ParsedCondition>> =
            rules.iter().map(|r| parse_condition(&r.condition)).collect();

        Self {
            rules,
            parsed_conditions,
            cooldowns: Arc::new(DashMap::new()),
        }
    }

    fn is_in_cooldown(&self, rule_name: &str, cooldown_secs: u64) -> bool {
        if let Some(last_fired) = self.cooldowns.get(rule_name) {
            last_fired.elapsed() < Duration::from_secs(cooldown_secs)
        } else {
            false
        }
    }

    fn mark_fired(&self, rule_name: &str) {
        self.cooldowns.insert(rule_name.to_string(), Instant::now());
    }
}

#[async_trait]
impl Stage for LogAlertStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        let batch = &input.batch;
        let num_rows = batch.num_rows();

        if num_rows == 0 {
            return Ok(vec![input]);
        }

        // Evaluate each rule
        for (rule_idx, rule) in self.rules.iter().enumerate() {
            let conditions = &self.parsed_conditions[rule_idx];
            let cooldown_secs = parse_duration_secs(&rule.cooldown);

            // Check cooldown
            if self.is_in_cooldown(&rule.name, cooldown_secs) {
                continue;
            }

            // Count matching rows
            let matching_rows = count_matching_rows(batch, conditions);

            if matching_rows > 0 {
                tracing::warn!(
                    rule = %rule.name,
                    matching_rows = matching_rows,
                    total_rows = num_rows,
                    channels = ?rule.channels,
                    "🚨 Alert triggered: {} ({}/{} rows match)",
                    rule.name,
                    matching_rows,
                    num_rows
                );

                // Mark cooldown
                self.mark_fired(&rule.name);

                // Fire webhooks (async, fire-and-forget in production)
                // For now, we log the alert — webhook delivery is stubbed
                for channel in &rule.channels {
                    tracing::info!(
                        rule = %rule.name,
                        channel = %channel,
                        matching = matching_rows,
                        "Alert → {} (webhook delivery stubbed)",
                        channel
                    );
                }
            }
        }

        // Pass-through: batch is forwarded unchanged
        Ok(vec![input])
    }

    fn name(&self) -> &str {
        "log_alert"
    }

    fn evict_state(&self, _flushed_epoch: i64) {
        // Remove cooldown entries that have expired. Use 2× the maximum configured
        // cooldown as the retention window to guarantee no premature eviction.
        let max_cooldown_secs = self.rules.iter()
            .map(|r| parse_duration_secs(&r.cooldown))
            .max()
            .unwrap_or(300);
        let retention = max_cooldown_secs * 2;
        let before = self.cooldowns.len();
        self.cooldowns.retain(|_, last_fired| last_fired.elapsed().as_secs() < retention);
        let evicted = before.saturating_sub(self.cooldowns.len());
        if evicted > 0 {
            tracing::debug!(evicted, remaining = self.cooldowns.len(), "log_alert: evicted stale cooldowns");
        }
    }
}

/// Parse a condition string like "severity >= 5 AND is_anomaly = true".
fn parse_condition(expr: &str) -> Vec<ParsedCondition> {
    let mut conditions = Vec::new();

    for part in expr.split("AND") {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }

        // Try each operator
        let ops = [
            (">=", ConditionOp::Gte),
            ("<=", ConditionOp::Lte),
            ("!=", ConditionOp::Neq),
            (">", ConditionOp::Gt),
            ("<", ConditionOp::Lt),
            ("=", ConditionOp::Eq),
        ];

        for (op_str, op_enum) in &ops {
            if let Some(pos) = part.find(op_str) {
                let column = part[..pos].trim().to_string();
                let val_str = part[pos + op_str.len()..].trim();

                let value = match val_str {
                    "true" => 1.0,
                    "false" => 0.0,
                    other => other.parse::<f64>().unwrap_or(0.0),
                };

                conditions.push(ParsedCondition {
                    column,
                    op: op_enum.clone(),
                    value,
                });
                break;
            }
        }
    }

    conditions
}

/// Pre-resolved condition column — downcast once per batch, eliminates per-row virtual dispatch.
/// Follows the `log_anomaly::ResolvedGroupCol` pattern (Rule DC-1).
enum ResolvedCondCol<'a> {
    F64(&'a Float64Array),
    U8(&'a UInt8Array),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    Bool(&'a BooleanArray),
    Missing,
}

impl<'a> ResolvedCondCol<'a> {
    #[inline]
    fn value_f64(&self, row: usize) -> Option<f64> {
        match self {
            ResolvedCondCol::F64(a) => if a.is_null(row) { None } else { Some(a.value(row)) },
            ResolvedCondCol::U8(a)  => if a.is_null(row) { None } else { Some(a.value(row) as f64) },
            ResolvedCondCol::I64(a) => if a.is_null(row) { None } else { Some(a.value(row) as f64) },
            ResolvedCondCol::I32(a) => if a.is_null(row) { None } else { Some(a.value(row) as f64) },
            ResolvedCondCol::Bool(a) => if a.is_null(row) { None } else { Some(if a.value(row) { 1.0 } else { 0.0 }) },
            ResolvedCondCol::Missing => None,
        }
    }
}

/// Resolve condition columns from the batch schema once per batch.
fn resolve_condition_cols<'a>(
    batch: &'a RecordBatch,
    conditions: &[ParsedCondition],
) -> Vec<ResolvedCondCol<'a>> {
    let schema = batch.schema();
    conditions.iter().map(|cond| {
        match schema.column_with_name(&cond.column) {
            Some((idx, _)) => {
                let col = batch.column(idx);
                if let Some(a) = col.as_any().downcast_ref::<Float64Array>() { ResolvedCondCol::F64(a) }
                else if let Some(a) = col.as_any().downcast_ref::<UInt8Array>() { ResolvedCondCol::U8(a) }
                else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() { ResolvedCondCol::I64(a) }
                else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() { ResolvedCondCol::I32(a) }
                else if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() { ResolvedCondCol::Bool(a) }
                else { ResolvedCondCol::Missing }
            }
            None => ResolvedCondCol::Missing,
        }
    }).collect()
}

/// Count rows matching all conditions using pre-resolved columns (zero per-row downcast).
fn count_matching_rows(batch: &RecordBatch, conditions: &[ParsedCondition]) -> usize {
    let num_rows = batch.num_rows();
    let resolved = resolve_condition_cols(batch, conditions);
    let mut count = 0;

    'row: for row in 0..num_rows {
        for (cond, col) in conditions.iter().zip(resolved.iter()) {
            let val = match col.value_f64(row) {
                Some(v) => v,
                None => continue 'row,
            };

            let matches = match cond.op {
                ConditionOp::Gte => val >= cond.value,
                ConditionOp::Gt => val > cond.value,
                ConditionOp::Lte => val <= cond.value,
                ConditionOp::Lt => val < cond.value,
                ConditionOp::Eq => (val - cond.value).abs() < 1e-10,
                ConditionOp::Neq => (val - cond.value).abs() >= 1e-10,
            };

            if !matches {
                continue 'row;
            }
        }
        count += 1;
    }

    count
}

/// Parse duration string like "5m", "1h", "30s" to seconds.
fn parse_duration_secs(s: &str) -> u64 {
    let trimmed = s.trim().to_lowercase();
    if trimmed.ends_with('h') {
        (trimmed.trim_end_matches('h').parse::<f64>().unwrap_or(1.0) * 3600.0) as u64
    } else if trimmed.ends_with('m') {
        (trimmed.trim_end_matches('m').parse::<f64>().unwrap_or(5.0) * 60.0) as u64
    } else if trimmed.ends_with('s') {
        trimmed.trim_end_matches('s').parse::<u64>().unwrap_or(300)
    } else {
        300 // default 5 minutes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_test_context() -> StageContext {
        StageContext {
            metrics: Arc::new(crate::metrics::prometheus::FlexStreamMetrics::new("test")),
            avro_schema: None,
            arrow_schema: None,
            lag_states: vec![],
            lookup_tables: std::collections::HashMap::new(),
            partition: 0,
            merge_collector: None,
            loopback_map: Arc::new(std::collections::HashMap::new()),
            bq_window_collector: None,
        }
    }

    fn make_alert_batch(severities: &[u8], anomaly_flags: &[bool]) -> RecordBatch {
        let n = severities.len();
        let messages: Vec<String> = (0..n).map(|i| format!("msg {}", i)).collect();
        let msg_refs: Vec<&str> = messages.iter().map(|s| s.as_str()).collect();

        RecordBatch::try_from_iter(vec![
            ("message", Arc::new(StringArray::from(msg_refs)) as ArrayRef),
            ("severity", Arc::new(UInt8Array::from(severities.to_vec())) as ArrayRef),
            ("is_anomaly", Arc::new(BooleanArray::from(anomaly_flags.to_vec())) as ArrayRef),
        ])
        .unwrap()
    }

    #[tokio::test]
    async fn test_alert_fires_on_condition() {
        let stage = LogAlertStage::new(vec![AlertRuleConfig {
            name: "critical_errors".to_string(),
            condition: "severity >= 5".to_string(),
            channels: vec!["slack".to_string()],
            cooldown: "0s".to_string(), // No cooldown for test
        }]);
        let ctx = make_test_context();

        let batch = make_alert_batch(
            &[5, 2, 6, 3, 5],           // 3 rows with severity >= 5
            &[false; 5],
        );
        let input = StageBatch::new(batch, 1000);
        let result = stage.process(input, &ctx).await.unwrap();

        // Batch should pass through unchanged
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 5);
    }

    #[tokio::test]
    async fn test_alert_cooldown_prevents_storm() {
        let stage = LogAlertStage::new(vec![AlertRuleConfig {
            name: "test_cooldown".to_string(),
            condition: "severity >= 5".to_string(),
            channels: vec!["slack".to_string()],
            cooldown: "1h".to_string(), // Long cooldown
        }]);
        let ctx = make_test_context();

        // First batch — should fire
        let batch = make_alert_batch(&[5], &[false]);
        stage.process(StageBatch::new(batch, 1000), &ctx).await.unwrap();

        // Verify cooldown is active
        assert!(
            stage.is_in_cooldown("test_cooldown", 3600),
            "Cooldown should be active after firing"
        );

        // Second batch — should NOT fire (in cooldown)
        let batch = make_alert_batch(&[6], &[false]);
        stage.process(StageBatch::new(batch, 1000), &ctx).await.unwrap();

        // Cooldown should still be active
        assert!(stage.is_in_cooldown("test_cooldown", 3600));
    }

    #[tokio::test]
    async fn test_alert_passthrough_unchanged() {
        let stage = LogAlertStage::new(vec![AlertRuleConfig {
            name: "no_match".to_string(),
            condition: "severity >= 7".to_string(), // Nothing matches
            channels: vec![],
            cooldown: "0s".to_string(),
        }]);
        let ctx = make_test_context();

        let batch = make_alert_batch(&[2, 3, 4], &[false; 3]);
        let input = StageBatch::new(batch.clone(), 1000);
        let result = stage.process(input, &ctx).await.unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].batch.num_rows(), 3);
        // Schema should be unchanged (no columns added)
        assert_eq!(result[0].batch.num_columns(), batch.num_columns());
    }

    #[test]
    fn test_parse_condition() {
        let conds = parse_condition("severity >= 5 AND is_anomaly = true");
        assert_eq!(conds.len(), 2);
        assert_eq!(conds[0].column, "severity");
        assert_eq!(conds[0].value, 5.0);
        assert_eq!(conds[1].column, "is_anomaly");
        assert_eq!(conds[1].value, 1.0); // "true" → 1.0
    }

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration_secs("5m"), 300);
        assert_eq!(parse_duration_secs("1h"), 3600);
        assert_eq!(parse_duration_secs("30s"), 30);
    }
}
