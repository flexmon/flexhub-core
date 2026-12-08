use anyhow::Result;
use arrow::array::*;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use dashmap::DashMap;
use std::sync::Arc;
use tracing::{debug, trace, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::engine::stages::direct_state_update::batch_event_secs;

/// Slot window state update stage — mini-window aggregation with timeout.
///
/// Collects records sharing (key_columns, epoch_field) and fires within timeout.
/// Performs power averaging for SINR and standard averaging for bits_per_sym.
/// Updates shared state per key but does NOT emit output records.
pub struct SlotWindowStateUpdateStage {
    pub target_table: Option<String>,
    pub key_columns: Vec<String>,
    pub epoch_field: String,
    pub window_timeout_ms: u64,
    pub aggregations: Vec<SlotAggregation>,
    pub state: Arc<DashMap<String, SlotState>>,
}

#[derive(Clone)]
pub struct SlotAggregation {
    pub field: String,
    pub operation: String,  // "power_avg", "avg", "sum", "min", "max"
    pub output: String,
    /// Rows that fail the filter are left out of this aggregation. Parsed once
    /// when the stage is built (`SlotFilter::parse`).
    pub filter: Option<SlotFilter>,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SlotState {
    pub values: std::collections::HashMap<String, f64>,
    /// Event-time of the most recent write to this entry, in epoch seconds.
    /// See `direct_state_update::StateRecord::last_seen_secs` for details.
    pub last_seen_secs: i64,
}

#[async_trait]
impl Stage for SlotWindowStateUpdateStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        debug!(
            "SlotWindowStateUpdate called table_name={:?} target_table={:?} rows={} state_size={}",
            input.table_name,
            self.target_table,
            input.batch.num_rows(),
            self.state.len()
        );

        // Target table filter
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target) {
                return Ok(vec![input]);
            }
        }

        // Process batch and update state
        self.update_state(&input.batch)?;

        // Do NOT emit output — state-only stage
        Ok(vec![])
    }

    fn name(&self) -> &str { "slot_window_state_update" }
}

impl SlotWindowStateUpdateStage {
    fn update_state(&self, batch: &RecordBatch) -> Result<()> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        // ✅ Pre-resolve key column indices ONCE
        let mut key_indices = Vec::with_capacity(self.key_columns.len());
        for col in &self.key_columns {
            key_indices.push(batch.schema().index_of(col)?);
        }

        // ✅ Pre-resolve epoch column index ONCE
        let _epoch_idx = batch.schema().index_of(&self.epoch_field)?;

        // Stamp once per batch for TTL bookkeeping.
        let batch_secs = batch_event_secs(batch);

        // Build keys for each row
        let mut keys = Vec::with_capacity(num_rows);
        for row_idx in 0..num_rows {
            let mut key_parts = Vec::with_capacity(self.key_columns.len());
            for &col_idx in &key_indices {
                let col = batch.column(col_idx);
                let val = extract_string_value(col, row_idx);
                key_parts.push(val);
            }
            keys.push(key_parts.join(":"));
        }

        // Process each aggregation
        for agg in &self.aggregations {
            // ✅ Pre-resolve field column index ONCE
            let field_idx = batch.schema().index_of(&agg.field)?;
            let field_col = batch.column(field_idx);

            // ✅ Pre-downcast ONCE
            let field_arr = field_col.as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| anyhow::anyhow!("Field '{}' must be Float64", agg.field))?;

            // Apply filter if present
            let row_mask = if let Some(ref filter) = agg.filter {
                filter.mask(batch)?
            } else {
                vec![true; num_rows]
            };

            // Group by key and collect values
            let mut grouped: std::collections::HashMap<String, Vec<f64>> = std::collections::HashMap::new();
            let mut null_count = 0usize;
            let mut filtered_count = 0usize;
            let mut valid_count = 0usize;
            let mut zero_count = 0usize;
            for (row_idx, key) in keys.iter().enumerate() {
                if !row_mask[row_idx] {
                    filtered_count += 1;
                } else if field_arr.is_null(row_idx) {
                    null_count += 1;
                } else {
                    let v = field_arr.value(row_idx);
                    if v == 0.0 { zero_count += 1; } else { valid_count += 1; }
                    grouped.entry(key.clone())
                        .or_insert_with(Vec::new)
                        .push(v);
                }
            }
            debug!(
                "Slot agg batch field={} output={} total_rows={} valid={} zero={} null={} filtered={}",
                agg.field, agg.output, num_rows, valid_count, zero_count, null_count, filtered_count
            );

            // Compute aggregation and update state
            for (key, values) in grouped {
                if values.is_empty() {
                    continue;
                }

                let aggregated_value = match agg.operation.as_str() {
                    "power_avg" => power_average(&values),
                    "avg" => values.iter().sum::<f64>() / values.len() as f64,
                    "sum" => values.iter().sum::<f64>(),
                    "min" => values.iter().cloned().fold(f64::INFINITY, f64::min),
                    "max" => values.iter().cloned().fold(f64::NEG_INFINITY, f64::max),
                    _ => {
                        warn!("Unknown aggregation operation: {}", agg.operation);
                        continue;
                    }
                };

                // Update state
                let is_new = !self.state.contains_key(&key);
                self.state.entry(key.clone()).and_modify(|state| {
                    state.values.insert(agg.output.clone(), aggregated_value);
                    if batch_secs > state.last_seen_secs {
                        state.last_seen_secs = batch_secs;
                    }
                }).or_insert_with(|| {
                    let mut values = std::collections::HashMap::new();
                    values.insert(agg.output.clone(), aggregated_value);
                    SlotState {
                        values,
                        last_seen_secs: batch_secs,
                    }
                });

                // Per-key, so trace only.
                if is_new || aggregated_value != 0.0 {
                    trace!(
                        "Slot state update key={:?} field={} value={:.2} is_new={} state_size={}",
                        key, agg.output, aggregated_value, is_new, self.state.len()
                    );
                }
            }
        }

        Ok(())
    }
}

/// Power averaging: 10*log10(mean(10^(sinr/10)))
fn power_average(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let linear_avg = values.iter()
        .map(|&sinr_db| 10_f64.powf(sinr_db / 10.0))
        .sum::<f64>() / values.len() as f64;
    10.0 * linear_avg.log10()
}

/// Extract string value from any Arrow array type at given row index.
fn extract_string_value(col: &Arc<dyn arrow::array::Array>, row_idx: usize) -> String {
    use arrow::datatypes::DataType;

    if col.is_null(row_idx) {
        return "null".to_string();
    }

    match col.data_type() {
        DataType::Utf8 => {
            col.as_any().downcast_ref::<StringArray>().unwrap().value(row_idx).to_string()
        }
        DataType::Int64 => {
            col.as_any().downcast_ref::<Int64Array>().unwrap().value(row_idx).to_string()
        }
        DataType::Int32 => {
            col.as_any().downcast_ref::<Int32Array>().unwrap().value(row_idx).to_string()
        }
        DataType::Float64 => {
            col.as_any().downcast_ref::<Float64Array>().unwrap().value(row_idx).to_string()
        }
        _ => format!("<unsupported:{:?}>", col.data_type()),
    }
}

/// Row filter for a slot aggregation: conditions joined by `AND`.
///
/// Supported conditions:
/// - `col > n`, `col >= n`, `col < n`, `col <= n` (numeric column)
/// - `col IN ('a', 'b')`, `col NOT IN ('a', 'b')` (string column)
/// - `col LIKE '%x%'`, `col NOT LIKE '%x%'` (string column, `%` wildcards)
///
/// Keywords are case-insensitive. A NULL value fails every condition (SQL
/// semantics), so the row is left out. Example — skip SPDB's excluded slots:
/// `sinr_db > -15.0 AND mod_code_pt NOT LIKE '%invalid%' AND mod_code_pt NOT IN ('rlm_bpsk_3_8_sf_6')`
#[derive(Clone, Debug, PartialEq)]
pub struct SlotFilter {
    pub conditions: Vec<SlotCondition>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SlotCondition {
    Compare { column: String, op: CompareOp, value: f64 },
    In { column: String, values: Vec<String>, negated: bool },
    Like { column: String, pattern: String, negated: bool },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum CompareOp { Gt, Ge, Lt, Le }

impl SlotFilter {
    /// Parse a filter expression. Anything outside the supported grammar is an
    /// error, so a mistyped filter stops the pipeline at startup instead of
    /// silently letting every row through.
    pub fn parse(expr: &str) -> Result<Self> {
        let parts = split_and(expr);
        if parts.iter().all(|p| p.trim().is_empty()) {
            anyhow::bail!("empty filter");
        }
        let conditions = parts
            .iter()
            .map(|p| parse_condition(p.trim()))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { conditions })
    }

    /// One bool per row: true when the row passes every condition.
    pub fn mask(&self, batch: &RecordBatch) -> Result<Vec<bool>> {
        use arrow::datatypes::DataType;
        let mut mask = vec![true; batch.num_rows()];
        for cond in &self.conditions {
            match cond {
                SlotCondition::Compare { column, op, value } => {
                    let col = arrow::compute::cast(filter_column(batch, column)?, &DataType::Float64)?;
                    let arr = col.as_any().downcast_ref::<Float64Array>()
                        .ok_or_else(|| anyhow::anyhow!("filter column '{}' is not numeric", column))?;
                    for (i, keep) in mask.iter_mut().enumerate() {
                        if *keep {
                            *keep = !arr.is_null(i) && match op {
                                CompareOp::Gt => arr.value(i) > *value,
                                CompareOp::Ge => arr.value(i) >= *value,
                                CompareOp::Lt => arr.value(i) < *value,
                                CompareOp::Le => arr.value(i) <= *value,
                            };
                        }
                    }
                }
                SlotCondition::In { column, values, negated } => {
                    let col = arrow::compute::cast(filter_column(batch, column)?, &DataType::Utf8)?;
                    let arr = col.as_any().downcast_ref::<StringArray>()
                        .ok_or_else(|| anyhow::anyhow!("filter column '{}' is not a string", column))?;
                    for (i, keep) in mask.iter_mut().enumerate() {
                        if *keep {
                            *keep = !arr.is_null(i) && (values.iter().any(|v| v == arr.value(i)) != *negated);
                        }
                    }
                }
                SlotCondition::Like { column, pattern, negated } => {
                    let col = arrow::compute::cast(filter_column(batch, column)?, &DataType::Utf8)?;
                    let arr = col.as_any().downcast_ref::<StringArray>()
                        .ok_or_else(|| anyhow::anyhow!("filter column '{}' is not a string", column))?;
                    for (i, keep) in mask.iter_mut().enumerate() {
                        if *keep {
                            *keep = !arr.is_null(i) && (like_match(pattern, arr.value(i)) != *negated);
                        }
                    }
                }
            }
        }
        Ok(mask)
    }
}

fn filter_column<'a>(batch: &'a RecordBatch, column: &str) -> Result<&'a ArrayRef> {
    let idx = batch.schema().index_of(column)
        .map_err(|_| anyhow::anyhow!("filter column '{}' not found in batch", column))?;
    Ok(batch.column(idx))
}

/// Split on `AND` keywords that are outside single quotes.
fn split_and(expr: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_quote = false;
    let chars: Vec<char> = expr.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            in_quote = !in_quote;
        }
        let at_and = !in_quote
            && (i == 0 || chars[i - 1].is_whitespace())
            && i + 3 < chars.len()
            && chars[i..i + 3].iter().collect::<String>().eq_ignore_ascii_case("and")
            && chars[i + 3].is_whitespace();
        if at_and {
            parts.push(std::mem::take(&mut current));
            i += 3;
            continue;
        }
        current.push(c);
        i += 1;
    }
    parts.push(current);
    parts
}

fn parse_condition(cond: &str) -> Result<SlotCondition> {
    let col_len = cond
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .unwrap_or(cond.len());
    let column = cond[..col_len].to_string();
    if column.is_empty() {
        anyhow::bail!("filter condition '{}' must start with a column name", cond);
    }
    let rest = cond[col_len..].trim_start();
    let upper = rest.to_ascii_uppercase();

    for (kw, op) in [(">=", CompareOp::Ge), ("<=", CompareOp::Le), (">", CompareOp::Gt), ("<", CompareOp::Lt)] {
        if let Some(num) = rest.strip_prefix(kw) {
            let value: f64 = num.trim().parse()
                .map_err(|_| anyhow::anyhow!("filter condition '{}': '{}' is not a number", cond, num.trim()))?;
            return Ok(SlotCondition::Compare { column, op, value });
        }
    }
    for (kw, negated) in [("NOT IN", true), ("IN", false)] {
        if keyword_prefix(&upper, kw) {
            let values = parse_string_list(rest[kw.len()..].trim())
                .map_err(|e| anyhow::anyhow!("filter condition '{}': {}", cond, e))?;
            return Ok(SlotCondition::In { column, values, negated });
        }
    }
    for (kw, negated) in [("NOT LIKE", true), ("LIKE", false)] {
        if keyword_prefix(&upper, kw) {
            let pattern = parse_quoted(rest[kw.len()..].trim())
                .map_err(|e| anyhow::anyhow!("filter condition '{}': {}", cond, e))?;
            return Ok(SlotCondition::Like { column, pattern, negated });
        }
    }
    anyhow::bail!(
        "unsupported filter condition '{}' (use >, >=, <, <=, IN, NOT IN, LIKE or NOT LIKE)",
        cond
    )
}

/// `upper` starts with keyword `kw` followed by whitespace or `(` / `'`.
fn keyword_prefix(upper: &str, kw: &str) -> bool {
    upper.starts_with(kw)
        && upper[kw.len()..].chars().next().map_or(false, |c| c.is_whitespace() || c == '(' || c == '\'')
}

/// `'text'` → `text`; the whole input must be one quoted string.
fn parse_quoted(s: &str) -> std::result::Result<String, String> {
    let inner = s.strip_prefix('\'').and_then(|x| x.strip_suffix('\''))
        .ok_or_else(|| format!("expected a single-quoted string, got '{}'", s))?;
    if inner.contains('\'') {
        return Err(format!("unexpected quote in '{}'", s));
    }
    Ok(inner.to_string())
}

/// `('a', 'b')` → `["a", "b"]`.
fn parse_string_list(s: &str) -> std::result::Result<Vec<String>, String> {
    let inner = s.strip_prefix('(').and_then(|x| x.strip_suffix(')'))
        .ok_or_else(|| format!("expected a parenthesised list, got '{}'", s))?;
    let values = inner.split(',').map(|v| parse_quoted(v.trim())).collect::<std::result::Result<Vec<_>, _>>()?;
    if values.is_empty() {
        return Err("empty list".to_string());
    }
    Ok(values)
}

/// SQL LIKE with `%` wildcards only.
fn like_match(pattern: &str, value: &str) -> bool {
    let parts: Vec<&str> = pattern.split('%').collect();
    if parts.len() == 1 {
        return pattern == value;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !value.starts_with(first) {
        return false;
    }
    let mut pos = first.len();
    for mid in &parts[1..parts.len() - 1] {
        match value[pos..].find(mid) {
            Some(off) => pos += off + mid.len(),
            None => return false,
        }
    }
    value.len() >= pos + last.len() && value[pos..].ends_with(last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    #[test]
    fn test_power_average() {
        // power_avg of SINR(dB): convert each to linear (10^(v/10)), arithmetic-
        // mean those, then 10*log10 back. For v=[10, 20, 30]:
        //   linear = [10, 100, 1000], mean = 370, 10*log10(370) ≈ 25.68 dB.
        // Power average is dominated by the largest value, so it sits above the
        // arithmetic mean of the inputs (20.0), NOT between geometric and arithmetic.
        let values = vec![10.0, 20.0, 30.0];
        let result = power_average(&values);
        assert!((result - 25.682).abs() < 0.01, "expected ~25.68 dB, got {}", result);
    }

    #[tokio::test]
    async fn test_slot_window_state_update() {
        let state = Arc::new(DashMap::new());

        let stage = SlotWindowStateUpdateStage {
            target_table: None,
            key_columns: vec!["macaddr".to_string(), "bsid".to_string()],
            epoch_field: "timestamp".to_string(),
            window_timeout_ms: 1000,
            aggregations: vec![
                SlotAggregation {
                    field: "sinr_db".to_string(),
                    operation: "power_avg".to_string(),
                    output: "fl_sinr".to_string(),
                    filter: Some(SlotFilter::parse("sinr_db > -15.0").unwrap()),
                },
            ],
            state: state.clone(),
        };

        // Create test batch
        let schema = Arc::new(Schema::new(vec![
            Field::new("macaddr", DataType::Utf8, false),
            Field::new("bsid", DataType::Utf8, false),
            Field::new("timestamp", DataType::Int64, false),
            Field::new("sinr_db", DataType::Float64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["aa:bb:cc", "aa:bb:cc"])),
                Arc::new(StringArray::from(vec!["bsid1", "bsid1"])),
                Arc::new(Int64Array::from(vec![1000, 1000])),
                Arc::new(Float64Array::from(vec![10.0, 20.0])),
            ],
        ).unwrap();

        let input = StageBatch {
            table_name: None,
            batch,
            epoch: 0,
        };

        let ctx = StageContext::test_default();

        let result = stage.process(input, &ctx).await.unwrap();

        // Should not emit output
        assert_eq!(result.len(), 0);

        // Check state was updated
        let key = "aa:bb:cc:bsid1";
        assert!(state.contains_key(key));
        let state_val = state.get(key).unwrap();
        assert!(state_val.values.contains_key("fl_sinr"));
    }

    fn slot_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("mac_addr", DataType::Utf8, false),
            Field::new("bsid", DataType::Utf8, false),
            Field::new("sinr_db", DataType::Float64, true),
            Field::new("mod_code_pt", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(vec!["m1"; 6])),
            Arc::new(StringArray::from(vec!["b1"; 6])),
            Arc::new(Float64Array::from(vec![Some(10.0), Some(2.0), Some(-20.0), Some(8.0), None, Some(5.0)])),
            Arc::new(StringArray::from(vec![
                Some("rlm_8psk_2_3"), Some("rlm_bpsk_3_8_sf_6"), Some("rlm_qpsk_3_4"),
                Some("rl_invalid_mcp"), Some("rlm_qpsk_1_2"), None,
            ])),
        ]).unwrap()
    }

    #[test]
    fn filter_spdb_slot_skip() {
        // SPDB skips invalid codes, the spread-factor codes and SINR <= -15 dB.
        let f = SlotFilter::parse(
            "sinr_db > -15.0 AND mod_code_pt NOT LIKE '%invalid%' and mod_code_pt NOT IN ('rlm_bpsk_3_8_sf6', 'rlm_bpsk_3_8_sf_6')",
        ).unwrap();
        assert_eq!(f.conditions.len(), 3);
        // rows: keep, sf_6, low sinr, invalid, null sinr, null mod code
        assert_eq!(f.mask(&slot_batch()).unwrap(), vec![true, false, false, false, false, false]);
    }

    #[test]
    fn filter_conditions_each_form() {
        let b = slot_batch();
        let m = |e: &str| SlotFilter::parse(e).unwrap().mask(&b).unwrap();
        assert_eq!(m("sinr_db > 5"), vec![true, false, false, true, false, false]);
        assert_eq!(m("sinr_db >= 5"), vec![true, false, false, true, false, true]);
        assert_eq!(m("sinr_db < 5"), vec![false, true, true, false, false, false]);
        assert_eq!(m("sinr_db <= -20"), vec![false, false, true, false, false, false]);
        assert_eq!(m("mod_code_pt IN ('rlm_qpsk_3_4', 'rlm_qpsk_1_2')"), vec![false, false, true, false, true, false]);
        assert_eq!(m("mod_code_pt like 'rlm_%'"), vec![true, true, true, false, true, false]);
        assert_eq!(m("mod_code_pt LIKE '%_3_4'"), vec![false, false, true, false, false, false]);
        // NULL fails NOT IN / NOT LIKE as well (SQL semantics).
        assert_eq!(m("mod_code_pt NOT IN ('x')"), vec![true, true, true, true, true, false]);
        assert_eq!(m("sinr_db>-15.0"), vec![true, true, false, true, false, true]);
    }

    #[test]
    fn filter_quoted_and_is_not_a_separator() {
        let f = SlotFilter::parse("mod_code_pt IN ('a AND b', 'c')").unwrap();
        assert_eq!(f.conditions, vec![SlotCondition::In {
            column: "mod_code_pt".into(), values: vec!["a AND b".into(), "c".into()], negated: false,
        }]);
    }

    #[test]
    fn filter_rejects_unsupported_syntax() {
        for bad in [
            "", "sinr_db = 5", "sinr_db > abc", "sinr_db > -15 OR mod_code_pt IN ('a')",
            "mod_code_pt NOT IN 'a'", "mod_code_pt IN ()", "mod_code_pt LIKE invalid", "> 5",
            "sinr_db > -15 AND",
        ] {
            assert!(SlotFilter::parse(bad).is_err(), "expected parse error for {:?}", bad);
        }
    }

    #[test]
    fn filter_missing_column_errors() {
        let f = SlotFilter::parse("no_such_col > 1").unwrap();
        assert!(f.mask(&slot_batch()).is_err());
    }

    #[test]
    fn like_match_wildcards() {
        assert!(like_match("%invalid%", "fl_invalid"));
        assert!(like_match("%invalid%", "invalid"));
        assert!(!like_match("%invalid%", "fl_qpsk_1_2"));
        assert!(like_match("abc", "abc"));
        assert!(!like_match("abc", "abcd"));
        assert!(like_match("a%c", "abbbc"));
        assert!(!like_match("a%c", "abbb"));
        assert!(like_match("%", ""));
        assert!(!like_match("ab%ba", "aba"));
    }
}
