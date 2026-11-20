//! Per-key stateful LAG delta computation stage.
//!
//! Computes deltas between consecutive records per entity key.
//! When a `filter` is set, LAG is only applied to matching rows.
//! Non-matching rows get NULL deltas. If a prior LAG stage already
//! added delta columns (with the same names), this stage merges
//! its values into the existing columns — enabling mutually exclusive
//! filter-based forking (e.g., cid_type < 3 vs cid_type = 3).
//!
//! Performance: filter-based LAG uses **inline iteration** — no
//! intermediate RecordBatch copies from filter_record_batch.

use anyhow::Result;
use arrow::array::{Array, Float64Array, Int32Array, Int64Array, Int64Builder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use std::collections::HashSet;
use std::sync::Arc;

use crate::engine::stage::{Stage, StageBatch, StageContext};
use crate::transform::lag::LagState;

/// Compiled filter for row-level predicate evaluation.
/// Parsed once at stage construction — no per-batch string parsing.
#[derive(Debug, Clone)]
pub struct CompiledFilter {
    pub column: String,
    /// Optional transform applied to the column value before comparison
    /// (e.g., `LENGTH(col) >= 2` sets `column_modifier = Some(Length)`).
    pub column_modifier: Option<ColumnModifier>,
    pub op: CmpOp,
    pub value: i64,
    /// For string-typed columns: the string literal to compare against (Eq/Ne).
    /// When set, `value` is ignored and string semantics apply.
    pub string_value: Option<String>,
    /// For IN operator: set of string values to match against.
    /// Only populated when op == CmpOp::In.
    pub in_values: Option<HashSet<String>>,
    /// Additional AND conditions parsed from "cond1 AND cond2" filter strings.
    pub chain: Vec<CompiledFilter>,
}

#[derive(Debug, Clone, Copy)]
pub enum CmpOp {
    Lt, Le, Gt, Ge, Eq, Ne, IsNull, IsNotNull,
    /// IN operator for set membership: column IN ('val1', 'val2', ...)
    In,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnModifier {
    /// `LENGTH(col)` — number of bytes in the string value (UTF-8 byte length).
    /// For ASCII columns this matches char count; for multi-byte UTF-8, byte
    /// count is used (matches Flink SQL `LENGTH` for ASCII, differs for non-ASCII).
    Length,
}

/// Compare two i64 values using the given operator. Used by LENGTH()
/// evaluation paths where the LHS is a derived numeric and the RHS is `value`.
#[inline]
fn cmp_i64(op: CmpOp, lhs: i64, rhs: i64) -> bool {
    match op {
        CmpOp::Lt => lhs < rhs,
        CmpOp::Le => lhs <= rhs,
        CmpOp::Gt => lhs > rhs,
        CmpOp::Ge => lhs >= rhs,
        CmpOp::Eq => lhs == rhs,
        CmpOp::Ne => lhs != rhs,
        CmpOp::IsNull | CmpOp::IsNotNull | CmpOp::In => false,
    }
}

/// Match `LENGTH(col)` (case-insensitive) and return the inner column name.
/// Returns None if the input is not a LENGTH wrapper.
fn parse_length_wrapper(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    if bytes.len() < 8 { return None; }
    if !s.ends_with(')') { return None; }
    let prefix = &s[..6];
    if !prefix.eq_ignore_ascii_case("LENGTH") { return None; }
    if bytes[6] != b'(' { return None; }
    let inner = &s[7..s.len() - 1];
    let trimmed = inner.trim();
    if trimmed.is_empty() { return None; }
    Some(trimmed)
}

impl CompiledFilter {
    /// Parse a filter string into a compiled filter.
    /// Supports AND chaining and `LENGTH(col)` on the LHS:
    ///   "a > 1"
    ///   "a > 1 AND b < 5"
    ///   "bsid IS NOT NULL AND LENGTH(bsid) >= 2"
    pub fn parse(filter: &str) -> Option<Self> {
        Self::parse_and_chain(filter.trim())
    }

    /// Parse "cond1 AND cond2 AND ..." into a base filter with `chain` populated.
    fn parse_and_chain(s: &str) -> Option<Self> {
        let mut parts = s.splitn(2, " AND ");
        let first = parts.next()?.trim();
        let mut base = Self::parse_single(first)?;
        if let Some(rest) = parts.next() {
            let mut tail = rest.trim();
            loop {
                let mut it = tail.splitn(2, " AND ");
                let part = it.next()?.trim();
                if let Some(cf) = Self::parse_single(part) {
                    base.chain.push(cf);
                }
                match it.next() {
                    Some(more) => tail = more.trim(),
                    None => break,
                }
            }
        }
        Some(base)
    }

    fn parse_single(filter: &str) -> Option<Self> {
        let (col_part, op, val_str) = if let Some(idx) = filter.find(" IS NOT NULL") {
            // IS NULL/NOT NULL paths don't support LENGTH wrapper (would be nonsensical).
            return Some(CompiledFilter { column: filter[..idx].trim().to_string(), column_modifier: None, op: CmpOp::IsNotNull, value: 0, string_value: None, in_values: None, chain: vec![] });
        } else if let Some(idx) = filter.find(" IS NULL") {
            return Some(CompiledFilter { column: filter[..idx].trim().to_string(), column_modifier: None, op: CmpOp::IsNull, value: 0, string_value: None, in_values: None, chain: vec![] });
        } else if let Some(in_idx) = filter.find(" IN (") {
            // IN operator: col IN ('val1', 'val2', ...)
            let col = filter[..in_idx].trim();
            let rest = filter[in_idx + 5..].trim();
            let close = rest.rfind(')')?;
            let value_set: HashSet<String> = rest[..close].split(',')
                .map(|s| {
                    let t = s.trim();
                    if (t.starts_with('\'') && t.ends_with('\''))
                        || (t.starts_with('"') && t.ends_with('"'))
                    {
                        t[1..t.len() - 1].to_string()
                    } else {
                        t.to_string()
                    }
                })
                .collect();
            return Some(CompiledFilter {
                column: col.to_string(), column_modifier: None,
                op: CmpOp::In, value: 0, string_value: None,
                in_values: Some(value_set), chain: vec![],
            });
        } else if let Some(idx) = filter.find("<=") {
            (&filter[..idx], CmpOp::Le, filter[idx + 2..].trim())
        } else if let Some(idx) = filter.find(">=") {
            (&filter[..idx], CmpOp::Ge, filter[idx + 2..].trim())
        } else if let Some(idx) = filter.find("!=") {
            (&filter[..idx], CmpOp::Ne, filter[idx + 2..].trim())
        } else if let Some(idx) = filter.find('<') {
            (&filter[..idx], CmpOp::Lt, filter[idx + 1..].trim())
        } else if let Some(idx) = filter.find('>') {
            (&filter[..idx], CmpOp::Gt, filter[idx + 1..].trim())
        } else if let Some(idx) = filter.find('=') {
            (&filter[..idx], CmpOp::Eq, filter[idx + 1..].trim())
        } else {
            return None;
        };
        // Detect LENGTH(col) wrapper on the LHS (case-insensitive).
        let col_trimmed = col_part.trim();
        let (column_name, column_modifier) = match parse_length_wrapper(col_trimmed) {
            Some(inner) => (inner.to_string(), Some(ColumnModifier::Length)),
            None => (col_trimmed.to_string(), None),
        };
        // Detect quoted string literal: "..." or '...'
        let trimmed_val = val_str.trim();
        if (trimmed_val.starts_with('"') && trimmed_val.ends_with('"'))
            || (trimmed_val.starts_with('\'') && trimmed_val.ends_with('\''))
        {
            let s = trimmed_val[1..trimmed_val.len() - 1].to_string();
            return Some(CompiledFilter { column: column_name, column_modifier, op, value: 0, string_value: Some(s), in_values: None, chain: vec![] });
        }
        let value: i64 = val_str.parse().ok()?;
        Some(CompiledFilter { column: column_name, column_modifier, op, value, string_value: None, in_values: None, chain: vec![] })
    }

    /// Evaluate the filter for a single row. Returns true if the row matches.
    ///
    /// NULL values always return false here (standard SQL three-valued logic).
    /// Use the `null_matches` flag on LagStage to opt in to NULL-inclusive
    /// matching at the stage level.
    #[inline]
    pub fn matches(&self, col_arr: &Int64Array, row: usize) -> bool {
        let is_null = col_arr.is_null(row);
        match self.op {
            CmpOp::IsNull => is_null,
            CmpOp::IsNotNull => !is_null,
            _ => {
                if is_null { return false; }
                let v = col_arr.value(row);
                match self.op {
                    CmpOp::Lt => v < self.value,
                    CmpOp::Le => v <= self.value,
                    CmpOp::Gt => v > self.value,
                    CmpOp::Ge => v >= self.value,
                    CmpOp::Eq => v == self.value,
                    CmpOp::Ne => v != self.value,
                    _ => unreachable!(),
                }
            }
        }
    }

    /// Evaluate the filter using Int32 column.
    /// NULL values always return false — use `null_matches` on LagStage for opt-in.
    #[inline]
    pub fn matches_i32(&self, col_arr: &Int32Array, row: usize) -> bool {
        let is_null = col_arr.is_null(row);
        match self.op {
            CmpOp::IsNull => is_null,
            CmpOp::IsNotNull => !is_null,
            _ => {
                if is_null { return false; }
                let v = col_arr.value(row) as i64;
                match self.op {
                    CmpOp::Lt => v < self.value,
                    CmpOp::Le => v <= self.value,
                    CmpOp::Gt => v > self.value,
                    CmpOp::Ge => v >= self.value,
                    CmpOp::Eq => v == self.value,
                    CmpOp::Ne => v != self.value,
                    _ => unreachable!(),
                }
            }
        }
    }

    /// Evaluate the filter using Float64 column (e.g., metric type flags 1.0/0.0).
    #[inline]
    pub fn matches_f64(&self, col_arr: &Float64Array, row: usize) -> bool {
        let is_null = col_arr.is_null(row);
        match self.op {
            CmpOp::IsNull => is_null,
            CmpOp::IsNotNull => !is_null,
            _ => {
                if is_null { return false; }
                let v = col_arr.value(row) as i64;
                match self.op {
                    CmpOp::Lt => v < self.value,
                    CmpOp::Le => v <= self.value,
                    CmpOp::Gt => v > self.value,
                    CmpOp::Ge => v >= self.value,
                    CmpOp::Eq => v == self.value,
                    CmpOp::Ne => v != self.value,
                    _ => unreachable!(),
                }
            }
        }
    }

    /// Evaluate the filter using Boolean column.
    #[inline]
    pub fn matches_bool(&self, col_arr: &arrow::array::BooleanArray, row: usize) -> bool {
        let is_null = col_arr.is_null(row);
        match self.op {
            CmpOp::IsNull => is_null,
            CmpOp::IsNotNull => !is_null,
            CmpOp::Eq => if is_null { false } else { (col_arr.value(row) as i64) == self.value },
            CmpOp::Ne => if is_null { false } else { (col_arr.value(row) as i64) != self.value },
            _ => false, // Inequality ops invalid on booleans
        }
    }

    /// Evaluate the filter across a RecordBatch, returning matching row indices (sorted).
    /// AND-chain: sorted intersection of each clause's matches.
    pub fn matches_batch(&self, batch: &RecordBatch) -> Result<arrow::array::UInt32Array> {
        let mut current = self.matches_single(batch)?;
        for cf in &self.chain {
            let next = cf.matches_single(batch)?;
            let next_vals = next.values();
            let cur_vals = current.values();
            let (mut i, mut j) = (0, 0);
            let mut intersection = Vec::with_capacity(cur_vals.len());
            while i < cur_vals.len() && j < next_vals.len() {
                match cur_vals[i].cmp(&next_vals[j]) {
                    std::cmp::Ordering::Equal   => { intersection.push(cur_vals[i]); i += 1; j += 1; }
                    std::cmp::Ordering::Less    => { i += 1; }
                    std::cmp::Ordering::Greater => { j += 1; }
                }
            }
            current = arrow::array::UInt32Array::from(intersection);
        }
        Ok(current)
    }

    fn matches_single(&self, batch: &RecordBatch) -> Result<arrow::array::UInt32Array> {
        let schema = batch.schema();
        let col_idx = match schema.index_of(&self.column) {
            Ok(i) => i,
            Err(_) => return Ok(arrow::array::UInt32Array::from(Vec::<u32>::new())),
        };

        let col_arr = batch.column(col_idx);
        let num_rows = batch.num_rows();
        let mut matching = Vec::with_capacity(num_rows);

        if let Some(i64_arr) = col_arr.as_any().downcast_ref::<Int64Array>() {
            for i in 0..num_rows { if self.matches(i64_arr, i) { matching.push(i as u32); } }
        } else if let Some(i32_arr) = col_arr.as_any().downcast_ref::<Int32Array>() {
            for i in 0..num_rows { if self.matches_i32(i32_arr, i) { matching.push(i as u32); } }
        } else if let Some(f64_arr) = col_arr.as_any().downcast_ref::<Float64Array>() {
            for i in 0..num_rows { if self.matches_f64(f64_arr, i) { matching.push(i as u32); } }
        } else if let Some(bool_arr) = col_arr.as_any().downcast_ref::<arrow::array::BooleanArray>() {
            for i in 0..num_rows { if self.matches_bool(bool_arr, i) { matching.push(i as u32); } }
        } else if let Some(str_arr) = col_arr.as_any().downcast_ref::<arrow::array::StringArray>() {
            let sv = self.string_value.as_deref();
            let length_mode = matches!(self.column_modifier, Some(ColumnModifier::Length));
            for i in 0..num_rows {
                let matched = if str_arr.is_null(i) {
                    matches!(self.op, CmpOp::IsNull)
                } else if length_mode {
                    let len = str_arr.value(i).len() as i64;
                    cmp_i64(self.op, len, self.value)
                } else { match self.op {
                    CmpOp::IsNull => false,
                    CmpOp::IsNotNull => true,
                    CmpOp::Eq => sv.map_or(false, |s| str_arr.value(i) == s),
                    CmpOp::Ne => sv.map_or(false, |s| str_arr.value(i) != s),
                    CmpOp::In => self.in_values.as_ref().map_or(false, |set| set.contains(str_arr.value(i))),
                    _ => false,
                }};
                if matched { matching.push(i as u32); }
            }
        } else if let Some(str_arr) = col_arr.as_any().downcast_ref::<arrow::array::LargeStringArray>() {
            let sv = self.string_value.as_deref();
            let length_mode = matches!(self.column_modifier, Some(ColumnModifier::Length));
            for i in 0..num_rows {
                let matched = if str_arr.is_null(i) {
                    matches!(self.op, CmpOp::IsNull)
                } else if length_mode {
                    let len = str_arr.value(i).len() as i64;
                    cmp_i64(self.op, len, self.value)
                } else { match self.op {
                    CmpOp::IsNull => false,
                    CmpOp::IsNotNull => true,
                    CmpOp::Eq => sv.map_or(false, |s| str_arr.value(i) == s),
                    CmpOp::Ne => sv.map_or(false, |s| str_arr.value(i) != s),
                    CmpOp::In => self.in_values.as_ref().map_or(false, |set| set.contains(str_arr.value(i))),
                    _ => false,
                }};
                if matched { matching.push(i as u32); }
            }
        } else {
            // Dictionary(UInt32, Utf8) / Dictionary(Int32, Utf8) — enum32/enum16
            use arrow::datatypes::{UInt32Type, UInt16Type, Int32Type};
            use arrow::array::DictionaryArray;
            macro_rules! match_dict {
                ($dict:expr) => {{
                    let vals = $dict.values().as_any().downcast_ref::<arrow::array::StringArray>();
                    let sv = self.string_value.as_deref();
                    let length_mode = matches!(self.column_modifier, Some(ColumnModifier::Length));
                    for i in 0..num_rows {
                        let matched = if $dict.is_null(i) {
                            matches!(self.op, CmpOp::IsNull)
                        } else if length_mode {
                            if let Some(vs) = vals {
                                let s = vs.value($dict.keys().value(i) as usize);
                                cmp_i64(self.op, s.len() as i64, self.value)
                            } else { false }
                        } else { match self.op {
                            CmpOp::IsNull => false,
                            CmpOp::IsNotNull => true,
                            CmpOp::Eq | CmpOp::Ne => {
                                if let (Some(s_needle), Some(vs)) = (sv, vals) {
                                    let s = vs.value($dict.keys().value(i) as usize);
                                    match self.op { CmpOp::Eq => s == s_needle, _ => s != s_needle }
                                } else { false }
                            },
                            CmpOp::In => {
                                if let (Some(set), Some(vs)) = (&self.in_values, vals) {
                                    let s = vs.value($dict.keys().value(i) as usize);
                                    set.contains(s)
                                } else { false }
                            },
                            _ => false,
                        }};
                        if matched { matching.push(i as u32); }
                    }
                }};
            }
            if let Some(dict) = col_arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
                match_dict!(dict);
            } else if let Some(dict) = col_arr.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                match_dict!(dict);
            } else if let Some(dict) = col_arr.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
                match_dict!(dict);
            }
            // Unrecognized type → no matches (empty vec already)
        }

        Ok(arrow::array::UInt32Array::from(matching))
    }
}

/// LAG delta computation stage.
pub struct LagStage {
    pub target_table: Option<String>,
    /// Compiled filter — parsed once, not per-batch.
    pub filter: Option<CompiledFilter>,
    /// When true, NULL values in the filter column are treated as matching.
    /// Declared via `null_matches: true` in the pipeline YAML.
    pub null_matches: bool,
    pub output_columns: Vec<String>,
    /// O(1) lookup set built from `output_columns` at construction time.
    pub output_columns_set: std::collections::HashSet<String>,
    pub lag_state: Arc<LagState>,
}

#[async_trait]
impl Stage for LagStage {
    async fn process(
        &self,
        input: StageBatch,
        _ctx: &StageContext,
    ) -> Result<Vec<StageBatch>> {
        // Only process batches matching the target table (if specified)
        if let Some(ref target) = self.target_table {
            if input.table_name.as_deref() != Some(target.as_str()) {
                return Ok(vec![input]);
            }
        }

        // No filter → apply LAG to all rows (simple path)
        if self.filter.is_none() {
            let output = self.lag_state.apply(&input.batch, input.epoch)?;
            return Ok(vec![StageBatch {
                table_name: input.table_name,
                batch: output,
                epoch: input.epoch,
            }]);
        }

        // ── Filter-based LAG: inline iteration (zero intermediate copies) ──
        let compiled_filter = self.filter.as_ref().unwrap();
        let batch = &input.batch;
        let num_rows = batch.num_rows();
        let schema = batch.schema();
        let num_delta_cols = self.output_columns.len();

        // Resolve filter column index (cached after first call would be ideal,
        // but schema is stable so index_of is a fast linear scan on field names)
        let filter_col_idx = match schema.index_of(&compiled_filter.column) {
            Ok(idx) => idx,
            Err(_) => {
                // Filter column not found — pass through with NULL deltas
                return Ok(vec![StageBatch {
                    table_name: input.table_name,
                    batch: ensure_delta_columns_exist(batch, &self.output_columns)?,
                    epoch: input.epoch,
                }]);
            }
        };
        let filter_col = batch.column(filter_col_idx);
        let filter_i64 = filter_col.as_any().downcast_ref::<Int64Array>();
        let filter_i32 = filter_col.as_any().downcast_ref::<Int32Array>();
        let filter_f64 = filter_col.as_any().downcast_ref::<Float64Array>();
        let filter_bool = filter_col.as_any().downcast_ref::<arrow::array::BooleanArray>();

        if filter_i64.is_none() && filter_i32.is_none() && filter_f64.is_none() && filter_bool.is_none() {
            // Unrecognized type — can't evaluate filter, pass through
            return Ok(vec![StageBatch {
                table_name: input.table_name,
                batch: ensure_delta_columns_exist(batch, &self.output_columns)?,
                epoch: input.epoch,
            }]);
        }

        // Check if delta columns already exist (from a prior LAG stage)
        let deltas_already_exist = self.output_columns.iter()
            .all(|name| schema.index_of(name).is_ok());

        // Get existing delta column arrays if merging
        let existing_delta_cols: Vec<Option<&Int64Array>> = if deltas_already_exist {
            self.output_columns.iter().map(|name| {
                let idx = schema.index_of(name).unwrap();
                batch.column(idx).as_any().downcast_ref::<Int64Array>()
            }).collect()
        } else {
            vec![None; num_delta_cols]
        };

        // Build a filtered-rows-only batch for LAG processing,
        // then scatter results back — but do it row-by-row inline.
        // We call lag.apply_row() for matching rows and NULL for non-matching.

        // Since LagState::apply expects a full RecordBatch, we use a different
        // approach: build the matching-rows batch WITHOUT filter_record_batch
        // by collecting matching row indices and using arrow::compute::take.
        let mut matching_indices = Vec::with_capacity(num_rows);
        let mut match_mask = Vec::with_capacity(num_rows);
        for row in 0..num_rows {
            let is_null = if let Some(arr) = filter_i64 {
                arr.is_null(row)
            } else if let Some(arr) = filter_i32 {
                arr.is_null(row)
            } else if let Some(arr) = filter_f64 {
                arr.is_null(row)
            } else if let Some(arr) = filter_bool {
                arr.is_null(row)
            } else {
                false
            };

            let matches = if is_null && self.null_matches {
                true // NULL treated as matching (declared via null_matches: true)
            } else if let Some(arr) = filter_i64 {
                compiled_filter.matches(arr, row)
            } else if let Some(arr) = filter_i32 {
                compiled_filter.matches_i32(arr, row)
            } else if let Some(arr) = filter_f64 {
                compiled_filter.matches_f64(arr, row)
            } else if let Some(arr) = filter_bool {
                compiled_filter.matches_bool(arr, row)
            } else {
                false
            };
            match_mask.push(matches);
            if matches {
                matching_indices.push(row as u32);
            }
        }

        if matching_indices.is_empty() {
            return Ok(vec![StageBatch {
                table_name: input.table_name,
                batch: ensure_delta_columns_exist(batch, &self.output_columns)?,
                epoch: input.epoch,
            }]);
        }

        // Build filtered batch using arrow::compute::take (zero-copy slice)
        let take_indices = arrow::array::UInt32Array::from(matching_indices);

        // Strip existing delta columns before applying LAG
        let source_batch = if deltas_already_exist {
            let keep = schema.fields().len() - self.output_columns_set.len();
            let mut fields = Vec::with_capacity(keep);
            let mut arrays = Vec::with_capacity(keep);
            for (col_idx, field) in schema.fields().iter().enumerate() {
                if !self.output_columns_set.contains(field.name().as_str()) {
                    fields.push(field.clone()); // Arc<Field> refcount only
                    arrays.push(batch.column(col_idx).clone());
                }
            }
            let stripped = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
            arrow::compute::take_record_batch(&stripped, &take_indices)?
        } else {
            arrow::compute::take_record_batch(batch, &take_indices)?
        };

        // Apply LAG to matching rows only
        let lagged = self.lag_state.apply(&source_batch, input.epoch)?;

        // Extract delta arrays from the lagged result (last N columns)
        let lag_num_cols = lagged.num_columns();
        let delta_arrays: Vec<&Int64Array> = (0..num_delta_cols)
            .map(|i| {
                lagged.column(lag_num_cols - num_delta_cols + i)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("LAG delta columns must be Int64")
            })
            .collect();

        // Scatter deltas back to full-size arrays
        let mut full_deltas: Vec<Arc<dyn Array>> = Vec::with_capacity(num_delta_cols);
        for (col_i, delta_arr) in delta_arrays.iter().enumerate() {
            let mut builder = Int64Builder::with_capacity(num_rows);
            let mut match_cursor = 0usize;
            for row in 0..num_rows {
                if match_mask[row] {
                    if match_cursor < delta_arr.len() {
                        if delta_arr.is_null(match_cursor) {
                            builder.append_null();
                        } else {
                            builder.append_value(delta_arr.value(match_cursor));
                        }
                        match_cursor += 1;
                    } else {
                        builder.append_null();
                    }
                } else if let Some(existing) = existing_delta_cols[col_i] {
                    if existing.is_null(row) {
                        builder.append_null();
                    } else {
                        builder.append_value(existing.value(row));
                    }
                } else {
                    builder.append_null();
                }
            }
            full_deltas.push(Arc::new(builder.finish()));
        }

        // Build output: original columns (minus existing deltas) + merged deltas
        let mut out_fields = Vec::with_capacity(schema.fields().len() + num_delta_cols);
        let mut out_arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(schema.fields().len() + num_delta_cols);

        for (col_idx, field) in schema.fields().iter().enumerate() {
            if deltas_already_exist && self.output_columns_set.contains(field.name().as_str()) {
                continue;
            }
            out_fields.push(field.clone()); // Arc<Field> refcount only
            out_arrays.push(batch.column(col_idx).clone());
        }

        for (i, name) in self.output_columns.iter().enumerate() {
            out_fields.push(Arc::new(Field::new(name, DataType::Int64, true)));
            out_arrays.push(full_deltas[i].clone());
        }

        let output = RecordBatch::try_new(Arc::new(Schema::new(out_fields)), out_arrays)?;

        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output,
            epoch: input.epoch,
        }])
    }

    fn name(&self) -> &str { "lag" }

    fn evict_state(&self, flushed_epoch: i64) {
        self.lag_state.evict_before_epoch(flushed_epoch);
    }
}

/// Ensure delta columns exist as all-NULL using `new_null_array` (single allocation).
fn ensure_delta_columns_exist(batch: &RecordBatch, col_names: &[String]) -> Result<RecordBatch> {
    let schema = batch.schema();
    let all_exist = col_names.iter().all(|name| schema.index_of(name).is_ok());
    if all_exist {
        return Ok(batch.clone());
    }

    let num_rows = batch.num_rows();
    let missing = col_names.iter().filter(|n| schema.index_of(n).is_err()).count();
    let total = schema.fields().len() + missing;
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(total); // pre-sized, no realloc
    fields.extend(schema.fields().iter().cloned()); // Arc<Field> refcount
    let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(total);
    arrays.extend_from_slice(batch.columns());

    for name in col_names {
        if schema.index_of(name).is_err() {
            fields.push(Arc::new(Field::new(name, DataType::Int64, true)));
            arrays.push(arrow::array::new_null_array(&DataType::Int64, num_rows));
        }
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    fn batch_str(name: &str, vals: Vec<Option<&str>>) -> RecordBatch {
        let arr = StringArray::from(vals);
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Utf8, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap()
    }

    fn batch_two(
        n1: &str, v1: Vec<Option<i64>>,
        n2: &str, v2: Vec<Option<&str>>,
    ) -> RecordBatch {
        let a1 = Int64Array::from(v1);
        let a2 = StringArray::from(v2);
        let schema = Arc::new(Schema::new(vec![
            Field::new(n1, DataType::Int64, true),
            Field::new(n2, DataType::Utf8, true),
        ]));
        RecordBatch::try_new(schema, vec![Arc::new(a1), Arc::new(a2)]).unwrap()
    }

    fn matches(filter: &str, batch: &RecordBatch) -> Vec<u32> {
        let cf = CompiledFilter::parse(filter).expect("parse");
        let res = cf.matches_batch(batch).expect("matches_batch");
        res.values().to_vec()
    }

    // ── LENGTH() tests ─────────────────────────────────────────────────────

    #[test]
    fn length_ge_filters_short_strings() {
        let b = batch_str("bsid", vec![Some("ab"), Some("a"), Some("abcd"), Some("")]);
        // Keep rows where LENGTH(bsid) >= 2
        assert_eq!(matches("LENGTH(bsid) >= 2", &b), vec![0, 2]);
    }

    #[test]
    fn length_lt_keeps_short_strings() {
        let b = batch_str("bsid", vec![Some("ab"), Some("a"), Some("abcd"), Some("")]);
        assert_eq!(matches("LENGTH(bsid) < 2", &b), vec![1, 3]);
    }

    #[test]
    fn length_eq_zero_keeps_empty_strings() {
        let b = batch_str("bsid", vec![Some("ab"), Some(""), Some("abcd"), Some("")]);
        assert_eq!(matches("LENGTH(bsid) = 0", &b), vec![1, 3]);
    }

    #[test]
    fn length_excludes_null_rows() {
        // NULL rows never match LENGTH comparisons (LHS is null → no comparison)
        let b = batch_str("bsid", vec![Some("ab"), None, Some("a"), None]);
        assert_eq!(matches("LENGTH(bsid) >= 1", &b), vec![0, 2]);
    }

    #[test]
    fn length_is_case_insensitive() {
        let b = batch_str("bsid", vec![Some("ab"), Some("a")]);
        assert_eq!(matches("length(bsid) >= 2", &b), vec![0]);
        assert_eq!(matches("Length(bsid) >= 2", &b), vec![0]);
        assert_eq!(matches("LENGTH(bsid) >= 2", &b), vec![0]);
    }

    // ── Keep-valid predicate (AND + LENGTH + IS NOT NULL) ─────────────────

    #[test]
    fn keep_valid_predicate_filters_invalid_bsids() {
        // `bsid IS NOT NULL AND LENGTH(bsid) >= 2` — the row_filter predicate
        // used by the pipeline to drop null/short bsids before windowing.
        let b = batch_str("bsid", vec![Some("AB12"), Some(""), None, Some("X"), Some("ok-id")]);
        assert_eq!(
            matches("bsid IS NOT NULL AND LENGTH(bsid) >= 2", &b),
            vec![0, 4],
        );
    }

    // ── Backward compatibility ─────────────────────────────────────────────

    #[test]
    fn is_null_unchanged() {
        let b = batch_str("bsid", vec![Some("a"), None, Some("b")]);
        assert_eq!(matches("bsid IS NULL", &b), vec![1]);
    }

    #[test]
    fn is_not_null_unchanged() {
        let b = batch_str("bsid", vec![Some("a"), None, Some("b")]);
        assert_eq!(matches("bsid IS NOT NULL", &b), vec![0, 2]);
    }

    #[test]
    fn string_equality_unchanged() {
        let b = batch_str("s", vec![Some("foo"), Some("bar"), Some("foo")]);
        assert_eq!(matches("s = 'foo'", &b), vec![0, 2]);
    }

    #[test]
    fn numeric_and_chain_unchanged() {
        let b = batch_two(
            "n", vec![Some(1), Some(5), Some(10), Some(15)],
            "s", vec![Some("a"), Some("b"), Some("c"), Some("d")],
        );
        assert_eq!(matches("n >= 5 AND n < 15", &b), vec![1, 2]);
    }

    // ── parse_length_wrapper unit tests ────────────────────────────────────

    #[test]
    fn parse_length_wrapper_extracts_inner() {
        assert_eq!(parse_length_wrapper("LENGTH(bsid)"), Some("bsid"));
        assert_eq!(parse_length_wrapper("length(x)"), Some("x"));
        assert_eq!(parse_length_wrapper("LENGTH(  spaced  )"), Some("spaced"));
    }

    #[test]
    fn parse_length_wrapper_rejects_non_matches() {
        assert_eq!(parse_length_wrapper("bsid"), None);
        assert_eq!(parse_length_wrapper("LENGTH"), None);
        assert_eq!(parse_length_wrapper("LENGTHX(bsid)"), None);
        assert_eq!(parse_length_wrapper("LENGTH()"), None);
        assert_eq!(parse_length_wrapper("LENGTH bsid"), None);
    }

    // ── CmpOp::In tests ────────────────────────────────────────────────────

    #[test]
    fn cmpop_in_parsing_basic() {
        let filter = "status IN ('active', 'pending', 'running')";
        let cf = CompiledFilter::parse(filter).expect("parse IN filter");

        assert_eq!(cf.column, "status");
        assert!(matches!(cf.op, CmpOp::In));
        assert!(cf.in_values.is_some());

        let values = cf.in_values.as_ref().unwrap();
        assert_eq!(values.len(), 3);
        assert!(values.contains("active"));
        assert!(values.contains("pending"));
        assert!(values.contains("running"));
    }

    #[test]
    fn cmpop_in_parsing_single_value() {
        let filter = "type IN ('error')";
        let cf = CompiledFilter::parse(filter).expect("parse single IN");

        let values = cf.in_values.as_ref().unwrap();
        assert_eq!(values.len(), 1);
        assert!(values.contains("error"));
    }

    #[test]
    fn cmpop_in_parsing_with_spaces() {
        let filter = "status IN ( 'active' , 'pending' , 'done' )";
        let cf = CompiledFilter::parse(filter).expect("parse IN with spaces");

        let values = cf.in_values.as_ref().unwrap();
        assert_eq!(values.len(), 3);
        assert!(values.contains("active"));
        assert!(values.contains("pending"));
        assert!(values.contains("done"));
    }

    #[test]
    fn cmpop_in_evaluation_stringarray() {
        let b = batch_str("status", vec![
            Some("active"),
            Some("inactive"),
            Some("pending"),
            Some("deleted"),
            Some("active"),
        ]);

        // Keep only active and pending
        let matching = matches("status IN ('active', 'pending')", &b);
        assert_eq!(matching, vec![0, 2, 4]); // Rows 0, 2, 4 have active or pending
    }

    #[test]
    fn cmpop_in_evaluation_no_matches() {
        let b = batch_str("status", vec![
            Some("active"),
            Some("inactive"),
            Some("pending"),
        ]);

        // No rows match
        let matching = matches("status IN ('deleted', 'archived')", &b);
        assert_eq!(matching, Vec::<u32>::new()); // No matches
    }

    #[test]
    fn cmpop_in_evaluation_all_match() {
        let b = batch_str("status", vec![
            Some("active"),
            Some("pending"),
            Some("active"),
        ]);

        // All rows match
        let matching = matches("status IN ('active', 'pending', 'running')", &b);
        assert_eq!(matching, vec![0, 1, 2]); // All rows
    }

    #[test]
    fn cmpop_in_with_nulls() {
        let b = batch_str("status", vec![
            Some("active"),
            None,
            Some("pending"),
            None,
            Some("inactive"),
        ]);

        // Nulls should not match
        let matching = matches("status IN ('active', 'pending')", &b);
        assert_eq!(matching, vec![0, 2]); // Only non-null matching rows
    }

    #[test]
    fn cmpop_in_case_sensitive() {
        let b = batch_str("status", vec![
            Some("Active"),
            Some("active"),
            Some("ACTIVE"),
        ]);

        // Case-sensitive match
        let matching = matches("status IN ('active')", &b);
        assert_eq!(matching, vec![1]); // Only exact lowercase match
    }
}
