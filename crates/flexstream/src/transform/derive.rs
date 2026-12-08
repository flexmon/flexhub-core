//! Derived column expressions.
//!
//! Generates computed columns from existing columns. Each `expr` is one of the
//! forms below; arguments are column names unless shown quoted.
//!
//! Time (input: epoch timestamp; seconds, milliseconds or microseconds are
//! detected automatically, so a ms or µs column does not land in 1970):
//!   - FORMAT(col, 'pattern')  → Utf8. 'yyyy-MM-dd', 'yyyy-MM-dd-HH' and
//!                                'yyyy-MM-dd-HH-mm' are recognised; any other pattern
//!                                is a chrono strftime string, e.g. '%H' or '%M'.
//!   - YEAR(col)               → Int32
//!   - MONTH(col)              → Int32
//!   - DAY(col)                → Int32
//!   - HOUR(col)               → Int32
//!   - MINUTE(col)             → Int32
//!   - LAG_SECONDS(col)        → Int32. Placeholder: 0 for every row.
//!
//! Strings and copies:
//!   - LITERAL(text)           → Utf8 constant, the text taken verbatim (unquoted, may
//!                                not contain ')'), e.g. LITERAL(source_a).
//!   - COPY(col)               → the column under the output name, same type and
//!                                nullability. Use this to rename or alias a column — a
//!                                bare column name is not an expression (see below).
//!   - CONCAT(a, ':', b, ...)  → Utf8. Any number of args, at least 2: quoted args are
//!                                literals (may contain ',' or ')'), bare args are columns
//!                                of any type castable to text (incl. dictionary). Null if
//!                                any column is null. E.g. CONCAT('mcast_', sdfid).
//!   - IF_NULL(col, 'text')    → Utf8: 'text' where col IS NULL, null elsewhere.
//!   - JSON_SET(json, 'key', val) → Utf8: the JSON object in `json` with key set to the
//!                                string `val`. Null val → json unchanged; null json →
//!                                {"key": val}; text that is not a JSON object → unchanged.
//!                                A new key is appended to the original text (key order kept).
//!
//! Null handling:
//!   - COALESCE(a, b)          → first non-null of (a, b). Utf8/Dictionary, Int32, or Int64.
//!   - NULLIF(col, N)          → null when col is null or col == N; else col. Int32 or Int64,
//!                                preserves input type. Literal N must be an integer.
//!
//! Numeric:
//!   - LOG10(col)              → Float64 (base-10 logarithm, null if <= 0)
//!   - N * LOG10(col)          → Float64, N a number, e.g. 10 * LOG10(linear) for dB.
//!   - col / N, col * N, col + N, col - N
//!                             → Int64. N must be an integer; Float64 input is truncated
//!                                to an integer first; division truncates; division by
//!                                zero and null input give null.
//!
//! Identifiers:
//!   - BSID_FROM_AN_PIPE(an_id, pipe_pair_id) → Utf8, 12-char lowercase hex bsid synthesized
//!                                from access_network_id (i32) and pipe_pair_id (i32).
//!                                Returns null when either input is null.
//!
//! Anything else — a bare column name, an unknown or misspelled function, or a known
//! function with the wrong number of arguments (e.g. IF_NULL with one) — produces an
//! all-null Utf8 column without an error. Use COPY(col) to reference a column as is.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, UInt32Type};
use arrow::record_batch::RecordBatch;
use chrono::{Datelike, Timelike, Utc, TimeZone};
use std::sync::Arc;

use crate::config::pipeline::DeriveConfig;

/// Read a Utf8-flavored Arrow column (plain Utf8 or Dictionary<UInt32, Utf8>)
/// as a row-indexed accessor. Returns (is_null, value) per row.
/// Used by COALESCE to handle h3_enrich's Dictionary<UInt32, Utf8> output
/// uniformly with plain Utf8 columns from enrich stages.
fn utf8_or_dict_accessor<'a>(
    arr: &'a dyn Array,
    col_name: &str,
) -> Result<Box<dyn Fn(usize) -> Option<&'a str> + 'a>> {
    if let Some(s) = arr.as_any().downcast_ref::<StringArray>() {
        Ok(Box::new(move |i| if s.is_null(i) { None } else { Some(s.value(i)) }))
    } else if let Some(d) = arr.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
        let values = d.values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!(
                "COALESCE: '{}' Dictionary values are not Utf8 (found {:?})",
                col_name, d.values().data_type()
            ))?;
        let keys = d.keys();
        Ok(Box::new(move |i| {
            if keys.is_null(i) { return None; }
            let k = keys.value(i) as usize;
            if values.is_null(k) { None } else { Some(values.value(k)) }
        }))
    } else {
        Err(anyhow::anyhow!(
            "COALESCE: '{}' must be Utf8 or Dictionary<UInt32, Utf8> (found {:?})",
            col_name, arr.data_type()
        ))
    }
}

/// Apply derived columns to a RecordBatch.
pub fn apply_derive(batch: &RecordBatch, configs: &[DeriveConfig]) -> Result<RecordBatch> {
    if configs.is_empty() {
        return Ok(batch.clone());
    }

    // Each iteration rebuilds `current` so later configs in the same stage
    // can reference columns produced by earlier configs (e.g. derive
    // `win_start_centered_sec = win_start + 120` followed by
    // `bucket_ts = win_start_centered_sec * 1000`). Refcount bumps only —
    // Arrow Arrays are shared, not copied.
    let mut current = batch.clone();
    for config in configs {
        let (field, array) = compute_derived(&current, config)?;
        let field = Arc::new(field);

        let mut fields: Vec<Arc<Field>> = current.schema().fields().iter().cloned().collect();
        let mut arrays: Vec<Arc<dyn arrow::array::Array>> = current.columns().to_vec();

        if let Some(existing_idx) = fields.iter().position(|f| f.name() == config.output.as_str()) {
            fields[existing_idx] = field;
            arrays[existing_idx] = array;
        } else {
            fields.push(field);
            arrays.push(array);
        }

        let schema = arrow::datatypes::Schema::new(fields);
        current = RecordBatch::try_new(Arc::new(schema), arrays)?;
    }
    Ok(current)
}

/// One CONCAT argument: a quoted literal or a column name.
enum ConcatArg<'a> {
    Literal(&'a str),
    Column(&'a str),
}

/// A CONCAT argument resolved against the batch.
enum ConcatPart<'a> {
    Literal(&'a str),
    Column(StringArray),
}

/// Split `CONCAT(...)` into its arguments. Commas inside single-quoted literals
/// do not separate arguments; quoted args are literals, bare args are columns.
fn parse_concat_args(expr: &str) -> Result<Vec<ConcatArg<'_>>> {
    let (open, close) = match (expr.find('('), expr.rfind(')')) {
        (Some(o), Some(c)) if c > o => (o, c),
        _ => return Err(anyhow::anyhow!("CONCAT: malformed expression {:?}", expr)),
    };
    let inner = &expr[open + 1..close];
    let mut raw = Vec::new();
    let mut start = 0;
    let mut in_quote = false;
    for (i, c) in inner.char_indices() {
        match c {
            '\'' => in_quote = !in_quote,
            ',' if !in_quote => {
                raw.push(&inner[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if in_quote {
        return Err(anyhow::anyhow!("CONCAT: unterminated quote in {:?}", expr));
    }
    raw.push(&inner[start..]);
    raw.into_iter()
        .map(|a| {
            let a = a.trim();
            if a.len() >= 2 && a.starts_with('\'') && a.ends_with('\'') {
                Ok(ConcatArg::Literal(&a[1..a.len() - 1]))
            } else if a.is_empty() {
                Err(anyhow::anyhow!("CONCAT: empty argument in {:?}", expr))
            } else {
                Ok(ConcatArg::Column(a))
            }
        })
        .collect()
}

/// One row of JSON_SET. A null value leaves the JSON as is; a null JSON becomes a
/// one-key object; text that is not a JSON object is left as is. A new key is spliced
/// in before the closing brace so the original text (key order, number formatting) is
/// kept; only an existing key forces a re-serialize.
fn json_set_one(json: Option<&str>, key: &str, value: Option<&str>) -> Option<String> {
    let Some(value) = value else { return json.map(str::to_string) };
    let pair = format!("{}:{}", serde_json::Value::from(key), serde_json::Value::from(value));
    let Some(json) = json else { return Some(format!("{{{pair}}}")) };
    let mut obj = match serde_json::from_str::<serde_json::Value>(json) {
        Ok(serde_json::Value::Object(m)) => m,
        _ => return Some(json.to_string()),
    };
    if obj.contains_key(key) {
        obj.insert(key.to_string(), serde_json::Value::from(value));
        return Some(serde_json::Value::Object(obj).to_string());
    }
    if obj.is_empty() {
        return Some(format!("{{{pair}}}"));
    }
    let close = json.rfind('}').expect("a parsed JSON object ends with '}'");
    Some(format!("{},{}{}", json[..close].trim_end(), pair, &json[close..]))
}

/// Parse a function call like "YEAR(win_end)" into ("YEAR", "win_end").
fn parse_func_call(expr: &str) -> Option<(&str, &str)> {
    let open = expr.find('(')?;
    let close = expr.find(')')?;
    if close <= open + 1 {
        return None;
    }
    let func = &expr[..open];
    let col = &expr[open + 1..close];
    Some((func, col))
}

/// Get column values as Vec<Option<i64>> — preserves nulls.
/// Handles Int64, Int32, TimestampSecond, TimestampMillisecond.
fn get_column_nullable(batch: &RecordBatch, col_name: &str) -> Result<Vec<Option<i64>>> {
    let schema = batch.schema();
    let idx = schema
        .index_of(col_name)
        .map_err(|_| anyhow::anyhow!("Column '{}' not found in batch for derive", col_name))?;

    let col = batch.column(idx);
    let num_rows = col.len();
    let mut values = Vec::with_capacity(num_rows);

    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        for i in 0..num_rows {
            values.push(if arr.is_null(i) { None } else { Some(arr.value(i)) });
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        for i in 0..num_rows {
            values.push(if arr.is_null(i) { None } else { Some(arr.value(i) as i64) });
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        for i in 0..num_rows {
            values.push(if arr.is_null(i) { None } else { Some(arr.value(i) as i64) });
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<TimestampSecondArray>() {
        for i in 0..num_rows {
            values.push(if arr.is_null(i) { None } else { Some(arr.value(i)) });
        }
    } else if let Some(arr) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
        for i in 0..num_rows {
            values.push(if arr.is_null(i) { None } else { Some(arr.value(i) / 1000) });
        }
    } else {
        return Err(anyhow::anyhow!("Column '{}' is not numeric (found {:?})", col_name, col.data_type()));
    }

    Ok(values)
}

/// Normalize a timestamp value to Unix seconds for chrono.
///
/// `chrono::Utc.timestamp_opt(secs, _)` takes SECONDS. Many FlexStream pipelines
/// pass `bucket_ts` in milliseconds (~1.78e12 for 2026), microseconds (~1.78e15),
/// or nanoseconds (~1.78e18). Auto-detect the unit by magnitude and downscale.
///
/// Thresholds match a "sane modern timestamp" range — i.e. years roughly 2001+:
///   - <  1e11   → already seconds (year 1973–5138)
///   - <  1e14   → milliseconds (year 1973–5138 ms)
///   - <  1e17   → microseconds
///   - >= 1e17   → nanoseconds
fn ts_to_unix_secs(v: i64) -> i64 {
    let abs = v.unsigned_abs();
    if abs < 100_000_000_000          { v }                  // seconds
    else if abs < 100_000_000_000_000 { v / 1_000 }          // milliseconds
    else if abs < 100_000_000_000_000_000 { v / 1_000_000 }  // microseconds
    else                              { v / 1_000_000_000 }  // nanoseconds
}

/// Try to parse arithmetic expression: "col / N", "col * N", "col + N", "col - N"
fn try_parse_arithmetic(expr: &str) -> Option<(&str, char, i64)> {
    for op in ['/', '*', '+', '-'] {
        if let Some(pos) = expr.find(op) {
            let col_name = expr[..pos].trim();
            let literal = expr[pos + 1..].trim();
            if !col_name.is_empty() {
                if let Ok(n) = literal.parse::<i64>() {
                    return Some((col_name, op, n));
                }
            }
        }
    }
    None
}

fn compute_derived(
    batch: &RecordBatch,
    config: &DeriveConfig,
) -> Result<(Field, Arc<dyn arrow::array::Array>)> {
    let num_rows = batch.num_rows();

    // Parse "FUNC(col)" expressions
    if let Some((func, col_name)) = parse_func_call(&config.expr) {
        match func {
            "FORMAT" => {
                let actual_col = col_name.split(',').next().unwrap_or(col_name).trim();
                let values = get_column_nullable(batch, actual_col)?;
                let pattern = config.expr
                    .split("'")
                    .nth(1)
                    .unwrap_or("yyyy-MM-dd");

                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
                for val in &values {
                    match val {
                        Some(v) => {
                            let secs = ts_to_unix_secs(*v);
                            let dt = Utc.timestamp_opt(secs, 0).unwrap();
                            builder.append_value(&format_datetime(&dt, pattern));
                        }
                        None => builder.append_null(),
                    }
                }
                return Ok((
                    Field::new(&config.output, DataType::Utf8, true),
                    Arc::new(builder.finish()),
                ));
            }
            "YEAR" | "MONTH" | "DAY" | "HOUR" | "MINUTE" => {
                let values = get_column_nullable(batch, col_name)?;
                let mut builder = Int32Builder::with_capacity(num_rows);

                for val in &values {
                    match val {
                        Some(v) => {
                            let secs = ts_to_unix_secs(*v);
                            let dt = Utc.timestamp_opt(secs, 0).unwrap();
                            let result = match func {
                                "YEAR"   => dt.year(),
                                "MONTH"  => dt.month() as i32,
                                "DAY"    => dt.day() as i32,
                                "HOUR"   => dt.hour() as i32,
                                "MINUTE" => dt.minute() as i32,
                                _ => unreachable!(),
                            };
                            builder.append_value(result);
                        }
                        None => builder.append_null(),
                    }
                }
                return Ok((
                    Field::new(&config.output, DataType::Int32, true),
                    Arc::new(builder.finish()),
                ));
            }
            "LAG_SECONDS" => {
                let mut builder = Int32Builder::with_capacity(num_rows);
                for _ in 0..num_rows {
                    builder.append_value(0);
                }
                return Ok((
                    Field::new(&config.output, DataType::Int32, true),
                    Arc::new(builder.finish()),
                ));
            }
            "JSON_SET" => {
                let args = parse_concat_args(&config.expr)?;
                let (json_col, key, value_col) = match args.as_slice() {
                    [ConcatArg::Column(j), ConcatArg::Literal(k), ConcatArg::Column(v)] => (*j, *k, *v),
                    _ => return Err(anyhow::anyhow!(
                        "JSON_SET expects (json_column, 'key', value_column), got {:?}", config.expr
                    )),
                };
                let schema = batch.schema();
                let text_col = |name: &str| -> Result<StringArray> {
                    let idx = schema.index_of(name)
                        .map_err(|_| anyhow::anyhow!("Column '{}' not found for JSON_SET", name))?;
                    let cast = arrow::compute::cast(batch.column(idx), &DataType::Utf8).map_err(|e| anyhow::anyhow!(
                        "JSON_SET: column '{}' cannot be rendered as text: {}", name, e
                    ))?;
                    Ok(cast.as_any().downcast_ref::<StringArray>().expect("cast to Utf8 yields a StringArray").clone())
                };
                let jsons = text_col(json_col)?;
                let values = text_col(value_col)?;
                let mut builder = StringBuilder::with_capacity(num_rows, jsons.value_data().len() + num_rows * (key.len() + 16));
                for i in 0..num_rows {
                    let json = if jsons.is_null(i) { None } else { Some(jsons.value(i)) };
                    let value = if values.is_null(i) { None } else { Some(values.value(i)) };
                    match json_set_one(json, key, value) {
                        Some(s) => builder.append_value(s),
                        None => builder.append_null(),
                    }
                }
                return Ok((
                    Field::new(&config.output, DataType::Utf8, true),
                    Arc::new(builder.finish()),
                ));
            }
            "CONCAT" => {
                // Re-parsed from the full expression: `col_name` stops at the first
                // ')', which may sit inside a quoted literal.
                let args = parse_concat_args(&config.expr)?;
                if args.len() < 2 {
                    return Err(anyhow::anyhow!(
                        "CONCAT expects at least 2 args, got {}: {:?}", args.len(), config.expr
                    ));
                }
                let schema = batch.schema();
                let mut parts: Vec<ConcatPart> = Vec::with_capacity(args.len());
                for arg in &args {
                    match *arg {
                        ConcatArg::Literal(s) => parts.push(ConcatPart::Literal(s)),
                        ConcatArg::Column(name) => {
                            let idx = schema.index_of(name)
                                .map_err(|_| anyhow::anyhow!("Column '{}' not found for CONCAT", name))?;
                            let col = batch.column(idx);
                            let text = arrow::compute::cast(col, &DataType::Utf8).map_err(|e| anyhow::anyhow!(
                                "CONCAT: column '{}' ({:?}) cannot be rendered as text: {}", name, col.data_type(), e
                            ))?;
                            let text = text.as_any().downcast_ref::<StringArray>()
                                .expect("cast to Utf8 yields a StringArray")
                                .clone();
                            parts.push(ConcatPart::Column(text));
                        }
                    }
                }

                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 24);
                let mut row = String::with_capacity(64);
                for i in 0..num_rows {
                    // A null column nulls the whole value, so key-style outputs never
                    // collapse distinct rows into a shared key like "a:".
                    if parts.iter().any(|p| matches!(p, ConcatPart::Column(a) if a.is_null(i))) {
                        builder.append_null();
                        continue;
                    }
                    row.clear();
                    for p in &parts {
                        match p {
                            ConcatPart::Literal(s) => row.push_str(s),
                            ConcatPart::Column(a) => row.push_str(a.value(i)),
                        }
                    }
                    builder.append_value(&row);
                }
                return Ok((
                    Field::new(&config.output, DataType::Utf8, true),
                    Arc::new(builder.finish()),
                ));
            }
            "LITERAL" => {
                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * col_name.len());
                for _ in 0..num_rows {
                    builder.append_value(col_name);
                }
                return Ok((
                    Field::new(&config.output, DataType::Utf8, true),
                    Arc::new(builder.finish()),
                ));
            }
            "IF_NULL" => {
                let parts: Vec<&str> = col_name.splitn(2, ',').collect();
                if parts.len() == 2 {
                    let check_col = parts[0].trim();
                    let literal_val = parts[1].trim().trim_matches('\'').trim_matches('"');
                    let idx = batch.schema().index_of(check_col)
                        .map_err(|_| anyhow::anyhow!("Column '{}' not found for IF_NULL", check_col))?;
                    let col = batch.column(idx);
                    let mut builder = StringBuilder::with_capacity(num_rows, num_rows * literal_val.len());
                    let nulls = col.nulls();
                    for i in 0..num_rows {
                        let is_null = nulls.map_or(false, |n| n.is_null(i));
                        if is_null {
                            builder.append_value(literal_val);
                        } else {
                            builder.append_null();
                        }
                    }
                    return Ok((
                        Field::new(&config.output, DataType::Utf8, true),
                        Arc::new(builder.finish()),
                    ));
                }
            }
            "COALESCE" => {
                // COALESCE(col_a, col_b) — returns col_a's value where non-null,
                // else col_b's value, else null. Type handling:
                //   - Utf8 / Dictionary<UInt32, Utf8>: either column may be either
                //     flavor (h3_enrich emits Dictionary; enrich emits plain Utf8).
                //     Output is plain Utf8.
                //   - Int32 + Int32 → Int32 output.
                //   - Int64 + Int64 → Int64 output.
                //   - Int32 + Int64 (in any order) → Int64 output (Int32 promoted).
                //   - Mixed string + numeric is rejected.
                let parts: Vec<&str> = col_name.splitn(2, ',').collect();
                if parts.len() != 2 {
                    return Err(anyhow::anyhow!(
                        "COALESCE expects exactly 2 column args, got: {:?}", col_name
                    ));
                }
                let col_a_name = parts[0].trim();
                let col_b_name = parts[1].trim();
                let schema = batch.schema();
                let idx_a = schema.index_of(col_a_name)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for COALESCE", col_a_name))?;
                let idx_b = schema.index_of(col_b_name)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for COALESCE", col_b_name))?;
                let col_a = batch.column(idx_a);
                let col_b = batch.column(idx_b);

                // Numeric branches: Int32+Int32, Int64+Int64, Int32+Int64.
                let dt_a = col_a.data_type();
                let dt_b = col_b.data_type();

                if matches!(dt_a, DataType::Int32) && matches!(dt_b, DataType::Int32) {
                    let a = col_a.as_any().downcast_ref::<Int32Array>().unwrap();
                    let b = col_b.as_any().downcast_ref::<Int32Array>().unwrap();
                    let mut builder = Int32Builder::with_capacity(num_rows);
                    for i in 0..num_rows {
                        if !a.is_null(i) { builder.append_value(a.value(i)); }
                        else if !b.is_null(i) { builder.append_value(b.value(i)); }
                        else { builder.append_null(); }
                    }
                    return Ok((
                        Field::new(&config.output, DataType::Int32, true),
                        Arc::new(builder.finish()),
                    ));
                }

                if matches!(dt_a, DataType::Int64 | DataType::Int32)
                    && matches!(dt_b, DataType::Int64 | DataType::Int32)
                {
                    // At least one side is Int64 (the Int32+Int32 case was handled above).
                    let read_a: Box<dyn Fn(usize) -> Option<i64>> = if matches!(dt_a, DataType::Int64) {
                        let a = col_a.as_any().downcast_ref::<Int64Array>().unwrap().clone();
                        Box::new(move |i| if a.is_null(i) { None } else { Some(a.value(i)) })
                    } else {
                        let a = col_a.as_any().downcast_ref::<Int32Array>().unwrap().clone();
                        Box::new(move |i| if a.is_null(i) { None } else { Some(a.value(i) as i64) })
                    };
                    let read_b: Box<dyn Fn(usize) -> Option<i64>> = if matches!(dt_b, DataType::Int64) {
                        let b = col_b.as_any().downcast_ref::<Int64Array>().unwrap().clone();
                        Box::new(move |i| if b.is_null(i) { None } else { Some(b.value(i)) })
                    } else {
                        let b = col_b.as_any().downcast_ref::<Int32Array>().unwrap().clone();
                        Box::new(move |i| if b.is_null(i) { None } else { Some(b.value(i) as i64) })
                    };
                    let mut builder = Int64Builder::with_capacity(num_rows);
                    for i in 0..num_rows {
                        if let Some(v) = read_a(i) { builder.append_value(v); }
                        else if let Some(v) = read_b(i) { builder.append_value(v); }
                        else { builder.append_null(); }
                    }
                    return Ok((
                        Field::new(&config.output, DataType::Int64, true),
                        Arc::new(builder.finish()),
                    ));
                }

                // Reject mixed string + numeric — the call site almost certainly has a bug.
                let a_is_str = matches!(dt_a, DataType::Utf8) || matches!(dt_a, DataType::Dictionary(_, _));
                let b_is_str = matches!(dt_b, DataType::Utf8) || matches!(dt_b, DataType::Dictionary(_, _));
                if a_is_str ^ b_is_str {
                    return Err(anyhow::anyhow!(
                        "COALESCE: mixed string/numeric column types not supported \
                         (got '{}'={:?}, '{}'={:?})",
                        col_a_name, dt_a, col_b_name, dt_b
                    ));
                }

                // Fall through to the string path.
                let get_a = utf8_or_dict_accessor(col_a.as_ref(), col_a_name)?;
                let get_b = utf8_or_dict_accessor(col_b.as_ref(), col_b_name)?;

                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
                for i in 0..num_rows {
                    if let Some(v) = get_a(i) {
                        builder.append_value(v);
                    } else if let Some(v) = get_b(i) {
                        builder.append_value(v);
                    } else {
                        builder.append_null();
                    }
                }
                return Ok((
                    Field::new(&config.output, DataType::Utf8, true),
                    Arc::new(builder.finish()),
                ));
            }
            "BSID_FROM_AN_PIPE" => {
                // BSID_FROM_AN_PIPE(access_network_id, pipe_pair_id) — synthesizes a
                // 12-char lowercase hex bsid from two Int32 columns. Mirrors the
                // reference Python:
                //     bsid_int = 0x120000000000
                //                | ((an_id & 0x3FF) << 24)
                //                | (pipe_pair_id & 0xFFFFFF)
                //     return f'{bsid_int:012x}'
                // If either input is null at a row, that row's output is null.
                let parts: Vec<&str> = col_name.splitn(2, ',').collect();
                if parts.len() != 2 {
                    return Err(anyhow::anyhow!(
                        "BSID_FROM_AN_PIPE expects exactly 2 column args, got: {:?}", col_name
                    ));
                }
                let an_col_name = parts[0].trim();
                let pp_col_name = parts[1].trim();
                let schema = batch.schema();
                let an_idx = schema.index_of(an_col_name)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for BSID_FROM_AN_PIPE", an_col_name))?;
                let pp_idx = schema.index_of(pp_col_name)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for BSID_FROM_AN_PIPE", pp_col_name))?;
                let an_col = batch.column(an_idx);
                let pp_col = batch.column(pp_idx);

                let an_arr = an_col.as_any().downcast_ref::<Int32Array>()
                    .ok_or_else(|| anyhow::anyhow!(
                        "BSID_FROM_AN_PIPE: '{}' must be Int32 (found {:?})",
                        an_col_name, an_col.data_type()
                    ))?;
                let pp_arr = pp_col.as_any().downcast_ref::<Int32Array>()
                    .ok_or_else(|| anyhow::anyhow!(
                        "BSID_FROM_AN_PIPE: '{}' must be Int32 (found {:?})",
                        pp_col_name, pp_col.data_type()
                    ))?;

                let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 12);
                for i in 0..num_rows {
                    if an_arr.is_null(i) || pp_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let an_id = an_arr.value(i) as u64;
                        let pipe_pair_id = pp_arr.value(i) as u64;
                        let bsid_int: u64 = 0x120000000000u64
                            | ((an_id & 0x3FF) << 24)
                            | (pipe_pair_id & 0xFFFFFF);
                        builder.append_value(&format!("{:012x}", bsid_int));
                    }
                }
                return Ok((
                    Field::new(&config.output, DataType::Utf8, true),
                    Arc::new(builder.finish()),
                ));
            }
            "NULLIF" => {
                // NULLIF(col, N) — returns null when col is null or col == N, else col.
                // Preserves input type (Int32 or Int64). N must be a bare integer literal;
                // quoted strings and other types are rejected. Used to treat upstream
                // placeholder values (e.g. satellite_id=0 in incomplete carrier_header
                // messages) as missing so a downstream COALESCE can fall through.
                let parts: Vec<&str> = col_name.splitn(2, ',').collect();
                if parts.len() != 2 {
                    return Err(anyhow::anyhow!(
                        "NULLIF expects exactly 2 args (col, int_literal), got: {:?}", col_name
                    ));
                }
                let target_col = parts[0].trim();
                let lit_raw = parts[1].trim();
                if lit_raw.starts_with('\'') || lit_raw.starts_with('"') {
                    return Err(anyhow::anyhow!(
                        "NULLIF: literal must be a bare integer (got quoted: {:?})", lit_raw
                    ));
                }
                let lit: i64 = lit_raw.parse().map_err(|_| anyhow::anyhow!(
                    "NULLIF: literal must be an integer (got: {:?})", lit_raw
                ))?;
                let schema = batch.schema();
                let idx = schema.index_of(target_col)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for NULLIF", target_col))?;
                let col = batch.column(idx);
                match col.data_type() {
                    DataType::Int32 => {
                        let arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
                        let lit_i32 = lit as i32;
                        let mut builder = Int32Builder::with_capacity(num_rows);
                        for i in 0..num_rows {
                            if arr.is_null(i) || arr.value(i) == lit_i32 {
                                builder.append_null();
                            } else {
                                builder.append_value(arr.value(i));
                            }
                        }
                        return Ok((
                            Field::new(&config.output, DataType::Int32, true),
                            Arc::new(builder.finish()),
                        ));
                    }
                    DataType::Int64 => {
                        let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
                        let mut builder = Int64Builder::with_capacity(num_rows);
                        for i in 0..num_rows {
                            if arr.is_null(i) || arr.value(i) == lit {
                                builder.append_null();
                            } else {
                                builder.append_value(arr.value(i));
                            }
                        }
                        return Ok((
                            Field::new(&config.output, DataType::Int64, true),
                            Arc::new(builder.finish()),
                        ));
                    }
                    dt => return Err(anyhow::anyhow!(
                        "NULLIF: '{}' must be Int32 or Int64 (found {:?})", target_col, dt
                    )),
                }
            }
            "LOG10" => {
                // LOG10(col) — computes log base 10 of numeric column
                // Input column can be Int64, Int32, or Float64
                // Output is always Float64
                let schema = batch.schema();
                let idx = schema.index_of(col_name)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for LOG10", col_name))?;
                let col = batch.column(idx);

                let mut builder = Float64Builder::with_capacity(num_rows);

                if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                    for i in 0..num_rows {
                        if arr.is_null(i) || arr.value(i) <= 0.0 {
                            builder.append_null();
                        } else {
                            builder.append_value(arr.value(i).log10());
                        }
                    }
                } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                    for i in 0..num_rows {
                        if arr.is_null(i) || arr.value(i) <= 0 {
                            builder.append_null();
                        } else {
                            builder.append_value((arr.value(i) as f64).log10());
                        }
                    }
                } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                    for i in 0..num_rows {
                        if arr.is_null(i) || arr.value(i) <= 0 {
                            builder.append_null();
                        } else {
                            builder.append_value((arr.value(i) as f64).log10());
                        }
                    }
                } else {
                    return Err(anyhow::anyhow!("Column '{}' is not numeric (found {:?}) for LOG10", col_name, col.data_type()));
                }

                return Ok((
                    Field::new(&config.output, DataType::Float64, true),
                    Arc::new(builder.finish()),
                ));
            }
            "COPY" => {
                let schema = batch.schema();
                let idx = schema.index_of(col_name)
                    .map_err(|_| anyhow::anyhow!("Column '{}' not found for COPY", col_name))?;
                let col = batch.column(idx);
                let field = schema.field(idx);
                return Ok((
                    Field::new(&config.output, field.data_type().clone(), field.is_nullable()),
                    col.clone(),
                ));
            }
            _ => {}
        }
    }

    // Legacy: FORMAT(record_ts, 'pattern') with full string match.
    // Unreachable: every FORMAT(...) expression is handled by the "FORMAT" arm above.
    if config.expr.starts_with("FORMAT(record_ts,") {
        let pattern = config.expr
            .trim_start_matches("FORMAT(record_ts, '")
            .trim_end_matches("')")
            .to_string();
        let values = get_column_nullable(batch, "record_ts")
            .or_else(|_| get_column_nullable(batch, "timestamp"))?;

        let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 16);
        for val in &values {
            match val {
                Some(v) => {
                    let dt = Utc.timestamp_opt(*v, 0).unwrap();
                    builder.append_value(&format_datetime(&dt, &pattern));
                }
                None => builder.append_null(),
            }
        }
        return Ok((
            Field::new(&config.output, DataType::Utf8, true),
            Arc::new(builder.finish()),
        ));
    }

    // Compound expressions: "N * FUNC(col)" — for LOG10 conversions
    // Example: "10 * LOG10(avg_fl_sinr_linear)"
    if let Some(pos) = config.expr.find(" * ") {
        let prefix = config.expr[..pos].trim();
        let func_part = config.expr[pos + 3..].trim();

        if let Ok(multiplier) = prefix.parse::<f64>() {
            if let Some((func, col_name)) = parse_func_call(func_part) {
                if func == "LOG10" {
                    let schema = batch.schema();
                    let idx = schema.index_of(col_name)
                        .map_err(|_| anyhow::anyhow!("Column '{}' not found for LOG10", col_name))?;
                    let col = batch.column(idx);

                    let mut builder = Float64Builder::with_capacity(num_rows);

                    if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
                        for i in 0..num_rows {
                            if arr.is_null(i) || arr.value(i) <= 0.0 {
                                builder.append_null();
                            } else {
                                builder.append_value(multiplier * arr.value(i).log10());
                            }
                        }
                    } else if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
                        for i in 0..num_rows {
                            if arr.is_null(i) || arr.value(i) <= 0 {
                                builder.append_null();
                            } else {
                                builder.append_value(multiplier * (arr.value(i) as f64).log10());
                            }
                        }
                    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
                        for i in 0..num_rows {
                            if arr.is_null(i) || arr.value(i) <= 0 {
                                builder.append_null();
                            } else {
                                builder.append_value(multiplier * (arr.value(i) as f64).log10());
                            }
                        }
                    } else {
                        return Err(anyhow::anyhow!("Column '{}' is not numeric (found {:?}) for LOG10", col_name, col.data_type()));
                    }

                    return Ok((
                        Field::new(&config.output, DataType::Float64, true),
                        Arc::new(builder.finish()),
                    ));
                }
            }
        }
    }

    // Arithmetic expressions: "col / N", "col * N", "col + N", "col - N"
    // NULL input → NULL output. Division by zero → NULL output.
    if let Some((col_name, op, literal)) = try_parse_arithmetic(&config.expr) {
        let values = get_column_nullable(batch, col_name)?;
        let mut builder = Int64Builder::with_capacity(num_rows);
        for val in &values {
            match val {
                Some(v) => {
                    let result = match op {
                        '/' => if literal != 0 { Some(v / literal) } else { None },
                        '*' => Some(v * literal),
                        '+' => Some(v + literal),
                        '-' => Some(v - literal),
                        _ => unreachable!(),
                    };
                    match result {
                        Some(r) => builder.append_value(r),
                        None => builder.append_null(),
                    }
                }
                None => builder.append_null(),
            }
        }
        return Ok((
            Field::new(&config.output, DataType::Int64, true),
            Arc::new(builder.finish()),
        ));
    }

    // Unknown expression — output nulls. Warn once per expression (this runs per batch).
    static WARNED: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    let first = WARNED
        .get_or_init(Default::default)
        .lock()
        .map(|mut s| s.insert(format!("{}={}", config.output, config.expr)))
        .unwrap_or(false);
    if first {
        let expr = config.expr.trim();
        if batch.schema().index_of(expr).is_ok() {
            tracing::warn!(
                output = %config.output,
                expr = %config.expr,
                "derive: a bare column name is not an expression; the output is an all-NULL STRING column. Use COPY({}) to copy it",
                expr
            );
        } else {
            tracing::warn!(
                output = %config.output,
                expr = %config.expr,
                "derive: unrecognised expression; the output is an all-NULL STRING column"
            );
        }
    }
    let mut builder = StringBuilder::with_capacity(num_rows, 0);
    for _ in 0..num_rows {
        builder.append_null();
    }
    Ok((
        Field::new(&config.output, DataType::Utf8, true),
        Arc::new(builder.finish()),
    ))
}

fn format_datetime(dt: &chrono::DateTime<Utc>, pattern: &str) -> String {
    match pattern {
        "yyyy-MM-dd" => dt.format("%Y-%m-%d").to_string(),
        "yyyy-MM-dd-HH" => dt.format("%Y-%m-%d-%H").to_string(),
        "yyyy-MM-dd-HH-mm" => dt.format("%Y-%m-%d-%H-%M").to_string(),
        _ => dt.format(pattern).to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};

    fn batch_an_pipe(an: Vec<Option<i32>>, pp: Vec<Option<i32>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("access_network_id", DataType::Int32, true),
            Field::new("pipe_pair_id", DataType::Int32, true),
        ]));
        let an_arr = Arc::new(Int32Array::from(an)) as Arc<dyn arrow::array::Array>;
        let pp_arr = Arc::new(Int32Array::from(pp)) as Arc<dyn arrow::array::Array>;
        RecordBatch::try_new(schema, vec![an_arr, pp_arr]).unwrap()
    }

    /// Reference: bsid_int = 0x120000000000 | ((an_id & 0x3FF) << 24) | (pipe_pair_id & 0xFFFFFF)
    fn py_bsid(an_id: u64, pipe_pair_id: u64) -> String {
        let bsid_int = 0x120000000000u64 | ((an_id & 0x3FF) << 24) | (pipe_pair_id & 0xFFFFFF);
        format!("{:012x}", bsid_int)
    }

    #[test]
    fn bsid_from_an_pipe_basic() {
        // 3 rows: both present, an null, pp null.
        let batch = batch_an_pipe(
            vec![Some(42), None, Some(7)],
            vec![Some(0x123456), Some(0xABCDEF), None],
        );
        let cfg = DeriveConfig {
            output: "bsid_calc".into(),
            expr: "BSID_FROM_AN_PIPE(access_network_id, pipe_pair_id)".into(),
        };
        let out = apply_derive(&batch, &[cfg]).unwrap();
        let bsid = out
            .column(out.schema().index_of("bsid_calc").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(!bsid.is_null(0));
        assert_eq!(bsid.value(0), py_bsid(42, 0x123456));
        assert!(bsid.is_null(1), "an_id null → output null");
        assert!(bsid.is_null(2), "pipe_pair_id null → output null");
    }

    #[test]
    fn bsid_from_an_pipe_masks_high_bits() {
        // an_id has bits above 10; pipe_pair_id has bits above 24. Output must mask.
        let an_id: i32 = 0x7FFF;       // only low 10 bits should contribute
        let pipe_pair_id: i32 = 0x7F123456; // only low 24 bits should contribute
        let batch = batch_an_pipe(vec![Some(an_id)], vec![Some(pipe_pair_id)]);
        let cfg = DeriveConfig {
            output: "bsid_calc".into(),
            expr: "BSID_FROM_AN_PIPE(access_network_id, pipe_pair_id)".into(),
        };
        let out = apply_derive(&batch, &[cfg]).unwrap();
        let bsid = out
            .column(out.schema().index_of("bsid_calc").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(bsid.value(0), py_bsid(an_id as u64, pipe_pair_id as u64));
        // Output is exactly 12 chars (lowercase hex, zero-padded).
        assert_eq!(bsid.value(0).len(), 12);
        assert!(bsid.value(0).chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    }

    #[test]
    fn coalesce_int32() {
        // Build a batch with two Int32 columns: beam_id (left) and beam_id_lookup (right).
        let schema = Arc::new(Schema::new(vec![
            Field::new("beam_id", DataType::Int32, true),
            Field::new("beam_id_lookup", DataType::Int32, true),
        ]));
        // rows: (10, 99)→10, (null, 99)→99, (null, null)→null, (5, null)→5
        let left = Arc::new(Int32Array::from(vec![Some(10), None, None, Some(5)]))
            as Arc<dyn arrow::array::Array>;
        let right = Arc::new(Int32Array::from(vec![Some(99), Some(99), None, None]))
            as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(schema, vec![left, right]).unwrap();

        let cfg = DeriveConfig {
            output: "beam_id".into(),
            expr: "COALESCE(beam_id, beam_id_lookup)".into(),
        };
        let out = apply_derive(&batch, &[cfg]).unwrap();
        let col = out
            .column(out.schema().index_of("beam_id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(col.value(0), 10);
        assert_eq!(col.value(1), 99);
        assert!(col.is_null(2));
        assert_eq!(col.value(3), 5);
        // Output column retains Int32 type.
        assert_eq!(
            out.schema().field_with_name("beam_id").unwrap().data_type(),
            &DataType::Int32
        );
    }

    #[test]
    fn coalesce_int32_int64_promotes_to_int64() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a_i32", DataType::Int32, true),
            Field::new("b_i64", DataType::Int64, true),
        ]));
        let a = Arc::new(Int32Array::from(vec![None, Some(7)])) as Arc<dyn arrow::array::Array>;
        let b = Arc::new(Int64Array::from(vec![Some(42_i64), Some(99_i64)]))
            as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(schema, vec![a, b]).unwrap();

        let cfg = DeriveConfig {
            output: "out".into(),
            expr: "COALESCE(a_i32, b_i64)".into(),
        };
        let out = apply_derive(&batch, &[cfg]).unwrap();
        let col = out
            .column(out.schema().index_of("out").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 42);
        assert_eq!(col.value(1), 7);
        assert_eq!(
            out.schema().field_with_name("out").unwrap().data_type(),
            &DataType::Int64
        );
    }

    #[test]
    fn coalesce_then_synthesis_pipeline() {
        // End-to-end shape used by the pipeline YAML:
        // derive bsid_calc from (an, pp); then COALESCE(bsid, bsid_calc).
        let schema = Arc::new(Schema::new(vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new("access_network_id", DataType::Int32, true),
            Field::new("pipe_pair_id", DataType::Int32, true),
        ]));
        // row 0: existing bsid present → keep "deadbeef"
        // row 1: bsid null + valid an/pp → synthesize
        // row 2: bsid null + an null → output null
        let bsid_col = Arc::new(StringArray::from(vec![Some("deadbeef"), None, None]))
            as Arc<dyn arrow::array::Array>;
        let an_col = Arc::new(Int32Array::from(vec![Some(0), Some(42), None]))
            as Arc<dyn arrow::array::Array>;
        let pp_col = Arc::new(Int32Array::from(vec![Some(0), Some(0x123456), Some(0x123456)]))
            as Arc<dyn arrow::array::Array>;
        let batch =
            RecordBatch::try_new(schema, vec![bsid_col, an_col, pp_col]).unwrap();

        let cfgs = vec![
            DeriveConfig {
                output: "bsid_calc".into(),
                expr: "BSID_FROM_AN_PIPE(access_network_id, pipe_pair_id)".into(),
            },
            DeriveConfig {
                output: "bsid".into(),
                expr: "COALESCE(bsid, bsid_calc)".into(),
            },
        ];
        let out = apply_derive(&batch, &cfgs).unwrap();
        let bsid = out
            .column(out.schema().index_of("bsid").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(bsid.value(0), "deadbeef");
        assert_eq!(bsid.value(1), py_bsid(42, 0x123456));
        assert!(bsid.is_null(2));
    }

    #[test]
    fn nullif_int32_zero() {
        // Rows: (5)→5, (0)→null, (null)→null, (-1)→-1
        let schema = Arc::new(Schema::new(vec![
            Field::new("satellite_id", DataType::Int32, true),
        ]));
        let col = Arc::new(Int32Array::from(vec![Some(5), Some(0), None, Some(-1)]))
            as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();

        let cfg = DeriveConfig {
            output: "satellite_id".into(),
            expr: "NULLIF(satellite_id, 0)".into(),
        };
        let out = apply_derive(&batch, &[cfg]).unwrap();
        let arr = out
            .column(out.schema().index_of("satellite_id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(arr.value(0), 5);
        assert!(arr.is_null(1));
        assert!(arr.is_null(2));
        assert_eq!(arr.value(3), -1);
        // Output type preserved as Int32.
        assert_eq!(
            out.schema().field_with_name("satellite_id").unwrap().data_type(),
            &DataType::Int32
        );
    }

    #[test]
    fn nullif_int64_nonzero_literal() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
        ]));
        let col = Arc::new(Int64Array::from(vec![Some(42_i64), Some(-1_i64), Some(0_i64), None]))
            as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();

        let cfg = DeriveConfig {
            output: "v".into(),
            expr: "NULLIF(v, -1)".into(),
        };
        let out = apply_derive(&batch, &[cfg]).unwrap();
        let arr = out
            .column(out.schema().index_of("v").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(arr.value(0), 42);
        assert!(arr.is_null(1));        // matched the literal
        assert_eq!(arr.value(2), 0);    // NOT the literal — preserved
        assert!(arr.is_null(3));        // input null
        assert_eq!(
            out.schema().field_with_name("v").unwrap().data_type(),
            &DataType::Int64
        );
    }

    #[test]
    fn nullif_then_coalesce_replaces_placeholder() {
        // End-to-end shape from the pipeline YAML: NULLIF first, then COALESCE.
        // Row 0: real value 107   → keeps 107
        // Row 1: placeholder 0    → becomes null → COALESCE falls through to lookup 207
        // Row 2: null + null      → null + null → null
        let schema = Arc::new(Schema::new(vec![
            Field::new("satellite_id", DataType::Int32, true),
            Field::new("sat_id_lookup", DataType::Int64, true),
        ]));
        let sat = Arc::new(Int32Array::from(vec![Some(107), Some(0), None]))
            as Arc<dyn arrow::array::Array>;
        let lookup = Arc::new(Int64Array::from(vec![Some(999_i64), Some(207_i64), None]))
            as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(schema, vec![sat, lookup]).unwrap();

        let cfgs = vec![
            DeriveConfig {
                output: "satellite_id".into(),
                expr: "NULLIF(satellite_id, 0)".into(),
            },
            DeriveConfig {
                output: "satellite_id".into(),
                expr: "COALESCE(satellite_id, sat_id_lookup)".into(),
            },
        ];
        let out = apply_derive(&batch, &cfgs).unwrap();
        // Output is Int64 because the COALESCE step promoted Int32 + Int64 → Int64.
        let arr = out
            .column(out.schema().index_of("satellite_id").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(arr.value(0), 107);
        assert_eq!(arr.value(1), 207);  // fell through to lookup
        assert!(arr.is_null(2));
    }

    #[test]
    fn nullif_rejects_quoted_literal() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int32, true),
        ]));
        let col = Arc::new(Int32Array::from(vec![Some(0)])) as Arc<dyn arrow::array::Array>;
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();

        let cfg = DeriveConfig {
            output: "v".into(),
            expr: "NULLIF(v, '0')".into(),
        };
        let err = apply_derive(&batch, &[cfg]).unwrap_err().to_string();
        assert!(err.contains("NULLIF"), "expected NULLIF error, got: {}", err);
    }

    // ── JSON_SET ────────────────────────────────────────────────────────────

    fn batch_json(json: Vec<Option<&str>>, val: Vec<Option<&str>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("config_json", DataType::Utf8, true),
            Field::new("state", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(schema, vec![
            Arc::new(StringArray::from(json)) as Arc<dyn arrow::array::Array>,
            Arc::new(StringArray::from(val)) as Arc<dyn arrow::array::Array>,
        ]).unwrap()
    }

    fn json_set(batch: &RecordBatch, expr: &str) -> Vec<Option<String>> {
        let cfg = DeriveConfig { output: "config_json".to_string(), expr: expr.to_string() };
        let out = apply_derive(batch, &[cfg]).unwrap();
        let col = out.column_by_name("config_json").unwrap()
            .as_any().downcast_ref::<StringArray>().unwrap();
        (0..col.len()).map(|i| if col.is_null(i) { None } else { Some(col.value(i).to_string()) }).collect()
    }

    const SET_STATE: &str = "JSON_SET(config_json, 'operational_state', state)";

    #[test]
    fn json_set_appends_key_keeping_original_text() {
        let b = batch_json(vec![Some(r#"{"b":"1","a":"2"}"#)], vec![Some("disabled")]);
        assert_eq!(json_set(&b, SET_STATE), vec![Some(r#"{"b":"1","a":"2","operational_state":"disabled"}"#.to_string())]);
    }

    #[test]
    fn json_set_null_value_leaves_json_unchanged() {
        let b = batch_json(vec![Some(r#"{"a":"1"}"#), None], vec![None, None]);
        assert_eq!(json_set(&b, SET_STATE), vec![Some(r#"{"a":"1"}"#.to_string()), None]);
    }

    #[test]
    fn json_set_null_or_empty_object_gets_single_key() {
        let b = batch_json(vec![None, Some("{}"), Some(" { } ")], vec![Some("enabled"); 3]);
        let want = Some(r#"{"operational_state":"enabled"}"#.to_string());
        assert_eq!(json_set(&b, SET_STATE), vec![want.clone(), want.clone(), want]);
    }

    #[test]
    fn json_set_replaces_existing_key() {
        let b = batch_json(vec![Some(r#"{"operational_state":"enabled","a":"1"}"#)], vec![Some("disabled")]);
        let out = json_set(&b, SET_STATE)[0].clone().unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["operational_state"], "disabled");
        assert_eq!(v["a"], "1");
        assert_eq!(v.as_object().unwrap().len(), 2);
    }

    #[test]
    fn json_set_escapes_value() {
        let b = batch_json(vec![Some("{}")], vec![Some(r#"say "hi"\"#)]);
        let out = json_set(&b, SET_STATE)[0].clone().unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["operational_state"], r#"say "hi"\"#);
    }

    #[test]
    fn json_set_non_object_json_is_left_unchanged() {
        let b = batch_json(vec![Some("not json"), Some("[1,2]")], vec![Some("x"), Some("x")]);
        assert_eq!(json_set(&b, SET_STATE), vec![Some("not json".to_string()), Some("[1,2]".to_string())]);
    }

    #[test]
    fn json_set_wrong_args_is_an_error() {
        let b = batch_json(vec![Some("{}")], vec![Some("x")]);
        for expr in ["JSON_SET(config_json, state)", "JSON_SET(config_json, state, state)", "JSON_SET(config_json, 'k', 'lit')"] {
            let cfg = DeriveConfig { output: "o".to_string(), expr: expr.to_string() };
            let err = apply_derive(&b, &[cfg]).unwrap_err().to_string();
            assert!(err.contains("JSON_SET"), "{expr}: {err}");
        }
    }
}
