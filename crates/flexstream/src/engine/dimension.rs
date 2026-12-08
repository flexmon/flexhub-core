//! BigQuery dimension loader for slowly-changing-dimension JOINs.
//!
//! Loads a dimension table from BigQuery into a `LookupTable` (DashMap) at startup,
//! then periodically refreshes it on a configurable interval. Uses the BQ REST API
//! with the existing `gcp_auth` ADC for authentication — no heavy BQ client crate needed.

use std::sync::Arc;
use std::time::Instant;

use reqwest::Client;
use serde::Deserialize;
use tracing::{info, warn};

use crate::config::pipeline::JoinConfig;
use crate::engine::join::{LookupTable, LookupValue};

// ─── BQ REST API Response Types ───

#[derive(Debug, Deserialize)]
struct BqQueryResponse {
    #[serde(default)]
    schema: Option<BqSchema>,
    #[serde(default)]
    rows: Option<Vec<BqRow>>,
    #[serde(rename = "totalRows")]
    #[allow(dead_code)]
    total_rows: Option<String>,
    #[serde(rename = "jobComplete")]
    #[allow(dead_code)]
    job_complete: Option<bool>,
    #[serde(rename = "pageToken")]
    page_token: Option<String>,
    #[serde(rename = "jobReference")]
    job_reference: Option<BqJobRef>,
}

#[derive(Debug, Deserialize)]
struct BqSchema {
    fields: Vec<BqField>,
}

#[derive(Debug, Deserialize)]
struct BqField {
    name: String,
    #[serde(rename = "type")]
    field_type: String,
}

fn bq_field_type_to_arrow(bq_type: &str) -> arrow::datatypes::DataType {
    match bq_type.to_uppercase().as_str() {
        "INTEGER" | "INT64" => arrow::datatypes::DataType::Int64,
        "FLOAT" | "FLOAT64" | "NUMERIC" | "BIGNUMERIC" => arrow::datatypes::DataType::Float64,
        "INT32" => arrow::datatypes::DataType::Int32,
        _ => arrow::datatypes::DataType::Utf8,
    }
}

/// Resolve an explicit column_types override string to an Arrow DataType.
/// Called when the YAML `column_types:` map overrides the BQ-inferred schema type.
fn col_type_override_to_arrow(type_str: &str) -> arrow::datatypes::DataType {
    match type_str.to_lowercase().as_str() {
        "int64" | "integer" | "int" => arrow::datatypes::DataType::Int64,
        "int32" => arrow::datatypes::DataType::Int32,
        "float64" | "float" | "double" => arrow::datatypes::DataType::Float64,
        "bool" | "boolean" => arrow::datatypes::DataType::Boolean,
        _ => arrow::datatypes::DataType::Utf8,
    }
}

#[derive(Debug, Deserialize)]
struct BqRow {
    f: Vec<BqCell>,
}

#[derive(Debug, Deserialize)]
struct BqCell {
    v: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct BqJobRef {
    #[serde(rename = "jobId")]
    job_id: String,
    #[serde(default)]
    location: Option<String>,
}

// ─── Composite Key Builder ───

/// Build a composite join key by concatenating field values with a separator.
///
/// Example: fields ["T1001", "aabbccdd"] with separator ":" → "T1001:aabbccdd"
pub fn build_composite_key(values: &[&str], separator: &str) -> String {
    let total_len: usize = values.iter().map(|v| v.len()).sum::<usize>()
        + separator.len() * values.len().saturating_sub(1);
    let mut key = String::with_capacity(total_len);
    for (i, v) in values.iter().enumerate() {
        if i > 0 { key.push_str(separator); }
        key.push_str(v);
    }
    key
}

/// Build a composite key from a BQ row using field indices.
/// Returns `None` if any key field is NULL — NULL-keyed dimension rows are excluded
/// from the lookup table because NULL cannot be meaningfully joined against.
///
/// Handles both JSON String and JSON Number values: BQ REST API traditionally returns
/// all values as strings, but SAFE_CAST expressions may return JSON Numbers. Both are
/// converted to their string representation for composite key building.
fn build_key_from_bq_row(row: &BqRow, field_indices: &[usize], separator: &str) -> Option<String> {
    let mut parts: Vec<String> = Vec::with_capacity(field_indices.len());
    for &idx in field_indices {
        match row.f.get(idx).and_then(|cell| cell.v.as_ref()) {
            Some(serde_json::Value::String(s)) => parts.push(s.clone()),
            Some(serde_json::Value::Number(n)) => parts.push(n.to_string()),
            Some(serde_json::Value::Bool(b)) => parts.push(b.to_string()),
            None | Some(serde_json::Value::Null) => return None, // NULL key field → exclude row
            Some(v) => parts.push(v.to_string()),
        }
    }
    Some(build_composite_key(&parts.iter().map(|s| s.as_str()).collect::<Vec<_>>(), separator))
}

/// Extract select column values from a BQ row as LookupValues, coercing each cell
/// to the declared Arrow type for that select column.
///
/// BigQuery's REST API returns EVERY cell value as a JSON string (e.g. a FLOAT64
/// `2.5` arrives as `"2.5"`), so numeric columns MUST be parsed here — otherwise
/// they land as `LookupValue::Utf8` while `get_column_types()` reports `Float64`,
/// and every downstream enrich lookup (which matches on the exact variant) fails.
/// `select_types` mirrors the types set via `set_column_types`, so the stored
/// variant always matches the type the enrich stage dispatches on.
fn extract_select_values(
    row: &BqRow,
    select_indices: &[usize],
    select_types: &[arrow::datatypes::DataType],
) -> Vec<LookupValue> {
    use arrow::datatypes::DataType;
    select_indices.iter().enumerate().map(|(pos, &idx)| {
        let ty = select_types.get(pos).unwrap_or(&DataType::Utf8);
        let cell = row.f.get(idx).and_then(|cell| cell.v.as_ref());
        match cell {
            None | Some(serde_json::Value::Null) => LookupValue::Null,
            Some(value) => match ty {
                DataType::Float64 => match value {
                    serde_json::Value::Number(n) => n.as_f64().map(LookupValue::Float64).unwrap_or(LookupValue::Null),
                    serde_json::Value::String(s) => s.parse::<f64>().map(LookupValue::Float64).unwrap_or(LookupValue::Null),
                    _ => LookupValue::Null,
                },
                DataType::Int64 => match value {
                    serde_json::Value::Number(n) => n.as_i64().map(LookupValue::Int64)
                        .or_else(|| n.as_f64().map(|f| LookupValue::Int64(f as i64)))
                        .unwrap_or(LookupValue::Null),
                    serde_json::Value::String(s) => s.parse::<i64>().ok()
                        .or_else(|| s.parse::<f64>().ok().map(|f| f as i64))
                        .map(LookupValue::Int64).unwrap_or(LookupValue::Null),
                    _ => LookupValue::Null,
                },
                DataType::Int32 => match value {
                    serde_json::Value::Number(n) => n.as_i64().map(|i| LookupValue::Int32(i as i32)).unwrap_or(LookupValue::Null),
                    serde_json::Value::String(s) => s.parse::<i32>().ok()
                        .or_else(|| s.parse::<f64>().ok().map(|f| f as i32))
                        .map(LookupValue::Int32).unwrap_or(LookupValue::Null),
                    _ => LookupValue::Null,
                },
                DataType::Boolean => match value {
                    serde_json::Value::Bool(b) => LookupValue::Boolean(*b),
                    serde_json::Value::String(s) => s.parse::<bool>().map(LookupValue::Boolean).unwrap_or(LookupValue::Null),
                    _ => LookupValue::Null,
                },
                _ => match value {
                    serde_json::Value::String(s) => LookupValue::Utf8(s.clone()),
                    serde_json::Value::Number(n) => LookupValue::Utf8(n.to_string()),
                    serde_json::Value::Bool(b) => LookupValue::Utf8(b.to_string()),
                    other => LookupValue::Utf8(other.to_string()),
                },
            },
        }
    }).collect()
}

// ─── BQ Query Execution ───

/// Build a dedicated HTTP client for BQ API calls.
///
/// Uses a short pool idle timeout to prevent stale TCP connections from causing
/// silent hangs during long-running polling loops.
fn bq_http_client() -> Client {
    reqwest::Client::builder()
        .pool_idle_timeout(std::time::Duration::from_secs(20))
        .pool_max_idle_per_host(2)
        .connect_timeout(std::time::Duration::from_secs(30))
        .timeout(std::time::Duration::from_secs(120))
        .build()
        .expect("failed to build BQ HTTP client")
}

/// Execute a BQ query and return all rows, following pagination via pageToken.
///
/// Large dimension tables (>100K rows) return paginated results. After the initial
/// `/queries` POST, we follow `pageToken` using the `getQueryResults` endpoint
/// until all pages are consumed.
///
/// Uses a dedicated reqwest client with short pool idle timeout to avoid stale
/// connections causing silent hangs during the polling loop.
async fn bq_query(
    _client: &Client,
    project: &str,
    sql: &str,
    location: Option<&str>,
) -> Result<BqQueryResponse, String> {
    // Use a dedicated client to avoid connection pool issues
    let client = bq_http_client();

    // Get ADC token
    let auth = gcp_auth::provider()
        .await
        .map_err(|e| format!("GCP auth provider error: {}", e))?;
    let token = auth
        .token(&["https://www.googleapis.com/auth/cloud-platform"])
        .await
        .map_err(|e| format!("GCP token error: {}", e))?;

    // Log SA identity for debugging
    if let Ok(resp) = client.get("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email")
        .header("Metadata-Flavor", "Google")
        .send().await {
        if let Ok(email) = resp.text().await {
            info!(sa_email = %email, token_len = token.as_str().len(), "BQ dimension auth identity");
        }
    }

    let url = format!(
        "https://bigquery.googleapis.com/bigquery/v2/projects/{}/queries",
        project
    );

    let mut body = serde_json::json!({
        "query": sql,
        "useLegacySql": false,
        "maxResults": 100000,
        "timeoutMs": 30000,
    });
    if let Some(loc) = location {
        body["location"] = serde_json::Value::String(loc.to_string());
    }

    info!("BQ POST sending query to {}", url);

    let resp = client.post(&url)
        .bearer_auth(token.as_str())
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("BQ query HTTP error: {}", e))?;

    info!(status = %resp.status(), "BQ POST response received");

    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(format!("BQ query failed ({}): {}", status, text));
    }

    let resp_text = resp.text().await
        .map_err(|e| format!("BQ response body read error: {}", e))?;
    info!(body_len = resp_text.len(), "BQ response body received");

    let mut result: BqQueryResponse = serde_json::from_str(&resp_text)
        .map_err(|e| {
            let preview = if resp_text.len() > 500 { &resp_text[..500] } else { &resp_text };
            format!("BQ response parse error: {} — body preview: {}", e, preview)
        })?;

    info!(
        job_complete = ?result.job_complete,
        total_rows = ?result.total_rows,
        has_page_token = result.page_token.is_some(),
        "BQ initial response parsed"
    );

    // ── Poll for completion if jobComplete is false ──
    if result.job_complete == Some(false) {
        let job_ref = result.job_reference.as_ref()
            .ok_or("BQ response missing jobReference while polling")?;
        let job_id = job_ref.job_id.clone();
        let job_location = job_ref.location.clone();

        info!(job_id = %job_id, "BQ query not complete, entering polling loop");

        for attempt in 1..=600u32 {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;

            // Poll with maxResults=0 to get job status only (no row data).
            let mut poll_url = format!(
                "https://bigquery.googleapis.com/bigquery/v2/projects/{}/queries/{}?maxResults=0&timeoutMs=10000",
                project, job_id
            );
            if let Some(ref loc) = job_location {
                poll_url.push_str(&format!("&location={}", loc));
            }

            if attempt % 5 == 1 {
                info!(attempt, job_id = %job_id, "BQ polling attempt");
            }

            // Fresh token for each poll to avoid expiry on long-running queries
            let poll_token = match auth.token(&["https://www.googleapis.com/auth/cloud-platform"]).await {
                Ok(t) => t,
                Err(e) => {
                    warn!(attempt, error = %e, "BQ poll token refresh failed, retrying");
                    continue;
                }
            };

            let poll_resp = match client.get(&poll_url)
                .bearer_auth(poll_token.as_str())
                .send()
                .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!(attempt, error = %e, "BQ poll HTTP error, retrying");
                    continue;
                }
            };

            if !poll_resp.status().is_success() {
                let status = poll_resp.status();
                warn!(attempt, status = %status, "BQ poll non-200 response, retrying");
                continue;
            }

            result = match poll_resp.json::<BqQueryResponse>().await {
                Ok(r) => r,
                Err(e) => {
                    warn!(attempt, error = %e, "BQ poll body parse error, retrying");
                    continue;
                }
            };

            if result.job_complete != Some(false) {
                info!(attempt, "BQ query completed after polling");

                // Poll used maxResults=0 — now fetch first page of actual results.
                let mut fetch_url = format!(
                    "https://bigquery.googleapis.com/bigquery/v2/projects/{}/queries/{}?maxResults=100000",
                    project, job_id
                );
                if let Some(ref loc) = job_location {
                    fetch_url.push_str(&format!("&location={}", loc));
                }
                info!("Fetching first page of BQ results");
                let fetch_resp = client.get(&fetch_url)
                    .bearer_auth(poll_token.as_str())
                    .send()
                    .await
                    .map_err(|e| format!("BQ result fetch HTTP error: {}", e))?;

                if !fetch_resp.status().is_success() {
                    return Err(format!("BQ result fetch failed ({})", fetch_resp.status()));
                }
                result = fetch_resp.json::<BqQueryResponse>()
                    .await
                    .map_err(|e| format!("BQ result parse error: {}", e))?;

                info!(
                    rows = result.rows.as_ref().map(|r| r.len()).unwrap_or(0),
                    has_page_token = result.page_token.is_some(),
                    "First page of BQ results fetched"
                );
                break;
            }

            if attempt == 600 {
                return Err("BQ query did not complete after 1200s of polling".to_string());
            }
        }
    }

    // ── Pagination: follow pageToken for large result sets ──
    if result.page_token.is_some() {
        let job_ref = result.job_reference.as_ref()
            .ok_or("BQ paginated response missing jobReference")?;
        let job_id = job_ref.job_id.clone();
        let location = job_ref.location.clone();

        let mut all_rows = result.rows.take().unwrap_or_default();
        let mut page_token = result.page_token.take();
        let mut page_num = 1u32;

        while let Some(ref token_val) = page_token {
            page_num += 1;
            let mut page_url = format!(
                "https://bigquery.googleapis.com/bigquery/v2/projects/{}/queries/{}?maxResults=100000&pageToken={}",
                project, job_id, token_val
            );
            if let Some(ref loc) = location {
                page_url.push_str(&format!("&location={}", loc));
            }

            // Fresh token for each page to avoid expiry
            let page_token_val = auth.token(&["https://www.googleapis.com/auth/cloud-platform"])
                .await
                .map_err(|e| format!("BQ pagination token error: {}", e))?;

            let page_resp = client.get(&page_url)
                .bearer_auth(page_token_val.as_str())
                .send()
                .await
                .map_err(|e| format!("BQ pagination HTTP error (page {}): {}", page_num, e))?;

            if !page_resp.status().is_success() {
                let status = page_resp.status();
                let text = page_resp.text().await.unwrap_or_default();
                return Err(format!("BQ pagination failed (page {}, {}): {}", page_num, status, text));
            }

            let page_result: BqQueryResponse = page_resp
                .json()
                .await
                .map_err(|e| format!("BQ page {} parse error: {}", page_num, e))?;

            if let Some(mut rows) = page_result.rows {
                info!(page = page_num, rows = rows.len(), "Fetched BQ dimension page");
                all_rows.append(&mut rows);
            }

            page_token = page_result.page_token;
        }

        info!(
            total_pages = page_num,
            total_rows = all_rows.len(),
            "BQ dimension pagination complete"
        );
        result.rows = Some(all_rows);
    }

    Ok(result)
}

// ─── Snapshot Query (RecordBatch) ───

/// Run a BQ query and return the whole result as one Arrow batch.
///
/// Used by `state_bootstrap` to read a snapshot. INT64/FLOAT64/BOOL map to
/// their Arrow types, everything else (STRING, TIMESTAMP, NUMERIC, JSON,
/// nested or repeated values) is returned as `Utf8`; a state table casts to
/// its declared column types on upsert.
pub async fn bq_query_batch(
    project: &str,
    sql: &str,
    location: Option<&str>,
) -> Result<arrow::record_batch::RecordBatch, String> {
    let client = bq_http_client();
    let resp = bq_query(&client, project, sql, location).await?;
    bq_response_to_batch(&resp)
}

fn bq_snapshot_type(bq_type: &str) -> arrow::datatypes::DataType {
    use arrow::datatypes::DataType;
    match bq_type.to_uppercase().as_str() {
        "INTEGER" | "INT64" => DataType::Int64,
        "FLOAT" | "FLOAT64" => DataType::Float64,
        "BOOLEAN" | "BOOL" => DataType::Boolean,
        _ => DataType::Utf8,
    }
}

fn bq_response_to_batch(resp: &BqQueryResponse) -> Result<arrow::record_batch::RecordBatch, String> {
    use arrow::array::{ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
    use arrow::datatypes::{DataType, Field, Schema};

    let schema = resp.schema.as_ref().ok_or("BQ response missing schema")?;
    let rows: &[BqRow] = resp.rows.as_deref().unwrap_or(&[]);
    let fields: Vec<Field> = schema
        .fields
        .iter()
        .map(|f| Field::new(&f.name, bq_snapshot_type(&f.field_type), true))
        .collect();

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    for (idx, field) in fields.iter().enumerate() {
        fn cell(row: &BqRow, idx: usize) -> Option<&serde_json::Value> {
            row.f.get(idx).and_then(|c| c.v.as_ref()).filter(|v| !v.is_null())
        }
        let bad = |row_no: usize, v: &serde_json::Value| {
            format!("BQ column '{}' row {}: cannot read {} as {:?}", field.name(), row_no, v, field.data_type())
        };
        let array: ArrayRef = match field.data_type() {
            DataType::Int64 => {
                let mut b = Int64Builder::with_capacity(rows.len());
                for (n, row) in rows.iter().enumerate() {
                    match cell(row, idx) {
                        None => b.append_null(),
                        Some(v) => b.append_value(
                            v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_i64()).ok_or_else(|| bad(n, v))?,
                        ),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float64 => {
                let mut b = Float64Builder::with_capacity(rows.len());
                for (n, row) in rows.iter().enumerate() {
                    match cell(row, idx) {
                        None => b.append_null(),
                        Some(v) => b.append_value(
                            v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_f64()).ok_or_else(|| bad(n, v))?,
                        ),
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(rows.len());
                for (n, row) in rows.iter().enumerate() {
                    match cell(row, idx) {
                        None => b.append_null(),
                        Some(v) => b.append_value(
                            v.as_str().and_then(|s| s.parse().ok()).or_else(|| v.as_bool()).ok_or_else(|| bad(n, v))?,
                        ),
                    }
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for row in rows {
                    match cell(row, idx) {
                        None => b.append_null(),
                        Some(serde_json::Value::String(s)) => b.append_value(s),
                        Some(other) => b.append_value(other.to_string()),
                    }
                }
                Arc::new(b.finish())
            }
        };
        columns.push(array);
    }

    arrow::record_batch::RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .map_err(|e| format!("BQ response to Arrow: {}", e))
}

// ─── Dimension Load ───

/// Load a dimension table from BQ into a LookupTable.
/// Returns the number of rows loaded.
pub async fn load_dimension(
    cfg: &JoinConfig,
    table: &LookupTable,
    client: &Client,
) -> Result<usize, String> {
    let project = cfg.project.as_deref()
        .ok_or("dimension join: 'project' is required")?;
    let sql = cfg.bq_query_sql();
    let alias = cfg.effective_alias();

    let start = Instant::now();
    info!(alias = %alias, sql = %sql, "Loading dimension table from BigQuery");

    let resp = bq_query(client, project, &sql, cfg.location.as_deref()).await?;

    let schema = resp.schema.as_ref()
        .ok_or("BQ response missing schema")?;
    let rows = resp.rows.as_ref()
        .ok_or("BQ response missing rows")?;

    // Resolve field indices from schema
    let key_cfg = cfg.effective_key();

    let key_field_indices: Vec<usize> = key_cfg.dimension_fields.iter()
        .map(|name| {
            schema.fields.iter().position(|f| f.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| format!("dimension key field '{}' not found in BQ schema", name))
        })
        .collect::<Result<_, _>>()?;

    let select_indices: Vec<usize> = cfg.select.iter()
        .map(|name| {
            schema.fields.iter().position(|f| f.name.eq_ignore_ascii_case(name))
                .ok_or_else(|| format!("dimension select field '{}' not found in BQ schema", name))
        })
        .collect::<Result<_, _>>()?;

    // Set Arrow column types inferred from BQ schema so LookupTable::enrich() allocates
    // the correct builders. OnceLock means the first call wins (idempotent on refresh).
    // column_types overrides in the YAML take priority over BQ-inferred types — use this
    // when the BQ dimension table stores integer IDs as STRING but the pipeline needs Int64.
    let select_types: Vec<arrow::datatypes::DataType> = select_indices.iter()
        .zip(cfg.select.iter())
        .map(|(&idx, col_name)| {
            if let Some(override_str) = cfg.column_types.get(col_name) {
                col_type_override_to_arrow(override_str)
            } else {
                bq_field_type_to_arrow(&schema.fields[idx].field_type)
            }
        })
        .collect();
    table.set_column_types(select_types.clone());

    // Build entries — rows with NULL key fields are filtered out.
    let entries: Vec<(String, Vec<LookupValue>)> = rows.iter()
        .filter_map(|row| {
            let key = build_key_from_bq_row(row, &key_field_indices, &key_cfg.separator)?;
            let values = extract_select_values(row, &select_indices, &select_types);
            Some((key, values))
        })
        .collect();

    let count = entries.len();

    // Build the new map aside and swap it in: lookups keep hitting the old
    // rows until the new ones are complete.
    table.replace_all(entries);

    let elapsed = start.elapsed();
    info!(
        alias = %alias,
        rows = count,
        elapsed_ms = elapsed.as_millis(),
        "Dimension table loaded from BigQuery"
    );

    Ok(count)
}

/// Load a dimension table keyed by i32 (for array_enrich stage).
/// Returns a HashMap<i32, Vec<LookupValue>> where the key is the i32 ID column.
pub(crate) async fn load_i32_keyed_dimension(
    client: &Client,
    project: &str,
    sql: &str,
    key_col_name: &str,
    select_col_names: &[&str],
) -> Result<std::collections::HashMap<i32, Vec<LookupValue>>, String> {
    let resp = bq_query(client, project, sql, None).await?;

    let schema = resp.schema.as_ref().ok_or("BQ response missing schema")?;
    let rows = resp.rows.as_ref().ok_or("BQ response missing rows")?;

    let key_idx = schema.fields.iter().position(|f| f.name.eq_ignore_ascii_case(key_col_name))
        .ok_or_else(|| format!("array_enrich: key column '{}' not found in BQ schema (fields: {:?})",
            key_col_name, schema.fields.iter().map(|f| &f.name).collect::<Vec<_>>()))?;

    let select_indices: Vec<usize> = select_col_names.iter()
        .map(|col| {
            schema.fields.iter().position(|f| f.name.eq_ignore_ascii_case(col))
                .ok_or_else(|| format!("array_enrich: field '{}' not found in BQ schema", col))
        })
        .collect::<Result<_, _>>()?;

    // Infer Arrow types from the BQ schema so numeric cells (returned as JSON
    // strings) are parsed to the matching LookupValue variant, not left as Utf8.
    let select_types: Vec<arrow::datatypes::DataType> = select_indices.iter()
        .map(|&idx| bq_field_type_to_arrow(&schema.fields[idx].field_type))
        .collect();

    let mut map = std::collections::HashMap::with_capacity(rows.len());
    for row in rows {
        let key_val = match row.f.get(key_idx).and_then(|c| c.v.as_ref()) {
            Some(serde_json::Value::String(s)) => s.parse::<i32>().ok(),
            Some(serde_json::Value::Number(n)) => n.as_i64().map(|v| v as i32),
            _ => None,
        };
        let key = match key_val {
            Some(k) => k,
            None => continue,
        };
        let values = extract_select_values(row, &select_indices, &select_types);
        map.insert(key, values);
    }

    Ok(map)
}

// ─── Periodic Refresh Task ───

/// Spawn a background task that periodically refreshes a dimension table from BQ.
pub fn spawn_dimension_refresh(
    cfg: JoinConfig,
    table: Arc<LookupTable>,
    client: Client,
) {
    let interval_secs = cfg.refresh_interval_secs();
    let alias = cfg.effective_alias();

    info!(
        alias = %alias,
        refresh_interval_secs = interval_secs,
        "Spawning dimension refresh task"
    );

    tokio::spawn(async move {
        let interval = tokio::time::Duration::from_secs(interval_secs);
        loop {
            tokio::time::sleep(interval).await;

            match load_dimension(&cfg, &table, &client).await {
                Ok(rows) => {
                    info!(
                        alias = %cfg.effective_alias(),
                        rows,
                        "Dimension table refreshed"
                    );
                }
                Err(e) => {
                    warn!(
                        alias = %cfg.effective_alias(),
                        error = %e,
                        "Dimension refresh failed — keeping stale data"
                    );
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    #[test]
    fn bq_snapshot_batch_types_nulls_and_empty_results() {
        use arrow::array::{Array, BooleanArray, Int64Array, StringArray};
        let resp: BqQueryResponse = serde_json::from_value(serde_json::json!({
            "schema": {"fields": [
                {"name": "name", "type": "STRING"},
                {"name": "n", "type": "INTEGER"},
                {"name": "ok", "type": "BOOLEAN"},
                {"name": "ts", "type": "TIMESTAMP"}
            ]},
            "rows": [
                {"f": [{"v": "a"}, {"v": "7"}, {"v": "true"}, {"v": "1.7E9"}]},
                {"f": [{"v": null}, {"v": null}, {"v": "false"}, {"v": null}]}
            ]
        })).unwrap();
        let b = bq_response_to_batch(&resp).unwrap();
        assert_eq!(b.num_rows(), 2);
        let n = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((n.value(0), n.is_null(1)), (7, true));
        let ok = b.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!((ok.value(0), ok.value(1)), (true, false));
        let name = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(name.is_null(1));

        // A query with no rows has no `rows` key but still yields the schema.
        let empty: BqQueryResponse = serde_json::from_value(serde_json::json!({
            "schema": {"fields": [{"name": "name", "type": "STRING"}]}
        })).unwrap();
        let b = bq_response_to_batch(&empty).unwrap();
        assert_eq!((b.num_rows(), b.num_columns()), (0, 1));

        let bad: BqQueryResponse = serde_json::from_value(serde_json::json!({
            "schema": {"fields": [{"name": "n", "type": "INT64"}]},
            "rows": [{"f": [{"v": "abc"}]}]
        })).unwrap();
        assert!(bq_response_to_batch(&bad).unwrap_err().contains("'n'"));
    }

    use super::*;

    #[test]
    fn test_composite_key_single_field() {
        assert_eq!(build_composite_key(&["T1001"], ":"), "T1001");
    }

    #[test]
    fn test_composite_key_multi_field() {
        assert_eq!(
            build_composite_key(&["T1001", "aabbccdd"], ":"),
            "T1001:aabbccdd"
        );
    }

    #[test]
    fn test_composite_key_three_fields() {
        assert_eq!(
            build_composite_key(&["us-west", "plan_a", "42"], "-"),
            "us-west-plan_a-42"
        );
    }

    #[test]
    fn test_composite_key_empty_fields() {
        assert_eq!(
            build_composite_key(&["", "abc", ""], ":"),
            ":abc:"
        );
    }

    #[test]
    fn test_extract_select_values() {
        use arrow::datatypes::DataType;
        let row = BqRow {
            f: vec![
                BqCell { v: Some(serde_json::Value::String("hello".into())) },
                BqCell { v: Some(serde_json::json!(42)) },
                BqCell { v: Some(serde_json::json!(3.14)) },
                BqCell { v: None },
            ],
        };

        let types = vec![DataType::Utf8, DataType::Int64, DataType::Float64, DataType::Float64];
        let values = extract_select_values(&row, &[0, 1, 2, 3], &types);
        assert!(matches!(&values[0], LookupValue::Utf8(s) if s == "hello"));
        assert!(matches!(&values[1], LookupValue::Int64(42)));
        assert!(matches!(&values[2], LookupValue::Float64(f) if (*f - 3.14).abs() < 0.001));
        assert!(matches!(&values[3], LookupValue::Null));
    }

    #[test]
    fn test_extract_select_values_bq_numeric_strings() {
        // BigQuery's REST API returns EVERY cell as a JSON string, including
        // numerics. A FLOAT64/INT column must still be parsed to the matching
        // LookupValue variant (regression: it was left as Utf8, breaking every
        // array_enrich_lookup that dispatches on Float64/Int64).
        use arrow::datatypes::DataType;
        let row = BqRow {
            f: vec![
                BqCell { v: Some(serde_json::Value::String("2.5".into())) },   // FLOAT64 as string
                BqCell { v: Some(serde_json::Value::String("42".into())) },    // INT64 as string
                BqCell { v: Some(serde_json::Value::String("7".into())) },     // INT32 as string
                BqCell { v: Some(serde_json::Value::String("fl_qpsk".into())) }, // genuine string
            ],
        };
        let types = vec![DataType::Float64, DataType::Int64, DataType::Int32, DataType::Utf8];
        let values = extract_select_values(&row, &[0, 1, 2, 3], &types);
        assert!(matches!(&values[0], LookupValue::Float64(f) if (*f - 2.5).abs() < 0.001));
        assert!(matches!(&values[1], LookupValue::Int64(42)));
        assert!(matches!(&values[2], LookupValue::Int32(7)));
        assert!(matches!(&values[3], LookupValue::Utf8(s) if s == "fl_qpsk"));
    }

    // ─── TDD: NULL key field exclusion ───

    #[test]
    fn test_dimension_null_key_field_excluded() {
        // A BQ dimension row with NULL in a key field must not be stored in the table.
        // Previously, NULL was coerced to "" via unwrap_or(""), creating a false match
        // point for stream rows with "" or NULL in the join key.
        let row_with_null_key = BqRow {
            f: vec![
                BqCell { v: Some(serde_json::Value::String("T1001".into())) },
                BqCell { v: None }, // NULL in second key field
            ],
        };
        let key = build_key_from_bq_row(&row_with_null_key, &[0, 1], ":");
        assert!(key.is_none(), "BQ row with NULL key field must be excluded (None), not stored under \"T1001:\"");
    }

    #[test]
    fn test_dimension_empty_string_key_field_included() {
        // An empty string in a BQ key field is a valid key and must be stored.
        let row_with_empty_key = BqRow {
            f: vec![
                BqCell { v: Some(serde_json::Value::String("T1001".into())) },
                BqCell { v: Some(serde_json::Value::String("".into())) },
            ],
        };
        let key = build_key_from_bq_row(&row_with_empty_key, &[0, 1], ":");
        assert_eq!(key.as_deref(), Some("T1001:"), "Empty string key field must be stored as \"T1001:\"");
    }

    // ─── TDD: SAFE_CAST INT64 join key matching (cmn_config fix) ───

    /// When the query uses SAFE_CAST(macd_id AS INT64), BQ REST API may return a
    /// JSON Number OR a JSON String for the value (API traditionally returns strings,
    /// but defensive handling covers Numbers too). Verify that both produce the same
    /// composite key "5:1004" matching the stream-side key from Avro int cast to Utf8.
    #[test]
    fn test_int64_json_number_key_matches_stream_string() {
        // Case 1: BQ REST API returns JSON Number (SAFE_CAST may produce this)
        let row_number = BqRow {
            f: vec![
                BqCell { v: Some(serde_json::json!(5i64)) },    // macd_id as JSON Number
                BqCell { v: Some(serde_json::json!(1004i64)) }, // an_id as JSON Number
                BqCell { v: Some(serde_json::Value::String("000001080105".into())) },
                BqCell { v: Some(serde_json::json!(8i64)) },
                BqCell { v: Some(serde_json::json!(1608i64)) },
            ],
        };
        let key_from_number = build_key_from_bq_row(&row_number, &[0, 1], ":");
        assert_eq!(
            key_from_number.as_deref(), Some("5:1004"),
            "INT64 JSON Number key must produce \"5:1004\" for defensive Number handling"
        );

        // Case 2: BQ REST API returns JSON String (traditional BQ REST API behaviour)
        let row_string = BqRow {
            f: vec![
                BqCell { v: Some(serde_json::Value::String("5".into())) },    // macd_id as String
                BqCell { v: Some(serde_json::Value::String("1004".into())) }, // an_id as String
                BqCell { v: Some(serde_json::Value::String("000001080105".into())) },
                BqCell { v: Some(serde_json::Value::String("8".into())) },
                BqCell { v: Some(serde_json::Value::String("1608".into())) },
            ],
        };
        let key_from_string = build_key_from_bq_row(&row_string, &[0, 1], ":");
        assert_eq!(
            key_from_string.as_deref(), Some("5:1004"),
            "INT64 JSON String key (traditional BQ REST API) must also produce \"5:1004\""
        );

        // Both representations produce the same key → join will match stream data
        assert_eq!(key_from_number, key_from_string,
            "JSON Number and JSON String representations must produce identical join keys");
    }

    /// Prove that the old 3-key join (smac_id, macd_id, an_id) was the root cause of
    /// all-NULL beam_id / service_area_id lookups: smac_id is NULL for 85% of rows in
    /// cmn_service_config, causing build_key_from_bq_row to return None and exclude
    /// those rows from the dimension cache.
    ///
    /// The fix: use only (macd_id, an_id) as the join key.
    #[test]
    fn test_smac_id_null_row_excluded_proves_root_cause() {
        // BQ REST API returns values as JSON Strings (traditional behaviour).
        // Row where smac_id is NULL but macd_id and an_id are valid.
        // This is the case for 85% of cmn_service_config rows.
        let row_null_smac = BqRow {
            f: vec![
                BqCell { v: None },                                                      // smac_id = NULL (index 0)
                BqCell { v: Some(serde_json::Value::String("5".into())) },               // macd_id = "5" (index 1)
                BqCell { v: Some(serde_json::Value::String("1004".into())) },            // an_id = "1004" (index 2)
                BqCell { v: Some(serde_json::Value::String("000001080105".into())) },    // bsid (index 3)
                BqCell { v: Some(serde_json::Value::String("8".into())) },              // beam_id (index 4)
                BqCell { v: Some(serde_json::Value::String("1608".into())) },           // service_area_id (index 5)
            ],
        };

        // OLD 3-field key (smac_id, macd_id, an_id) — smac_id NULL → key is None → row EXCLUDED
        let old_key = build_key_from_bq_row(&row_null_smac, &[0, 1, 2], ":");
        assert!(
            old_key.is_none(),
            "3-field key with NULL smac_id must return None, proving why 85% of dimension rows were excluded"
        );

        // NEW 2-field key (macd_id, an_id) — both non-null → row INCLUDED
        let new_key = build_key_from_bq_row(&row_null_smac, &[1, 2], ":");
        assert_eq!(
            new_key.as_deref(), Some("5:1004"),
            "2-field key (macd_id, an_id) must succeed even when smac_id is NULL"
        );

        // Verify that beam_id and service_area_id values are extracted correctly.
        // BQ REST API returns every cell (incl. numerics) as a JSON String; the
        // declared select_types now drive parsing to the matching LookupValue
        // variant so downstream enrich lookups match on the right variant.
        use arrow::datatypes::DataType;
        let select_types = vec![DataType::Utf8, DataType::Int64, DataType::Int64];
        let select_values = extract_select_values(&row_null_smac, &[3, 4, 5], &select_types);
        assert!(matches!(&select_values[0], LookupValue::Utf8(s) if s == "000001080105"),
            "bsid must be extracted as a string (leading zeros preserved)");
        assert!(matches!(&select_values[1], LookupValue::Int64(8)),
            "beam_id JSON String '8' must parse to Int64 per its declared type");
        assert!(matches!(&select_values[2], LookupValue::Int64(1608)),
            "service_area_id JSON String '1608' must parse to Int64 per its declared type");
    }
}

