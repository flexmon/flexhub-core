//! `array_enrich` stage — enriches each element of a `List<Int32>` column using a BQ lookup table.
//!
//! For each row, iterates the source `List<Int32>` (e.g. `fl_reb_ids`), looks up each
//! element in a DashMap loaded from BigQuery, and produces parallel `List<scalar>` output
//! columns (e.g. `fl_bfc_ids`, `fl_bfc_center_freqs_ghz`).
//!
//! Unlike `enrich` (which does scalar key lookups on a LookupTable), this stage operates
//! element-by-element on a list column. One missing reb_id maps to a zero/null default
//! without dropping the entire row.

use std::sync::Arc;

use anyhow::{anyhow, Result};
use arrow::array::{
    Array, ArrayRef, Float64Builder, Int32Builder, Int64Builder, ListArray, ListBuilder,
    StringBuilder, StringArray,
};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::array::Int32Array;
use async_trait::async_trait;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::engine::dimension::load_i32_keyed_dimension;
use crate::engine::join::LookupValue;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// One output column produced by the enrich lookup.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArrayEnrichField {
    /// Column name in the BQ source table.
    pub source: String,
    /// Output column name in the Arrow batch.
    pub output: String,
    /// Arrow scalar element type inside the output list: "i32", "i64", "f64", "string".
    #[serde(rename = "type")]
    pub field_type: String,
}

/// Config block for the `array_enrich` stage (deserialized from YAML).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ArrayEnrichConfig {
    /// Source `List<Int32>` column to iterate (e.g. `fl_reb_ids`).
    pub source: String,
    /// GCP project for the BQ table.
    pub project: String,
    /// BQ dataset.
    pub dataset: String,
    /// BQ table name.
    pub table: String,
    /// BQ column used as the integer lookup key (e.g. `reb_id`).
    pub key: String,
    /// Optional SQL WHERE clause applied when loading the table (e.g. `direction = 'FL'`).
    #[serde(default)]
    pub filter: Option<String>,
    /// Fields to extract from each matched row.
    pub fields: Vec<ArrayEnrichField>,
    /// Periodic refresh interval, e.g. "1h", "30m", "3600s". Default: "1h".
    #[serde(default = "default_refresh")]
    pub refresh_interval: String,
}

fn default_refresh() -> String { "1h".to_string() }

impl ArrayEnrichConfig {
    pub fn sql(&self) -> String {
        let cols: Vec<String> = std::iter::once(self.key.clone())
            .chain(self.fields.iter().map(|f| f.source.clone()))
            .collect();
        let mut sql = format!(
            "SELECT {} FROM `{}.{}.{}`",
            cols.join(", "), self.project, self.dataset, self.table
        );
        if let Some(ref filter) = self.filter {
            sql.push_str(&format!(" WHERE {}", filter));
        }
        sql
    }

    pub fn refresh_secs(&self) -> u64 {
        let s = self.refresh_interval.trim();
        if let Some(h) = s.strip_suffix('h') {
            h.parse::<u64>().unwrap_or(1) * 3600
        } else if let Some(m) = s.strip_suffix('m') {
            m.parse::<u64>().unwrap_or(60) * 60
        } else if let Some(sec) = s.strip_suffix('s') {
            sec.parse::<u64>().unwrap_or(3600)
        } else {
            3600
        }
    }
}

pub struct ArrayEnrichStage {
    pub config: ArrayEnrichConfig,
    /// Lookup map: reb_id (i32) → field values in the same order as config.fields
    pub lookup: Arc<DashMap<i32, Vec<LookupValue>>>,
}

#[async_trait]
impl Stage for ArrayEnrichStage {
    fn name(&self) -> &str { "array_enrich" }

    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        let client = bq_http_client();
        let sql = self.config.sql();
        let select_cols: Vec<&str> = self.config.fields.iter().map(|f| f.source.as_str()).collect();
        let map = load_i32_keyed_dimension(&client, &self.config.project, &sql, &self.config.key, &select_cols)
            .await
            .map_err(|e| anyhow!("array_enrich init failed: {}", e))?;

        let count = map.len();
        self.lookup.clear();
        for (k, v) in map {
            self.lookup.insert(k, v);
        }
        info!(source = %self.config.source, rows = count, "array_enrich: lookup table loaded");

        // Spawn periodic refresh
        let config = self.config.clone();
        let lookup = Arc::clone(&self.lookup);
        let interval_secs = config.refresh_secs();
        tokio::spawn(async move {
            let interval = tokio::time::Duration::from_secs(interval_secs);
            loop {
                tokio::time::sleep(interval).await;
                let client = bq_http_client();
                let sql = config.sql();
                let select_cols: Vec<&str> = config.fields.iter().map(|f| f.source.as_str()).collect();
                match load_i32_keyed_dimension(&client, &config.project, &sql, &config.key, &select_cols).await {
                    Ok(map) => {
                        let count = map.len();
                        lookup.clear();
                        for (k, v) in map {
                            lookup.insert(k, v);
                        }
                        info!(source = %config.source, rows = count, "array_enrich: lookup refreshed");
                    }
                    Err(e) => warn!(source = %config.source, error = %e, "array_enrich: refresh failed — keeping stale data"),
                }
            }
        });

        Ok(())
    }

    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        let rb = &input.batch;
        let src_idx = rb.schema().index_of(&self.config.source)
            .map_err(|_| anyhow!(
                "array_enrich: source column '{}' not found (columns: {:?})",
                self.config.source,
                rb.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
            ))?;

        let col = rb.column(src_idx);

        // Accept either a native List<Int32> column or a Utf8 JSON-encoded array.
        // Some upstream Avro schemas encode array fields as JSON strings rather than
        // native Avro arrays; coerce transparently so the lookup works either way.
        let mut coerced: Option<ListArray> = None;
        let list_arr: &ListArray = if let Some(la) = col.as_any().downcast_ref::<ListArray>() {
            la
        } else if let Some(str_arr) = col.as_any().downcast_ref::<StringArray>() {
            coerced = Some(parse_json_str_to_list_i32(str_arr)?);
            coerced.as_ref().unwrap()
        } else {
            return Err(anyhow!(
                "array_enrich: source '{}' is {:?}, expected List<Int32> or Utf8 JSON array",
                self.config.source, col.data_type()
            ));
        };

        let inner_vals = list_arr.values().as_any().downcast_ref::<Int32Array>()
            .ok_or_else(|| anyhow!(
                "array_enrich: '{}' inner element type is {:?}, expected Int32",
                self.config.source, list_arr.values().data_type()
            ))?;

        // When the source column was Utf8 (JSON-encoded), replace it with the coerced
        // List<Int32> so downstream stages (GCS merge, BQ writer) see the correct type.
        let coerced_col: Option<(&ListArray, usize)> = coerced.as_ref().map(|la| (la, src_idx));
        let output_rb = build_enriched_batch(rb, list_arr, inner_vals, &self.config.fields, &self.lookup, coerced_col)?;
        Ok(vec![StageBatch {
            table_name: input.table_name,
            batch: output_rb,
            epoch: input.epoch,
        }])
    }
}

/// Parse a `StringArray` whose values are JSON-encoded integer arrays (e.g. `"[1234,5678]"`)
/// into a `ListArray<Int32>`. Null string slots produce null list slots.
/// Non-integer JSON values within an array are mapped to 0.
fn parse_json_str_to_list_i32(str_arr: &StringArray) -> Result<ListArray> {
    let mut builder = ListBuilder::new(Int32Builder::new());
    for i in 0..str_arr.len() {
        if str_arr.is_null(i) {
            builder.append_null();
            continue;
        }
        let s = str_arr.value(i);
        let vals: Vec<serde_json::Value> = serde_json::from_str(s).unwrap_or_default();
        for v in &vals {
            builder.values().append_value(v.as_i64().map(|n| n as i32).unwrap_or(0));
        }
        builder.append(true);
    }
    Ok(builder.finish())
}

fn bq_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .pool_idle_timeout(std::time::Duration::from_secs(20))
        .pool_max_idle_per_host(2)
        .connect_timeout(std::time::Duration::from_secs(30))
        .timeout(std::time::Duration::from_secs(120))
        .build()
        .expect("failed to build BQ HTTP client for array_enrich")
}

fn get_val(lookup: &DashMap<i32, Vec<LookupValue>>, key: i32, field_idx: usize) -> Option<LookupValue> {
    lookup.get(&key).and_then(|vals| vals.get(field_idx).cloned())
}

fn build_enriched_batch(
    rb: &RecordBatch,
    list_arr: &ListArray,
    inner_vals: &Int32Array,
    fields: &[ArrayEnrichField],
    lookup: &DashMap<i32, Vec<LookupValue>>,
    // When the source column was coerced from Utf8→List<Int32>, replace it in the
    // output batch so downstream writers (GCS merge, BQ) see the correct Arrow type.
    coerced_col: Option<(&ListArray, usize)>,
) -> Result<RecordBatch> {
    let num_rows = rb.num_rows();
    let mut new_fields: Vec<Arc<Field>> = Vec::with_capacity(fields.len());
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(fields.len());

    for (field_idx, field) in fields.iter().enumerate() {
        let col = build_list_col(list_arr, inner_vals, num_rows, field_idx, field, lookup)?;
        new_fields.push(Arc::new(Field::new(&field.output, col.data_type().clone(), true)));
        new_cols.push(col);
    }

    let mut all_fields: Vec<Arc<Field>> = rb.schema().fields().iter().cloned().collect();
    let mut all_cols: Vec<ArrayRef> = rb.columns().to_vec();

    // Replace the source column with the coerced List<Int32> if it was originally Utf8.
    if let Some((coerced, idx)) = coerced_col {
        let list_type = coerced.data_type().clone();
        all_fields[idx] = Arc::new(Field::new(all_fields[idx].name(), list_type, true));
        all_cols[idx] = Arc::new(coerced.clone()) as ArrayRef;
    }

    all_fields.extend(new_fields);
    all_cols.extend(new_cols);

    let schema = Arc::new(Schema::new(all_fields));
    RecordBatch::try_new(schema, all_cols)
        .map_err(|e| anyhow!("array_enrich: failed to build output RecordBatch: {}", e))
}

fn build_list_col(
    list_arr: &ListArray,
    inner_vals: &Int32Array,
    num_rows: usize,
    field_idx: usize,
    field: &ArrayEnrichField,
    lookup: &DashMap<i32, Vec<LookupValue>>,
) -> Result<ArrayRef> {
    match field.field_type.as_str() {
        "i32" => {
            let mut builder = ListBuilder::new(Int32Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) { builder.append_null(); continue; }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let vals = builder.values();
                for i in start..end {
                    let v = if inner_vals.is_null(i) { 0 } else {
                        match get_val(lookup, inner_vals.value(i), field_idx) {
                            Some(LookupValue::Int32(v)) => v,
                            Some(LookupValue::Int64(v)) => v as i32,
                            Some(LookupValue::Utf8(s)) => s.parse::<i32>().unwrap_or(0),
                            _ => 0,
                        }
                    };
                    vals.append_value(v);
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "i64" => {
            let mut builder = ListBuilder::new(Int64Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) { builder.append_null(); continue; }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let vals = builder.values();
                for i in start..end {
                    let v = if inner_vals.is_null(i) { 0 } else {
                        match get_val(lookup, inner_vals.value(i), field_idx) {
                            Some(LookupValue::Int64(v)) => v,
                            Some(LookupValue::Int32(v)) => v as i64,
                            Some(LookupValue::Utf8(s)) => s.parse::<i64>().unwrap_or(0),
                            _ => 0,
                        }
                    };
                    vals.append_value(v);
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "f64" => {
            let mut builder = ListBuilder::new(Float64Builder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) { builder.append_null(); continue; }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let vals = builder.values();
                for i in start..end {
                    let v = if inner_vals.is_null(i) { 0.0 } else {
                        match get_val(lookup, inner_vals.value(i), field_idx) {
                            Some(LookupValue::Float64(v)) => v,
                            Some(LookupValue::Int64(v)) => v as f64,
                            Some(LookupValue::Int32(v)) => v as f64,
                            Some(LookupValue::Utf8(s)) => s.parse::<f64>().unwrap_or(0.0),
                            _ => 0.0,
                        }
                    };
                    vals.append_value(v);
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        "string" | _ => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for row in 0..num_rows {
                if list_arr.is_null(row) { builder.append_null(); continue; }
                let start = list_arr.offsets()[row] as usize;
                let end = list_arr.offsets()[row + 1] as usize;
                let vals = builder.values();
                for i in start..end {
                    let v = if inner_vals.is_null(i) {
                        String::new()
                    } else {
                        match get_val(lookup, inner_vals.value(i), field_idx) {
                            Some(LookupValue::Utf8(s)) => s,
                            Some(LookupValue::Int32(v)) => v.to_string(),
                            Some(LookupValue::Int64(v)) => v.to_string(),
                            Some(LookupValue::Float64(v)) => v.to_string(),
                            _ => String::new(),
                        }
                    };
                    vals.append_value(&v);
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}
