//! Named in-memory state tables shared by the stages of one pipeline.
//!
//! ```yaml
//! state_tables:
//!   - name: bsid_config             # writer-owned: stages and state_bootstrap write it
//!     key: [bsid]
//!     columns: [satellite, gateway]
//!     ttl_secs: 0                   # 0 = keep forever
//!   - name: site_dim                # refresh-owned: reloaded from BigQuery
//!     key: [site_id]
//!     columns: [region]
//!     refresh:
//!       source: bigquery
//!       project: my-project
//!       query: "SELECT site_id, region FROM ..."   # or dataset + table
//!       interval: "1h"
//! ```
//!
//! A table is a [`LookupTable`] whose tracked columns are the key columns
//! followed by `columns`, so every row is complete. Its key string is the key
//! values joined with `:`, the same as an `enrich` composite key, which lets
//! `enrich` read it unchanged.
//!
//! A table has one owner: its `refresh:` block, or its writers (stages and
//! `state_bootstrap`). Declaring a writer on a refresh-owned table fails startup.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use arrow::array::{Array, ArrayRef, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::config::pipeline::{DimensionKeyConfig, JoinConfig};
use crate::engine::join::{LookupTable, LookupValue};
use crate::state::arrow_store::ArrowStore;

/// Separator between key values in a table's key string.
pub const KEY_SEPARATOR: &str = ":";

/// Where a table keeps its rows. `lookup` (default) is the `LookupTable` row
/// map every existing table uses; `arrow` is an [`ArrowStore`], for tables a
/// `Graph` reads in place (no `refresh:`, no TTL, no partial updates).
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StateStorage {
    #[default]
    Lookup,
    Arrow,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StateTableConfig {
    pub name: String,
    pub key: Vec<String>,
    pub columns: Vec<String>,
    /// Arrow type per column (`string`, `int32`, `int64`, `float64`, `bool`,
    /// `list_*`). Undeclared columns take their type from the first write.
    #[serde(default)]
    pub column_types: HashMap<String, String>,
    /// Evict rows not written for this long. 0 = never. Ignored for refresh-owned tables.
    #[serde(default)]
    pub ttl_secs: u64,
    #[serde(default)]
    pub refresh: Option<RefreshConfig>,
    #[serde(default)]
    pub storage: StateStorage,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RefreshSource {
    Bigquery,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RefreshConfig {
    pub source: RefreshSource,
    pub project: String,
    #[serde(default)]
    pub query: Option<String>,
    #[serde(default)]
    pub dataset: Option<String>,
    #[serde(default)]
    pub table: Option<String>,
    /// Reload period, e.g. "5m", "1h". Default 5m, as for `enrich`.
    #[serde(default)]
    pub interval: Option<String>,
    #[serde(default)]
    pub location: Option<String>,
    /// Limit on the first load. Default 60s.
    #[serde(default)]
    pub startup_timeout: Option<String>,
}

pub struct StateTable {
    pub name: String,
    pub key: Vec<String>,
    /// Non-key columns.
    pub columns: Vec<String>,
    all: Vec<String>,
    storage: Storage,
    declared_types: HashMap<String, DataType>,
    /// Type per column once known (declared, or from the first non-empty write).
    /// When every column is known, the types are fixed on the `LookupTable`.
    known_types: Mutex<Vec<Option<DataType>>>,
    refresh: Option<RefreshConfig>,
    ttl_secs: u64,
}

enum Storage {
    Lookup(Arc<LookupTable>),
    Arrow(Arc<ArrowStore>),
}

impl StateTable {
    pub fn new(cfg: &StateTableConfig) -> Result<Self> {
        let name = &cfg.name;
        if name.is_empty() {
            bail!("state_tables: a table has an empty `name`");
        }
        if cfg.key.is_empty() {
            bail!("state table `{}`: `key` must list at least one column", name);
        }
        let mut seen = std::collections::HashSet::new();
        for c in cfg.key.iter().chain(&cfg.columns) {
            if !seen.insert(c.as_str()) {
                bail!("state table `{}`: column `{}` is listed twice across `key` and `columns`", name, c);
            }
        }
        let all: Vec<String> = cfg.key.iter().chain(&cfg.columns).cloned().collect();
        let mut declared_types = HashMap::new();
        for (col, t) in &cfg.column_types {
            if !all.contains(col) {
                bail!("state table `{}`: `column_types` names `{}`, which is not a key or column", name, col);
            }
            declared_types.insert(col.clone(), type_from_str(t).with_context(|| format!("state table `{}`", name))?);
        }
        if let Some(r) = &cfg.refresh {
            if r.query.is_none() && (r.dataset.is_none() || r.table.is_none()) {
                bail!("state table `{}`: `refresh` needs `query` or both `dataset` and `table`", name);
            }
        }
        if cfg.storage == StateStorage::Arrow {
            if cfg.refresh.is_some() || cfg.ttl_secs != 0 {
                bail!("state table `{}`: storage: arrow does not support refresh / ttl_secs", name);
            }
            let missing: Vec<&String> = all.iter().filter(|c| !declared_types.contains_key(*c)).collect();
            if !missing.is_empty() {
                bail!("state table `{}`: storage: arrow needs column_types for every column (missing: {:?})", name, missing);
            }
            if let Some(k) = cfg.key.iter().find(|k| declared_types[*k] != DataType::Utf8) {
                bail!("state table `{}`: storage: arrow key column `{}` must be `string`", name, k);
            }
            let fields: Vec<Field> = all.iter().map(|c| Field::new(c, declared_types[c].clone(), true)).collect();
            let store = ArrowStore::new(Arc::new(Schema::new(fields)), cfg.key.len())?;
            let known_types = Mutex::new(all.iter().map(|c| declared_types.get(c).cloned()).collect());
            return Ok(Self {
                name: name.clone(),
                key: cfg.key.clone(),
                columns: cfg.columns.clone(),
                all,
                storage: Storage::Arrow(Arc::new(store)),
                declared_types,
                known_types,
                refresh: None,
                ttl_secs: 0,
            });
        }
        let defaults: Vec<DataType> = all.iter().map(|c| declared_types.get(c).cloned().unwrap_or(DataType::Utf8)).collect();
        let lookup = LookupTable::new(all.clone(), defaults.clone(), cfg.ttl_secs);
        if declared_types.len() == all.len() {
            lookup.set_column_types(defaults);
        }
        let known_types = Mutex::new(all.iter().map(|c| declared_types.get(c).cloned()).collect());
        Ok(Self {
            name: name.clone(),
            key: cfg.key.clone(),
            columns: cfg.columns.clone(),
            all,
            storage: Storage::Lookup(Arc::new(lookup)),
            declared_types,
            known_types,
            refresh: cfg.refresh.clone(),
            ttl_secs: cfg.ttl_secs,
        })
    }

    /// Key columns followed by the other columns: the order of every row's values.
    pub fn all_columns(&self) -> &[String] {
        &self.all
    }

    fn lookup(&self, what: &str) -> Result<&Arc<LookupTable>> {
        match &self.storage {
            Storage::Lookup(l) => Ok(l),
            Storage::Arrow(_) => bail!("state table `{}` uses storage: arrow; {} needs storage: lookup", self.name, what),
        }
    }

    pub fn arrow_store(&self) -> Option<&Arc<ArrowStore>> {
        match &self.storage {
            Storage::Arrow(s) => Some(s),
            Storage::Lookup(_) => None,
        }
    }

    pub fn lookup_table(&self) -> Result<&Arc<LookupTable>> {
        self.lookup("lookup_table")
    }

    pub fn is_refresh_owned(&self) -> bool {
        self.refresh.is_some()
    }

    pub fn len(&self) -> usize {
        match &self.storage {
            Storage::Lookup(l) => l.len(),
            Storage::Arrow(s) => s.read().len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Key string for a row's key values, in `key` order.
    pub fn key_of(values: &[&str]) -> String {
        values.join(KEY_SEPARATOR)
    }

    /// Fail unless every table column is in `schema`. Lets writers check at build time.
    pub fn check_columns(&self, schema: &Schema, writer: &str) -> Result<()> {
        let missing: Vec<&str> = self
            .all_columns()
            .iter()
            .filter(|c| schema.field_with_name(c).is_err())
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            bail!("{} cannot write state table `{}`: its output lacks column(s) {:?}", writer, self.name, missing);
        }
        Ok(())
    }

    /// Write every row of `batch` (latest write wins). All table columns must be
    /// present; extra columns are ignored. Rows with a null key part are skipped
    /// for `storage: lookup` only; arrow tables keep them (a null `context` is a
    /// valid relationship key part, and the graph ignores rows missing a
    /// required endpoint).
    /// Returns the number of rows written.
    pub fn upsert_batch(&self, batch: &RecordBatch) -> Result<usize> {
        let schema = batch.schema();
        if let Storage::Arrow(store) = &self.storage {
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(self.all.len());
            for (name, field) in self.all.iter().zip(store.schema().fields()) {
                let idx = schema
                    .index_of(name)
                    .map_err(|_| anyhow!("state table `{}`: batch has no column `{}`", self.name, name))?;
                let col = batch.column(idx);
                cols.push(if col.data_type() == field.data_type() {
                    col.clone()
                } else {
                    arrow::compute::cast(col, field.data_type()).map_err(|e| {
                        anyhow!("state table `{}`, column `{}`: cannot store {:?} as {:?}: {}", self.name, name, col.data_type(), field.data_type(), e)
                    })?
                });
            }
            return store.upsert(RecordBatch::try_new(store.schema().clone(), cols)?);
        }
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(self.all_columns().len());
        for name in self.all_columns() {
            let idx = schema
                .index_of(name)
                .map_err(|_| anyhow!("state table `{}`: batch has no column `{}`", self.name, name))?;
            cols.push(normalize(batch.column(idx)).with_context(|| format!("state table `{}`, column `{}`", self.name, name))?);
        }
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        self.observe_types(cols.iter().enumerate().map(|(i, c)| (i, c.data_type().clone())));
        let cols: Vec<ArrayRef> = cols.into_iter().enumerate().map(|(i, c)| self.conform(i, c)).collect::<Result<_>>()?;

        let lookup = self.lookup("upsert_batch")?;
        let keys = Self::row_keys(&cols[..self.key.len()])?;
        let mut written = 0;
        for (row, key) in keys.into_iter().enumerate() {
            let Some(key) = key else { continue };
            let values = cols.iter().map(|c| value_at(c, row)).collect();
            lookup.put(key, values);
            written += 1;
        }
        Ok(written)
    }

    /// Partial update: for each row, set only the table columns named in
    /// `fields` (batch column → table column), keeping the row's other values.
    /// New rows start as nulls. Null source values leave the column unchanged,
    /// and a source column missing from the batch is skipped. `key_columns` are
    /// batch columns matching the table key in order. Returns rows touched.
    pub fn merge_batch(&self, batch: &RecordBatch, key_columns: &[String], fields: &[(String, String)]) -> Result<usize> {
        let lookup = self.lookup("merge_batch")?;
        let schema = batch.schema();
        if key_columns.len() != self.key.len() {
            bail!("state table `{}`: expected {} key column(s), got {:?}", self.name, self.key.len(), key_columns);
        }
        let key_cols: Vec<ArrayRef> = key_columns
            .iter()
            .map(|k| {
                let idx = schema.index_of(k).map_err(|_| anyhow!("state table `{}`: batch has no key column `{}`", self.name, k))?;
                normalize(batch.column(idx))
            })
            .collect::<Result<_>>()?;
        let mut sets: Vec<(usize, ArrayRef)> = Vec::with_capacity(fields.len());
        for (src, dst) in fields {
            let pos = self
                .all_columns()
                .iter()
                .position(|c| c == dst)
                .ok_or_else(|| anyhow!("state table `{}` has no column `{}`", self.name, dst))?;
            if let Ok(idx) = schema.index_of(src) {
                sets.push((pos, normalize(batch.column(idx)).with_context(|| format!("state table `{}`, column `{}`", self.name, dst))?));
            }
        }
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        self.observe_types(
            key_cols.iter().enumerate().map(|(i, c)| (i, c.data_type().clone()))
                .chain(sets.iter().map(|(pos, c)| (*pos, c.data_type().clone()))),
        );
        let sets: Vec<(usize, ArrayRef)> =
            sets.into_iter().map(|(pos, c)| Ok((pos, self.conform(pos, c)?))).collect::<Result<_>>()?;

        let keys = Self::row_keys(&key_cols)?;
        let n_cols = self.all_columns().len();
        let mut touched = 0;
        for (row, key) in keys.into_iter().enumerate() {
            let Some(key) = key else { continue };
            let mut values = lookup
                .probe(&key)
                .map(|r| r.values)
                .unwrap_or_else(|| {
                    let mut v = vec![LookupValue::Null; n_cols];
                    for (i, c) in key_cols.iter().enumerate() {
                        v[i] = value_at(c, row);
                    }
                    v
                });
            for (pos, col) in &sets {
                if !col.is_null(row) {
                    values[*pos] = value_at(col, row);
                }
            }
            lookup.put(key, values);
            touched += 1;
        }
        Ok(touched)
    }

    /// Key string per row of `batch`, read from its columns named like the
    /// table key; `None` where any key part is null.
    pub fn batch_keys(&self, batch: &RecordBatch) -> Result<Vec<Option<String>>> {
        let schema = batch.schema();
        let key_cols: Vec<ArrayRef> = self
            .key
            .iter()
            .map(|k| {
                let idx = schema.index_of(k).map_err(|_| anyhow!("state table `{}`: batch has no key column `{}`", self.name, k))?;
                normalize(batch.column(idx))
            })
            .collect::<Result<_>>()?;
        Self::row_keys(&key_cols)
    }

    /// Cast column `i` to the type the table already fixed for it, so a writer
    /// sending `true` as Boolean and one sending it as Utf8 share one row shape.
    fn conform(&self, i: usize, col: ArrayRef) -> Result<ArrayRef> {
        let want = self.known_types.lock().unwrap_or_else(|e| e.into_inner())[i].clone();
        match want {
            Some(t) if &t != col.data_type() => arrow::compute::cast(&col, &t).map_err(|e| {
                anyhow!("state table `{}`, column `{}`: cannot store {:?} as {:?}: {}", self.name, self.all_columns()[i], col.data_type(), t, e)
            }),
            _ => Ok(col),
        }
    }

    /// Key string per row; `None` where any key part is null.
    fn row_keys(key_cols: &[ArrayRef]) -> Result<Vec<Option<String>>> {
        let strings: Vec<StringArray> = key_cols
            .iter()
            .map(|c| Ok(arrow::compute::cast(c, &DataType::Utf8)?.as_string::<i32>().clone()))
            .collect::<Result<_>>()?;
        let n = key_cols.first().map_or(0, |c| c.len());
        let mut parts: Vec<&str> = Vec::with_capacity(strings.len());
        Ok((0..n)
            .map(|row| {
                parts.clear();
                for k in &strings {
                    if k.is_null(row) {
                        return None;
                    }
                    parts.push(k.value(row));
                }
                Some(Self::key_of(&parts))
            })
            .collect())
    }

    /// Record column types seen in a write; fix them on the `LookupTable` once
    /// every column's type is known. Declared types always win.
    fn observe_types(&self, seen: impl Iterator<Item = (usize, DataType)>) {
        let mut known = self.known_types.lock().unwrap_or_else(|e| e.into_inner());
        if known.iter().all(Option::is_some) {
            return;
        }
        for (i, dt) in seen {
            known[i].get_or_insert(dt);
        }
        if known.iter().all(Option::is_some) {
            if let Storage::Lookup(l) = &self.storage {
                l.set_column_types(known.iter().map(|t| t.clone().unwrap()).collect());
            }
        }
    }

    pub fn remove(&self, key: &str) -> Result<bool> {
        Ok(self.lookup("remove")?.remove(key))
    }

    /// Row values in `all_columns()` order.
    pub fn get(&self, key: &str) -> Result<Option<Vec<LookupValue>>> {
        Ok(self.lookup("get")?.probe(key).map(|r| r.values))
    }

    /// Snapshot of every row as (key, values).
    pub fn rows(&self) -> Result<Vec<(String, Vec<LookupValue>)>> {
        Ok(self.lookup("rows")?.shared().iter().map(|e| (e.key().clone(), e.value().values.clone())).collect())
    }

    /// Every row as one typed batch with columns `all_columns()`.
    pub fn to_batch(&self) -> Result<RecordBatch> {
        if let Storage::Arrow(s) = &self.storage {
            return s.read().to_batch();
        }
        let lookup = self.lookup("to_batch")?;
        let keys: Vec<String> = lookup.shared().iter().map(|e| e.key().clone()).collect();
        const PROBE: &str = "__state_table_key__";
        let probe = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(PROBE, DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(keys))],
        )?;
        let enriched = lookup.enrich(&probe, 0)?;
        Ok(enriched.project(&(1..enriched.num_columns()).collect::<Vec<_>>())?)
    }

    /// Replace every row at once; readers never see an empty table in between.
    pub fn replace_all(&self, rows: Vec<(String, Vec<LookupValue>)>) -> Result<()> {
        self.lookup("replace_all")?.replace_all(rows);
        Ok(())
    }

    /// Drop rows older than `ttl_secs`. No-op for refresh-owned or TTL-0 tables.
    pub fn evict_stale(&self) -> usize {
        let Storage::Lookup(l) = &self.storage else { return 0 };
        if self.ttl_secs == 0 || self.is_refresh_owned() {
            return 0;
        }
        l.evict_stale()
    }

    /// The `enrich` dimension config that loads this table from BigQuery.
    fn refresh_join_config(&self, r: &RefreshConfig) -> JoinConfig {
        JoinConfig {
            alias: Some(self.name.clone()),
            source_type: "dimension".into(),
            join_type: "left".into(),
            on: vec![],
            select: self.all_columns().to_vec(),
            dedup: None,
            source: None,
            project: Some(r.project.clone()),
            dataset: r.dataset.clone(),
            table: r.table.clone(),
            query: r.query.clone(),
            key: Some(DimensionKeyConfig {
                dimension_fields: self.key.clone(),
                stream_fields: self.key.clone(),
                separator: KEY_SEPARATOR.into(),
            }),
            refresh_interval: r.interval.clone(),
            startup_timeout: r.startup_timeout.clone(),
            location: r.location.clone(),
            column_types: self
                .declared_types
                .keys()
                .map(|c| (c.clone(), bq_override_name(&self.declared_types[c]).to_string()))
                .collect(),
        }
    }
}

/// All state tables of a pipeline, by name.
#[derive(Default)]
pub struct StateTableRegistry {
    tables: HashMap<String, Arc<StateTable>>,
}

impl StateTableRegistry {
    pub fn build(configs: &[StateTableConfig]) -> Result<Self> {
        let mut tables = HashMap::new();
        for cfg in configs {
            let t = StateTable::new(cfg)?;
            if tables.insert(cfg.name.clone(), Arc::new(t)).is_some() {
                bail!("state_tables: `{}` is declared twice", cfg.name);
            }
        }
        Ok(Self { tables })
    }

    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }

    pub fn tables(&self) -> impl Iterator<Item = &Arc<StateTable>> {
        self.tables.values()
    }

    /// Resolve a table for reading.
    pub fn reader(&self, name: &str, who: &str) -> Result<Arc<StateTable>> {
        self.tables
            .get(name)
            .cloned()
            .ok_or_else(|| anyhow!("{}: no state table named `{}` (declare it under `state_tables:`)", who, name))
    }

    /// Resolve a table for writing. Refresh-owned tables accept no other writer.
    pub fn writer(&self, name: &str, who: &str) -> Result<Arc<StateTable>> {
        let t = self.reader(name, who)?;
        if t.is_refresh_owned() {
            bail!("{}: state table `{}` is filled by its `refresh:` block and cannot also be written", who, name);
        }
        Ok(t)
    }

    /// First load of every refresh-owned table (a failure is fatal), then one
    /// reload timer per table (a failure keeps the current rows).
    pub async fn start_refreshes(&self) -> Result<()> {
        let client = reqwest::Client::new();
        for t in self.tables.values() {
            let Some(r) = &t.refresh else { continue };
            let cfg = t.refresh_join_config(r);
            let timeout = Duration::from_secs(cfg.startup_timeout_secs());
            let rows = tokio::time::timeout(timeout, crate::engine::dimension::load_dimension(&cfg, t.lookup_table()?, &client))
                .await
                .map_err(|_| anyhow!("state table `{}`: first refresh timed out after {:?}", t.name, timeout))?
                .map_err(|e| anyhow!("state table `{}`: first refresh failed: {}", t.name, e))?;
            info!(table = %t.name, rows, "state table loaded from BigQuery");
            crate::engine::dimension::spawn_dimension_refresh(cfg, Arc::clone(t.lookup_table()?), client.clone());
        }
        Ok(())
    }

    /// Evict stale rows from every writer-owned table with a TTL.
    pub fn evict_stale(&self) {
        for t in self.tables.values() {
            let n = t.evict_stale();
            if n > 0 {
                info!(table = %t.name, evicted = n, remaining = t.len(), "state table evicted stale rows");
            }
        }
    }
}

fn type_from_str(t: &str) -> Result<DataType> {
    Ok(match t {
        "string" | "utf8" | "str" => DataType::Utf8,
        "bool" | "boolean" => DataType::Boolean,
        "float32" | "f32" | "float64" | "f64" => DataType::Float64,
        "int32" | "i32" => DataType::Int32,
        "int64" | "i64" => DataType::Int64,
        other => match crate::engine::pipeline::col_type_str_to_arrow(other) {
            DataType::Utf8 => bail!("unknown column type `{}`", other),
            dt => dt,
        },
    })
}

/// Name `load_dimension`'s `column_types` override uses for a type.
fn bq_override_name(dt: &DataType) -> &'static str {
    match dt {
        DataType::Int32 => "int32",
        DataType::Int64 => "int64",
        DataType::Float64 => "float64",
        DataType::Boolean => "bool",
        _ => "utf8",
    }
}

/// Cast a column to one of the types a `LookupTable` stores.
fn normalize(col: &ArrayRef) -> Result<ArrayRef> {
    use DataType::*;
    let target = match col.data_type() {
        Utf8 | Int32 | Int64 | Float64 | Boolean => return Ok(col.clone()),
        Int8 | Int16 | UInt8 | UInt16 | Date32 => Int32,
        UInt32 | UInt64 | Timestamp(_, _) | Date64 | Duration(_) | Time64(_) => Int64,
        Float16 | Float32 => Float64,
        List(f) if matches!(f.data_type(), Int32 | Int64 | Float64 | Utf8) => return Ok(col.clone()),
        List(_) | LargeList(_) => bail!("unsupported list type {:?}", col.data_type()),
        _ => Utf8,
    };
    arrow::compute::cast(col, &target).map_err(|e| anyhow!("cannot store {:?} as {:?}: {}", col.data_type(), target, e))
}

fn value_at(col: &ArrayRef, row: usize) -> LookupValue {
    if col.is_null(row) {
        return LookupValue::Null;
    }
    match col.data_type() {
        DataType::Utf8 => LookupValue::Utf8(col.as_string::<i32>().value(row).to_string()),
        DataType::Int32 => LookupValue::Int32(col.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => LookupValue::Int64(col.as_primitive::<Int64Type>().value(row)),
        DataType::Float64 => LookupValue::Float64(col.as_primitive::<Float64Type>().value(row)),
        DataType::Boolean => LookupValue::Boolean(col.as_boolean().value(row)),
        DataType::List(f) => {
            let item = col.as_list::<i32>().value(row);
            match f.data_type() {
                DataType::Int32 => LookupValue::ListInt32(item.as_primitive::<Int32Type>().iter().collect()),
                DataType::Int64 => LookupValue::ListInt64(item.as_primitive::<Int64Type>().iter().collect()),
                DataType::Float64 => LookupValue::ListFloat64(item.as_primitive::<Float64Type>().iter().collect()),
                _ => LookupValue::ListUtf8(item.as_string::<i32>().iter().map(|s| s.map(str::to_string)).collect()),
            }
        }
        other => {
            warn!(data_type = ?other, "state table: unexpected column type after normalize — stored as null");
            LookupValue::Null
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, Int64Array};

    fn cfg(yaml: &str) -> StateTableConfig {
        serde_yaml::from_str(yaml).unwrap()
    }

    fn table() -> StateTable {
        StateTable::new(&cfg("name: res\nkey: [resource_type, name]\ncolumns: [config_json, available]")).unwrap()
    }

    fn batch(rows: &[(Option<&str>, &str, Option<&str>, bool)]) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("resource_type", DataType::Utf8, true),
                Field::new("name", DataType::Utf8, true),
                Field::new("config_json", DataType::Utf8, true),
                Field::new("available", DataType::Boolean, true),
                Field::new("extra", DataType::Int64, true),
            ])),
            vec![
                Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| Some(r.1)).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
                Arc::new(BooleanArray::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(vec![7; rows.len()])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn upsert_keys_rows_by_joined_key_and_latest_write_wins() {
        let t = table();
        let n = t
            .upsert_batch(&batch(&[
                (Some("gateway"), "gw1", Some("{}"), true),
                (None, "orphan", None, true),
                (Some("gateway"), "gw1", None, false),
            ]))
            .unwrap();
        assert_eq!(n, 2, "the null-key row is skipped");
        assert_eq!(t.len(), 1);
        let row = t.get("gateway:gw1").unwrap().unwrap();
        assert!(matches!(row[2], LookupValue::Null), "nulls are stored as nulls");
        assert!(matches!(row[3], LookupValue::Boolean(false)));
        assert!(t.remove("gateway:gw1").unwrap());
        assert!(t.is_empty());
    }

    #[test]
    fn missing_column_is_an_error_and_types_come_from_the_first_write() {
        let t = table();
        let b = batch(&[(Some("a"), "b", Some("c"), true)]);
        let short = b.project(&[0, 1, 2]).unwrap();
        assert!(t.upsert_batch(&short).unwrap_err().to_string().contains("no column `available`"));

        // Before any write: typed nulls from the defaults (Utf8).
        assert_eq!(t.to_batch().unwrap().schema().field(3).data_type(), &DataType::Utf8);
        t.upsert_batch(&b).unwrap();
        let out = t.to_batch().unwrap();
        assert_eq!(out.num_rows(), 1);
        let names: Vec<_> = out.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["resource_type", "name", "config_json", "available"]);
        assert!(out.column(3).as_boolean().value(0));
    }

    #[test]
    fn later_writes_are_cast_to_the_first_write_types() {
        let t = table();
        let b = batch(&[(Some("gateway"), "gw1", None, true), (None, "orphan", None, true)]);
        assert_eq!(t.batch_keys(&b).unwrap(), [Some("gateway:gw1".to_string()), None]);

        // First write fixes `available` as Utf8; a later Boolean write is cast to it.
        let as_text = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("resource_type", DataType::Utf8, true),
                Field::new("name", DataType::Utf8, true),
                Field::new("config_json", DataType::Utf8, true),
                Field::new("available", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["gateway"])),
                Arc::new(StringArray::from(vec!["gw0"])),
                Arc::new(StringArray::from(vec![Some("{}")])),
                Arc::new(StringArray::from(vec!["true"])),
            ],
        )
        .unwrap();
        t.upsert_batch(&as_text).unwrap();
        t.upsert_batch(&b).unwrap();
        let out = t.to_batch().unwrap();
        assert_eq!(out.schema().field(3).data_type(), &DataType::Utf8);
        assert!(out.column(3).as_string::<i32>().iter().all(|v| v == Some("true")));
    }

    #[test]
    fn merge_updates_only_the_mapped_columns() {
        let t = table();
        let key = vec!["resource_type".to_string(), "name".to_string()];
        t.merge_batch(&batch(&[(Some("gw"), "a", Some("{}"), true)]), &key, &[("config_json".into(), "config_json".into())])
            .unwrap();
        let row = t.get("gw:a").unwrap().unwrap();
        assert!(matches!(&row[2], LookupValue::Utf8(s) if s == "{}"));
        assert!(matches!(row[3], LookupValue::Null), "unmapped column of a new row is null");
        // Types are not all known yet (available never written): defaults stay.
        assert_eq!(t.lookup_table().unwrap().get_column_types()[3], DataType::Utf8);

        // A second write sets `available` and keeps config_json; a null source leaves it alone.
        t.merge_batch(
            &batch(&[(Some("gw"), "a", None, false)]),
            &key,
            &[("config_json".into(), "config_json".into()), ("available".into(), "available".into())],
        )
        .unwrap();
        let row = t.get("gw:a").unwrap().unwrap();
        assert!(matches!(&row[2], LookupValue::Utf8(s) if s == "{}"));
        assert!(matches!(row[3], LookupValue::Boolean(false)));
        assert_eq!(t.lookup_table().unwrap().get_column_types()[3], DataType::Boolean);

        let e = t.merge_batch(&batch(&[]), &key, &[("x".into(), "nope".into())]).unwrap_err();
        assert!(e.to_string().contains("no column `nope`"));
    }

    #[test]
    fn declared_types_apply_before_any_write() {
        let t = StateTable::new(&cfg("name: t\nkey: [k]\ncolumns: [v]\ncolumn_types: { k: string, v: int64 }")).unwrap();
        assert_eq!(t.lookup_table().unwrap().get_column_types(), vec![DataType::Utf8, DataType::Int64]);
    }

    #[test]
    fn config_validation() {
        let bad = |y: &str| StateTable::new(&cfg(y)).err().map(|e| format!("{:#}", e)).unwrap();
        assert!(bad("name: t\nkey: []\ncolumns: [v]").contains("at least one"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [k]").contains("listed twice"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\ncolumn_types: { z: int64 }").contains("not a key or column"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\ncolumn_types: { v: blob }").contains("unknown column type"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\nrefresh: { source: bigquery, project: p, dataset: d }").contains("`query`"));

        let two = vec![cfg("name: t\nkey: [k]\ncolumns: []"), cfg("name: t\nkey: [k]\ncolumns: []")];
        assert!(StateTableRegistry::build(&two).err().unwrap().to_string().contains("declared twice"));
    }

    #[test]
    fn registry_enforces_a_single_owner() {
        let reg = StateTableRegistry::build(&[
            cfg("name: w\nkey: [k]\ncolumns: [v]"),
            cfg("name: r\nkey: [k]\ncolumns: [v]\nrefresh: { source: bigquery, project: p, query: 'SELECT 1' }"),
        ])
        .unwrap();
        assert!(reg.writer("w", "stage x").is_ok());
        assert!(reg.reader("r", "stage x").is_ok());
        let e = reg.writer("r", "stage x").err().unwrap().to_string();
        assert!(e.contains("refresh") && e.contains("stage x"), "{}", e);
        assert!(reg.reader("nope", "stage x").err().unwrap().to_string().contains("no state table named `nope`"));
    }

    #[test]
    fn refresh_config_loads_key_and_columns_with_colon_keys() {
        let t = StateTable::new(&cfg(
            "name: site\nkey: [a, b]\ncolumns: [v]\ncolumn_types: { v: int64 }\nrefresh: { source: bigquery, project: p, dataset: d, table: x, interval: 1h }",
        ))
        .unwrap();
        let j = t.refresh_join_config(t.refresh.as_ref().unwrap());
        assert_eq!(j.bq_query_sql(), "SELECT a, b, v FROM `p.d.x`");
        assert_eq!(j.effective_key().separator, ":");
        assert_eq!(j.refresh_interval_secs(), 3600);
        assert_eq!(j.column_types["v"], "int64");
    }

    #[test]
    fn ttl_eviction_only_for_writer_tables_with_a_ttl() {
        let forever = table();
        forever.upsert_batch(&batch(&[(Some("a"), "b", None, true)])).unwrap();
        assert_eq!(forever.evict_stale(), 0);

        let short = StateTable::new(&cfg("name: s\nkey: [resource_type, name]\ncolumns: []\nttl_secs: 1")).unwrap();
        short.upsert_batch(&batch(&[(Some("a"), "b", None, true)])).unwrap();
        std::thread::sleep(Duration::from_millis(1100));
        assert_eq!(short.evict_stale(), 1);
    }

    // REPRO: cmn_mapper's `topology_relationships` table — 5-column composite key
    // (parent_type, parent_name, child_type, child_name, relationship_type)
    // plus [available, context]. Reproduces the waveform-B residential/mobility bug:
    // context never survives the upsert_batch -> to_batch round trip used by
    // CmnMapperStage::init() to hydrate the graph.
    #[test]
    fn repro_relationship_table_context_round_trip() {
        let t = StateTable::new(&cfg(
            "name: topology_relationships\n\
             key: [parent_type, parent_name, child_type, child_name, relationship_type]\n\
             columns: [available, context]\n\
             column_types: { parent_type: string, parent_name: string, child_type: string, \
                              child_name: string, relationship_type: string, available: bool, context: string }",
        ))
        .unwrap();

        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_type", DataType::Utf8, true),
                Field::new("parent_name", DataType::Utf8, true),
                Field::new("child_type", DataType::Utf8, true),
                Field::new("child_name", DataType::Utf8, true),
                Field::new("relationship_type", DataType::Utf8, true),
                Field::new("available", DataType::Boolean, true),
                Field::new("context", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["core_node"])),
                Arc::new(StringArray::from(vec!["dnv.cn"])),
                Arc::new(StringArray::from(vec!["wf_mac_domain"])),
                Arc::new(StringArray::from(vec!["GW1_TUS_S05_5"])),
                Arc::new(StringArray::from(vec!["serves"])),
                Arc::new(BooleanArray::from(vec![true])),
                Arc::new(StringArray::from(vec!["residential"])),
            ],
        )
        .unwrap();

        let written = t.upsert_batch(&b).unwrap();
        assert_eq!(written, 1, "the row should be written (key is non-null)");

        let out = t.to_batch().unwrap();
        assert_eq!(out.num_rows(), 1);
        let names: Vec<_> = out.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert!(names.contains(&"context".to_string()), "to_batch() dropped the `context` column entirely: {:?}", names);

        let ctx_idx = out.schema().index_of("context").unwrap();
        let ctx_col = out.column(ctx_idx);
        assert!(!ctx_col.is_null(0), "context came back NULL after the upsert_batch -> to_batch round trip (schema: {:?})", names);
        assert_eq!(ctx_col.as_string::<i32>().value(0), "residential");
    }

    // REPRO 2: same key appears twice in one upsert_batch call — once from an
    // old SYNC-era row (context NULL, pre-dates the context fix) and once from
    // a fresh row (context = "residential"). upsert_batch does "last row in
    // the batch wins" with no timestamp awareness, so row ORDER decides which
    // survives. bootstrap's FlexDB query has no explicit ORDER BY, so Arrow
    // IPC row order is whatever the view happened to return.
    #[test]
    fn repro_duplicate_key_last_row_wins_regardless_of_which_has_context() {
        let t = StateTable::new(&cfg(
            "name: topology_relationships\n\
             key: [parent_type, parent_name, child_type, child_name, relationship_type]\n\
             columns: [available, context]\n\
             column_types: { parent_type: string, parent_name: string, child_type: string, \
                              child_name: string, relationship_type: string, available: bool, context: string }",
        ))
        .unwrap();

        // Two rows, SAME key, in old-then-new order (context: None, then Some).
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_type", DataType::Utf8, true),
                Field::new("parent_name", DataType::Utf8, true),
                Field::new("child_type", DataType::Utf8, true),
                Field::new("child_name", DataType::Utf8, true),
                Field::new("relationship_type", DataType::Utf8, true),
                Field::new("available", DataType::Boolean, true),
                Field::new("context", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["core_node", "core_node"])),
                Arc::new(StringArray::from(vec!["dnv.cn", "dnv.cn"])),
                Arc::new(StringArray::from(vec!["wf_mac_domain", "wf_mac_domain"])),
                Arc::new(StringArray::from(vec!["GW1_TUS_S05_5", "GW1_TUS_S05_5"])),
                Arc::new(StringArray::from(vec!["serves", "serves"])),
                Arc::new(BooleanArray::from(vec![true, true])),
                Arc::new(StringArray::from(vec![None, Some("residential")])),
            ],
        )
        .unwrap();

        t.upsert_batch(&b).unwrap();
        let out = t.to_batch().unwrap();
        assert_eq!(out.num_rows(), 1, "duplicate key collapses to one row");
        let ctx_idx = out.schema().index_of("context").unwrap();
        assert!(!out.column(ctx_idx).is_null(0), "old-then-new order: new row (with context) should win, but it's null");
    }

    // REPRO 3: same key, reverse order — new row (context set) FIRST, old
    // duplicate (context null) LAST. upsert_batch has no timestamp awareness;
    // it's pure "last row in the batch wins" via self.lookup.put() in a plain
    // for-loop. If the real FlexDB view's dedup ever returns two rows for the
    // same 5-tuple key with the null-context one ordered after the real one,
    // this would silently null out context on every relationship it touches.
    #[test]
    fn repro_duplicate_key_new_first_then_null_last_loses_context() {
        let t = StateTable::new(&cfg(
            "name: topology_relationships\n\
             key: [parent_type, parent_name, child_type, child_name, relationship_type]\n\
             columns: [available, context]\n\
             column_types: { parent_type: string, parent_name: string, child_type: string, \
                              child_name: string, relationship_type: string, available: bool, context: string }",
        ))
        .unwrap();

        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_type", DataType::Utf8, true),
                Field::new("parent_name", DataType::Utf8, true),
                Field::new("child_type", DataType::Utf8, true),
                Field::new("child_name", DataType::Utf8, true),
                Field::new("relationship_type", DataType::Utf8, true),
                Field::new("available", DataType::Boolean, true),
                Field::new("context", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["core_node", "core_node"])),
                Arc::new(StringArray::from(vec!["dnv.cn", "dnv.cn"])),
                Arc::new(StringArray::from(vec!["wf_mac_domain", "wf_mac_domain"])),
                Arc::new(StringArray::from(vec!["GW1_TUS_S05_5", "GW1_TUS_S05_5"])),
                Arc::new(StringArray::from(vec!["serves", "serves"])),
                Arc::new(BooleanArray::from(vec![true, true])),
                Arc::new(StringArray::from(vec![Some("residential"), None])),
            ],
        )
        .unwrap();

        t.upsert_batch(&b).unwrap();
        let out = t.to_batch().unwrap();
        assert_eq!(out.num_rows(), 1);
        let ctx_idx = out.schema().index_of("context").unwrap();
        println!("REPRO 3 result: context is_null = {}", out.column(ctx_idx).is_null(0));
    }

    fn arrow_res() -> StateTable {
        StateTable::new(&cfg(
            "name: res\nkey: [resource_type, name]\ncolumns: [config_json, available]\nstorage: arrow\n\
             column_types: { resource_type: string, name: string, config_json: string, available: bool }",
        ))
        .unwrap()
    }

    fn arrow_rels() -> StateTable {
        StateTable::new(&cfg(
            "name: rels\nkey: [parent_type, parent_name, child_type, child_name, relationship_type, context]\n\
             columns: [available]\nstorage: arrow\n\
             column_types: { parent_type: string, parent_name: string, child_type: string, child_name: string, \
                              relationship_type: string, context: string, available: bool }",
        ))
        .unwrap()
    }

    #[test]
    fn arrow_table_upserts_and_keeps_null_key_rows() {
        let t = arrow_res();
        let n = t
            .upsert_batch(&batch(&[
                (Some("gateway"), "gw1", Some("{}"), true),
                (None, "orphan", None, true),
                (Some("gateway"), "gw1", None, false),
            ]))
            .unwrap();
        assert_eq!(n, 3);
        assert_eq!(t.len(), 2, "arrow storage keeps the null-key row; gw1 is overwritten");
        let out = t.to_batch().unwrap();
        let names: Vec<_> = out.schema().fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, ["resource_type", "name", "config_json", "available"]);
        assert!(t.arrow_store().is_some());
    }

    #[test]
    fn arrow_table_casts_text_available_to_bool() {
        let t = arrow_res();
        let as_text = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("resource_type", DataType::Utf8, true),
                Field::new("name", DataType::Utf8, true),
                Field::new("config_json", DataType::Utf8, true),
                Field::new("available", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["gateway"])),
                Arc::new(StringArray::from(vec!["gw0"])),
                Arc::new(StringArray::from(vec![Some("{}")])),
                Arc::new(StringArray::from(vec!["true"])),
            ],
        )
        .unwrap();
        t.upsert_batch(&as_text).unwrap();
        let out = t.to_batch().unwrap();
        assert_eq!(out.schema().field(3).data_type(), &DataType::Boolean);
        assert!(out.column(3).as_boolean().value(0));
    }

    #[test]
    fn relationships_differing_only_by_context_both_survive() {
        let t = arrow_rels();
        let b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("parent_type", DataType::Utf8, true),
                Field::new("parent_name", DataType::Utf8, true),
                Field::new("child_type", DataType::Utf8, true),
                Field::new("child_name", DataType::Utf8, true),
                Field::new("relationship_type", DataType::Utf8, true),
                Field::new("context", DataType::Utf8, true),
                Field::new("available", DataType::Boolean, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["core_node"; 3])),
                Arc::new(StringArray::from(vec!["cn1"; 3])),
                Arc::new(StringArray::from(vec!["wf_mac_domain"; 3])),
                Arc::new(StringArray::from(vec!["m1"; 3])),
                Arc::new(StringArray::from(vec!["serves"; 3])),
                Arc::new(StringArray::from(vec![Some("residential"), Some("mobility"), None])),
                Arc::new(BooleanArray::from(vec![true; 3])),
            ],
        )
        .unwrap();
        t.upsert_batch(&b).unwrap();
        assert_eq!(t.len(), 3, "residential, mobility and no-context edges are distinct rows");
    }

    #[test]
    fn arrow_config_validation() {
        let bad = |y: &str| StateTable::new(&cfg(y)).err().map(|e| format!("{:#}", e)).unwrap();
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\nstorage: arrow\ncolumn_types: { k: string }").contains("column_types for every column"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\nstorage: arrow\ncolumn_types: { k: int64, v: string }").contains("must be `string`"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\nstorage: arrow\nttl_secs: 5\ncolumn_types: { k: string, v: string }").contains("does not support"));
        assert!(bad("name: t\nkey: [k]\ncolumns: [v]\nstorage: arrow\ncolumn_types: { k: string, v: string }\nrefresh: { source: bigquery, project: p, query: q }").contains("does not support"));
    }

    #[test]
    fn lookup_only_methods_fail_on_arrow_tables() {
        let t = arrow_res();
        let key = vec!["resource_type".to_string(), "name".to_string()];
        let e = t.merge_batch(&batch(&[(Some("a"), "b", None, true)]), &key, &[]).unwrap_err().to_string();
        assert!(e.contains("storage: arrow") && e.contains("merge_batch"), "{}", e);
        assert!(t.lookup_table().is_err());
        assert!(t.get("a:b").is_err());
        assert_eq!(t.evict_stale(), 0);
    }
}
