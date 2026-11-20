//! Lookup-based stream JOIN for Level 2 enrichment.
//!
//! Maintains a global latest-state table from a secondary Kafka source.
//! Records are enriched by probing the lookup table per row (LEFT JOIN semantics).
//! The lookup table uses DashMap for concurrent updates from the secondary consumer.

use std::sync::{Arc, OnceLock, RwLock};
use std::time::Instant;

use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;

use dashmap::DashMap;
use tracing::debug;

// ─── Lookup Row ───

/// A single row in the lookup table — stores the latest values for selected columns.
#[derive(Debug, Clone)]
pub struct LookupRow {
    /// Column values (in the order of `select` config).
    pub values: Vec<LookupValue>,
    /// Timestamp of this record (for dedup: latest wins).
    pub record_ts: i64,
    /// Last update time (for TTL eviction).
    pub updated_at: Instant,
}

/// A typed lookup value.
#[derive(Debug, Clone)]
pub enum LookupValue {
    Null,
    Utf8(String),
    Int32(i32),
    Int64(i64),
    Float64(f64),
    Boolean(bool),
    /// List of nullable int32 values — propagates Arrow `List<Int32>` columns through the join.
    ListInt32(Vec<Option<i32>>),
    /// List of nullable int64 values — propagates Arrow `List<Int64>` columns through the join.
    ListInt64(Vec<Option<i64>>),
    /// List of nullable float64 values — propagates Arrow `List<Float64>` columns through the join.
    ListFloat64(Vec<Option<f64>>),
    /// List of nullable strings — propagates Arrow `List<Utf8>` columns through the join.
    ListUtf8(Vec<Option<String>>),
}

impl LookupValue {
    /// Convert to a display string for debugging.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            LookupValue::Utf8(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

// ─── Lookup Table ───

/// Thread-safe latest-state lookup table.
///
/// The secondary Kafka consumer updates this table concurrently.
/// The main pipeline probes it for enrichment during window flush.
pub struct LookupTable {
    /// Map from join key → latest row. Swappable so `replace_all` can publish
    /// a fully built map in one step: readers see the old rows or the new ones,
    /// never an empty table.
    inner: RwLock<Arc<DashMap<String, LookupRow>>>,
    /// Column names being tracked (in order).
    pub columns: Vec<String>,
    /// Default types supplied at construction time (Utf8 safe fallbacks).
    /// Used only when actual_column_types has not been set yet.
    default_column_types: Vec<DataType>,
    /// Actual Arrow types set once by set_column_types() on the first secondary batch.
    /// OnceLock: first caller wins; subsequent calls are lock-free no-ops.
    actual_column_types: OnceLock<Vec<DataType>>,
    /// TTL for entries (seconds). Entries older than this are evicted.
    pub ttl_secs: u64,
}

impl LookupTable {
    /// Create a new lookup table.
    pub fn new(columns: Vec<String>, column_types: Vec<DataType>, ttl_secs: u64) -> Self {
        Self {
            inner: RwLock::new(Arc::new(DashMap::new())),
            columns,
            default_column_types: column_types,
            actual_column_types: OnceLock::new(),
            ttl_secs,
        }
    }

    /// Update column types from actual Arrow schema.
    ///
    /// Only the FIRST call takes effect — OnceLock semantics guarantee no write contention
    /// after initialization. Called every secondary batch but is a lock-free no-op after
    /// the first call.
    pub fn set_column_types(&self, types: Vec<DataType>) {
        let _ = self.actual_column_types.set(types);
    }

    /// Read the current column types.
    ///
    /// Returns actual types if set_column_types has been called, otherwise the
    /// defaults supplied at construction (Utf8 safe fallbacks).
    pub fn get_column_types(&self) -> Vec<DataType> {
        self.actual_column_types
            .get()
            .cloned()
            .unwrap_or_else(|| self.default_column_types.clone())
    }

    /// The current map. Hold the returned `Arc` for a whole batch so every row
    /// probes the same snapshot, even if `replace_all` runs meanwhile.
    pub fn shared(&self) -> Arc<DashMap<String, LookupRow>> {
        Arc::clone(&self.inner.read().unwrap_or_else(|e| e.into_inner()))
    }

    /// Upsert a record into the lookup table (latest wins by record_ts).
    pub fn upsert(&self, key: String, values: Vec<LookupValue>, record_ts: i64) {
        let now = Instant::now();
        self.shared()
            .entry(key)
            .and_modify(|existing| {
                if record_ts >= existing.record_ts {
                    existing.values = values.clone();
                    existing.record_ts = record_ts;
                    existing.updated_at = now;
                }
            })
            .or_insert(LookupRow {
                values,
                record_ts,
                updated_at: now,
            });
    }

    /// Insert or overwrite a row unconditionally (state-table writes: the
    /// latest write wins regardless of record time).
    pub fn put(&self, key: String, values: Vec<LookupValue>) {
        self.shared().insert(key, LookupRow { values, record_ts: 0, updated_at: Instant::now() });
    }

    /// Probe the lookup table for a key. Returns None if not found.
    pub fn probe(&self, key: &str) -> Option<LookupRow> {
        self.shared().get(key).map(|entry| entry.value().clone())
    }

    /// Number of entries in the lookup table.
    pub fn len(&self) -> usize {
        self.shared().len()
    }

    /// Remove one key. Returns true if it was present.
    pub fn remove(&self, key: &str) -> bool {
        self.shared().remove(key).is_some()
    }

    /// Evict entries older than TTL.
    pub fn evict_stale(&self) -> usize {
        let ttl = std::time::Duration::from_secs(self.ttl_secs);
        let now = Instant::now();
        let map = self.shared();
        let before = map.len();
        map.retain(|_, row| now.duration_since(row.updated_at) < ttl);
        let evicted = before - map.len();
        if evicted > 0 {
            debug!(evicted, remaining = map.len(), "Lookup table evicted stale entries");
        }
        evicted
    }

    /// Clear all entries.
    pub fn clear(&self) {
        self.shared().clear();
    }

    /// Bulk load entries on top of the current rows.
    pub fn bulk_load(&self, entries: Vec<(String, Vec<LookupValue>)>) {
        let map = self.shared();
        for (key, row) in bulk_rows(entries) {
            map.insert(key, row);
        }
    }

    /// Replace every row at once (dimension refresh). The new map is built
    /// off to the side and swapped in, so lookups never hit an empty table.
    pub fn replace_all(&self, entries: Vec<(String, Vec<LookupValue>)>) {
        let map = DashMap::with_capacity(entries.len());
        for (key, row) in bulk_rows(entries) {
            map.insert(key, row);
        }
        *self.inner.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(map);
    }

    /// Enrich a RecordBatch by LEFT JOINing against the lookup table.
    ///
    /// For each row, probes the lookup table using the join key column.
    /// Appends lookup columns to the batch (NULL if no match found).
    pub fn enrich(
        &self,
        batch: &RecordBatch,
        join_key_col_idx: usize,
    ) -> Result<RecordBatch, arrow::error::ArrowError> {
        self.enrich_selected(batch, join_key_col_idx, None)
    }

    /// `enrich`, appending only the table columns whose `selected` flag is set
    /// (`None` = all). Used by readers of a named state table, whose rows also
    /// carry the key columns.
    pub fn enrich_selected(
        &self,
        batch: &RecordBatch,
        join_key_col_idx: usize,
        selected: Option<&[bool]>,
    ) -> Result<RecordBatch, arrow::error::ArrowError> {
        let n_rows = batch.num_rows();
        let _n_lookup_cols = self.columns.len();

        // Cast join key column to Utf8 — handles both Utf8 and Dictionary<*, Utf8> (enum32).
        let key_col = batch.column(join_key_col_idx);
        let key_col_utf8: ArrayRef = if key_col.data_type() == &DataType::Utf8 {
            key_col.clone()
        } else {
            arrow::compute::cast(key_col.as_ref(), &DataType::Utf8)?
        };
        let key_array = key_col_utf8
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                arrow::error::ArrowError::InvalidArgumentError(format!(
                    "JOIN key column must be castable to Utf8, got {:?}",
                    key_col.data_type()
                ))
            })?;

        let col_types = self.get_column_types();

        // Build lookup column arrays
        let mut lookup_builders: Vec<Box<dyn ArrayBuilder>> = col_types.iter().map(|dt| {
            match dt {
                DataType::Utf8 => Box::new(StringBuilder::with_capacity(n_rows, n_rows * 16)) as Box<dyn ArrayBuilder>,
                DataType::Int32 => Box::new(Int32Builder::with_capacity(n_rows)) as Box<dyn ArrayBuilder>,
                DataType::Int64 => Box::new(Int64Builder::with_capacity(n_rows)) as Box<dyn ArrayBuilder>,
                DataType::Float64 => Box::new(Float64Builder::with_capacity(n_rows)) as Box<dyn ArrayBuilder>,
                DataType::Boolean => Box::new(BooleanBuilder::with_capacity(n_rows)) as Box<dyn ArrayBuilder>,
                DataType::List(inner) => match inner.data_type() {
                    DataType::Int32 => Box::new(ListBuilder::new(Int32Builder::new())) as Box<dyn ArrayBuilder>,
                    DataType::Int64 => Box::new(ListBuilder::new(Int64Builder::new())) as Box<dyn ArrayBuilder>,
                    DataType::Float64 => Box::new(ListBuilder::new(Float64Builder::new())) as Box<dyn ArrayBuilder>,
                    _ => Box::new(ListBuilder::new(StringBuilder::new())) as Box<dyn ArrayBuilder>,
                },
                _ => Box::new(StringBuilder::with_capacity(n_rows, n_rows * 16)) as Box<dyn ArrayBuilder>,
            }
        }).collect();

        let mut hits = 0_u64;

        // Probe for each row — borrow DashMap ref directly instead of cloning
        let map = self.shared();
        for row_idx in 0..n_rows {
            if key_array.is_null(row_idx) {
                // NULL join key → no match possible; left-join semantics: NULL for all enriched cols
                for (col_idx, dt) in col_types.iter().enumerate() {
                    append_null(&mut lookup_builders[col_idx], dt);
                }
                continue;
            }
            let key = key_array.value(row_idx);
            if let Some(ref_guard) = map.get(key) {
                hits += 1;
                let lookup_row = ref_guard.value();
                for (col_idx, value) in lookup_row.values.iter().enumerate() {
                    match (col_types.get(col_idx).unwrap_or(&DataType::Utf8), value) {
                        (DataType::Utf8, LookupValue::Utf8(s)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_value(s);
                        }
                        (DataType::Int32, LookupValue::Int32(v)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(*v);
                        }
                        (DataType::Int64, LookupValue::Int64(v)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(*v);
                        }
                        (DataType::Float64, LookupValue::Float64(v)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_value(*v);
                        }
                        (DataType::Boolean, LookupValue::Boolean(v)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<BooleanBuilder>().unwrap().append_value(*v);
                        }
                        // BQ REST API returns all numeric values as JSON strings — parse them.
                        (DataType::Float64, LookupValue::Utf8(s)) => {
                            match s.parse::<f64>() {
                                Ok(f) => lookup_builders[col_idx].as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_value(f),
                                Err(_) => append_null(&mut lookup_builders[col_idx], &DataType::Float64),
                            }
                        }
                        (DataType::Int64, LookupValue::Utf8(s)) => {
                            match s.parse::<i64>() {
                                Ok(i) => lookup_builders[col_idx].as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(i),
                                Err(_) => append_null(&mut lookup_builders[col_idx], &DataType::Int64),
                            }
                        }
                        (DataType::Int32, LookupValue::Utf8(s)) => {
                            match s.parse::<i32>() {
                                Ok(i) => lookup_builders[col_idx].as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(i),
                                Err(_) => append_null(&mut lookup_builders[col_idx], &DataType::Int32),
                            }
                        }
                        // BQ returns integers via the REST API as JSON strings that parse as
                        // f64 first in extract_select_values, but set_column_types correctly
                        // marks them as Int64/Int32 via bq_field_type_to_arrow. Cast the float
                        // to the target integer type so the append doesn't fall to the null arm.
                        (DataType::Int64, LookupValue::Float64(v)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_value(*v as i64);
                        }
                        (DataType::Int32, LookupValue::Float64(v)) => {
                            lookup_builders[col_idx].as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_value(*v as i32);
                        }
                        (DataType::List(inner), LookupValue::ListInt32(items)) if matches!(inner.data_type(), DataType::Int32) => {
                            let b = lookup_builders[col_idx].as_any_mut().downcast_mut::<ListBuilder<Int32Builder>>().unwrap();
                            for v in items { match v { Some(x) => b.values().append_value(*x), None => b.values().append_null() } }
                            b.append(true);
                        }
                        (DataType::List(inner), LookupValue::ListInt64(items)) if matches!(inner.data_type(), DataType::Int64) => {
                            let b = lookup_builders[col_idx].as_any_mut().downcast_mut::<ListBuilder<Int64Builder>>().unwrap();
                            for v in items { match v { Some(x) => b.values().append_value(*x), None => b.values().append_null() } }
                            b.append(true);
                        }
                        (DataType::List(inner), LookupValue::ListFloat64(items)) if matches!(inner.data_type(), DataType::Float64) => {
                            let b = lookup_builders[col_idx].as_any_mut().downcast_mut::<ListBuilder<Float64Builder>>().unwrap();
                            for v in items { match v { Some(x) => b.values().append_value(*x), None => b.values().append_null() } }
                            b.append(true);
                        }
                        (DataType::List(inner), LookupValue::ListUtf8(items)) if matches!(inner.data_type(), DataType::Utf8) => {
                            let b = lookup_builders[col_idx].as_any_mut().downcast_mut::<ListBuilder<StringBuilder>>().unwrap();
                            for v in items { match v { Some(x) => b.values().append_value(x), None => b.values().append_value("") } }
                            b.append(true);
                        }
                        _ => {
                            // Type mismatch or null — append null
                            append_null(&mut lookup_builders[col_idx], col_types.get(col_idx).unwrap_or(&DataType::Utf8));
                        }
                    }
                }
            } else {
                // No match — append NULLs for all lookup columns
                for (col_idx, dt) in col_types.iter().enumerate() {
                    append_null(&mut lookup_builders[col_idx], dt);
                }
            }
        }

        debug!(rows = n_rows, hits, miss = n_rows as u64 - hits, "Lookup JOIN completed");

        // Build the enriched batch: original columns + lookup columns
        let mut schema_fields: Vec<Arc<Field>> = batch.schema().fields().iter().map(|f| f.clone()).collect();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();

        for (col_idx, col_name) in self.columns.iter().enumerate() {
            if selected.is_some_and(|m| !m[col_idx]) {
                continue;
            }
            // Left-batch columns take priority: if the name already exists (e.g. produced
            // by a preceding array_enrich stage), do NOT append a duplicate.  A second
            // column of the wrong type (e.g. Utf8 where List(Utf8) already sits) would
            // cause flex-format's strict type enforcement to reject the shard.
            if batch.schema().index_of(col_name).is_ok() {
                debug!(
                    column = %col_name,
                    "enrich: skipping lookup column — name already present in left batch (left value preserved)"
                );
                continue;
            }
            schema_fields.push(Arc::new(Field::new(col_name, col_types.get(col_idx).cloned().unwrap_or(DataType::Utf8), true)));
            columns.push(lookup_builders[col_idx].finish());
        }

        let schema = Arc::new(arrow::datatypes::Schema::new(schema_fields));
        RecordBatch::try_new(schema, columns)
    }
}

fn bulk_rows(entries: Vec<(String, Vec<LookupValue>)>) -> impl Iterator<Item = (String, LookupRow)> {
    let now = Instant::now();
    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    entries
        .into_iter()
        .map(move |(key, values)| (key, LookupRow { values, record_ts: now_epoch, updated_at: now }))
}

/// Append a null to a type-specific builder.
fn append_null(builder: &mut Box<dyn ArrayBuilder>, dt: &DataType) {
    match dt {
        DataType::Utf8 => builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_null(),
        DataType::Int32 => builder.as_any_mut().downcast_mut::<Int32Builder>().unwrap().append_null(),
        DataType::Int64 => builder.as_any_mut().downcast_mut::<Int64Builder>().unwrap().append_null(),
        DataType::Float64 => builder.as_any_mut().downcast_mut::<Float64Builder>().unwrap().append_null(),
        DataType::Boolean => builder.as_any_mut().downcast_mut::<BooleanBuilder>().unwrap().append_null(),
        DataType::List(inner) => match inner.data_type() {
            DataType::Int32 => builder.as_any_mut().downcast_mut::<ListBuilder<Int32Builder>>().unwrap().append_null(),
            DataType::Int64 => builder.as_any_mut().downcast_mut::<ListBuilder<Int64Builder>>().unwrap().append_null(),
            DataType::Float64 => builder.as_any_mut().downcast_mut::<ListBuilder<Float64Builder>>().unwrap().append_null(),
            _ => builder.as_any_mut().downcast_mut::<ListBuilder<StringBuilder>>().unwrap().append_null(),
        },
        _ => builder.as_any_mut().downcast_mut::<StringBuilder>().unwrap().append_null(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_upsert_latest_wins() {
        let table = LookupTable::new(
            vec!["realm".into()],
            vec![DataType::Utf8],
            3600,
        );

        // Insert old record
        table.upsert("mac1".into(), vec![LookupValue::Utf8("old_realm".into())], 100);
        // Insert newer record
        table.upsert("mac1".into(), vec![LookupValue::Utf8("new_realm".into())], 200);
        // Insert stale record (should NOT overwrite)
        table.upsert("mac1".into(), vec![LookupValue::Utf8("stale_realm".into())], 50);

        let row = table.probe("mac1").unwrap();
        assert_eq!(row.values[0].as_str(), Some("new_realm"));
        assert_eq!(row.record_ts, 200);
    }

    #[test]
    fn replace_all_swaps_without_an_empty_gap() {
        let table = Arc::new(LookupTable::new(vec!["v".into()], vec![DataType::Utf8], 0));
        let rows = |tag: &str| (0..2000).map(|i| (format!("k{}", i), vec![LookupValue::Utf8(tag.into())])).collect::<Vec<_>>();
        table.replace_all(rows("old"));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = {
            let (table, stop) = (table.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut misses = 0;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    if table.probe("k1999").is_none() {
                        misses += 1;
                    }
                }
                misses
            })
        };
        for i in 0..50 {
            table.replace_all(rows(if i % 2 == 0 { "new" } else { "old" }));
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(reader.join().unwrap(), 0);

        table.replace_all(vec![("only".into(), vec![LookupValue::Utf8("x".into())])]);
        assert_eq!(table.len(), 1);
        assert!(table.remove("only"));
        assert!(!table.remove("only"));
    }

    #[test]
    fn test_probe_miss() {
        let table = LookupTable::new(vec![], vec![], 3600);
        assert!(table.probe("nonexistent").is_none());
    }

    #[test]
    fn test_set_column_types_first_call_wins() {
        // After the OnceLock fix: first call to set_column_types must win;
        // a second call on the same batch loop must be a no-op.
        let lt = LookupTable::new(vec!["x".to_string()], vec![DataType::Utf8], 60);
        lt.set_column_types(vec![DataType::Int64]);   // first call — must stick
        lt.set_column_types(vec![DataType::Float64]); // second call — must be ignored
        assert_eq!(
            lt.get_column_types(),
            vec![DataType::Int64],
            "first set_column_types call must win; subsequent calls must be no-ops"
        );
    }

    #[test]
    fn test_get_column_types_falls_back_to_default_before_set() {
        // If set_column_types is never called, get_column_types must return the
        // initial defaults supplied to new().
        let lt = LookupTable::new(
            vec!["col".to_string()],
            vec![DataType::Utf8],
            60,
        );
        assert_eq!(lt.get_column_types(), vec![DataType::Utf8]);
    }

    #[test]
    fn test_enrich_batch() {
        let table = LookupTable::new(
            vec!["realm".into(), "beamid".into()],
            vec![DataType::Utf8, DataType::Int32],
            3600,
        );

        table.upsert(
            "mac1".into(),
            vec![LookupValue::Utf8("us-west".into()), LookupValue::Int32(42)],
            100,
        );

        // Build input batch with a key column
        let key_col = StringArray::from(vec!["mac1", "mac2", "mac1"]);
        let val_col = Int64Array::from(vec![1000, 2000, 3000]);
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("mt_mac", DataType::Utf8, false),
            Field::new("octets", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(key_col), Arc::new(val_col)],
        ).unwrap();

        let enriched = table.enrich(&batch, 0).unwrap();
        assert_eq!(enriched.num_columns(), 4); // 2 original + 2 lookup
        assert_eq!(enriched.num_rows(), 3);

        // Check realm column
        let realm = enriched.column(2).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(realm.value(0), "us-west"); // mac1 → hit
        assert!(realm.is_null(1));              // mac2 → miss
        assert_eq!(realm.value(2), "us-west"); // mac1 → hit

        // Check beamid column
        let beam = enriched.column(3).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(beam.value(0), 42);
        assert!(beam.is_null(1));
        assert_eq!(beam.value(2), 42);
    }

    // ─── TDD: NULL join key must not match "" entry ───

    #[test]
    fn test_enrich_null_join_key_produces_nulls_not_empty_string_match() {
        // A stream row with a NULL join key must not match a dimension entry keyed on "".
        // Previously, key_array.value(row_idx) on a null slot returned "" (Arrow convention),
        // causing a false match against any "" entry in the lookup table.
        let table = LookupTable::new(
            vec!["realm".into()],
            vec![DataType::Utf8],
            3600,
        );
        // Explicitly insert an entry under the "" key
        table.upsert("".into(), vec![LookupValue::Utf8("should-not-match".into())], 100);
        table.upsert("mac1".into(), vec![LookupValue::Utf8("us-west".into())], 100);

        // Row 0: key = "mac1" (hit), Row 1: key = NULL (must miss), Row 2: key = "" (hit)
        let key_col = StringArray::from(vec![Some("mac1"), None, Some("")]);
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("mt_mac", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(key_col)]).unwrap();

        let enriched = table.enrich(&batch, 0).unwrap();
        let realm = enriched.column(1).as_any().downcast_ref::<StringArray>().unwrap();

        assert_eq!(realm.value(0), "us-west",        "mac1 must match its entry");
        assert!(realm.is_null(1),                    "NULL key must produce NULL enriched columns, not match \"\"");
        assert_eq!(realm.value(2), "should-not-match", "\"\" key must match its own entry");
    }

    /// Regression guard for the stream-join duplicate-column corruption.
    ///
    /// When the stream join's `select` list contains a column that ALREADY EXISTS in
    /// the left batch (e.g. `site_polarizations` added by array_enrich as
    /// `List(Utf8)`), `enrich()` must NOT append a duplicate `Utf8` column with the
    /// same name. Adding a second column of the wrong type causes `coerce_batch_to_schema`
    /// in flex-format to fail with "Strict type enforcement failed" when it encounters
    /// the duplicate Utf8 field while the manifest declares `list_string`.
    ///
    /// Expected behavior: left-batch column takes priority; no duplicate is appended.
    #[test]
    fn enrich_skips_lookup_column_when_name_already_in_left_batch() {
        use arrow::datatypes::Field;

        // A LookupTable that selects `site_polarizations` — the stream join's
        // secondary source stores it as plain Utf8.
        let table = LookupTable::new(
            vec!["site_polarizations".into(), "tx_rate".into()],
            vec![DataType::Utf8, DataType::Int64],
            3600,
        );
        table.upsert(
            "site-1".into(),
            vec![
                LookupValue::Utf8("H,V".into()),       // scalar Utf8 in the secondary topic
                LookupValue::Int64(1_000_000),
            ],
            100,
        );

        // Left batch already contains `site_polarizations` as List(Utf8)
        // (produced by array_enrich before this join stage runs).
        let list_utf8_type = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)));
        let mut lb = arrow::array::ListBuilder::new(arrow::array::StringBuilder::new());
        lb.values().append_value("H");
        lb.values().append_value("V");
        lb.append(true); // site-1 row
        let polarizations_col = lb.finish();

        let key_col = arrow::array::StringArray::from(vec!["site-1"]);
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("site_id", DataType::Utf8, false),
            Field::new("site_polarizations", list_utf8_type.clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(key_col), Arc::new(polarizations_col)],
        ).unwrap();

        let enriched = table.enrich(&batch, 0).unwrap();

        // Must have exactly 3 columns: site_id, site_polarizations, tx_rate.
        // The duplicate site_polarizations (Utf8) must NOT have been appended.
        assert_eq!(
            enriched.num_columns(), 3,
            "enrich() must not append a duplicate column for a name already in the left batch"
        );

        // The original List(Utf8) column must be preserved (not overwritten with Utf8).
        let enriched_schema = enriched.schema();
        let pol_field = enriched_schema.field_with_name("site_polarizations")
            .expect("column must still exist");
        assert_eq!(
            pol_field.data_type(), &list_utf8_type,
            "site_polarizations must remain List(Utf8), not be replaced by Utf8"
        );

        // tx_rate (new column, not in left batch) must still be added.
        assert!(
            enriched.schema().field_with_name("tx_rate").is_ok(),
            "tx_rate (new join column) must be appended"
        );
        let tx = enriched
            .column_by_name("tx_rate")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(tx.value(0), 1_000_000);
    }

    #[test]
    fn test_enrich_propagates_list_int32_column() {
        // Regression guard for BUG-stream-join-drops-list-columns: a List<Int32>
        // lookup column (e.g. `fl_reb_ids`) must propagate through enrich() as a
        // List<Int32> array, NOT be silently coerced to Utf8/Null.
        use arrow::datatypes::Field;

        let list_i32_type = DataType::List(Arc::new(Field::new("item", DataType::Int32, true)));
        let table = LookupTable::new(
            vec!["fl_reb_ids".into()],
            vec![list_i32_type.clone()],
            3600,
        );

        // mac1 → [10, 20, 30], mac2 → [] (empty list)
        table.upsert(
            "mac1".into(),
            vec![LookupValue::ListInt32(vec![Some(10), Some(20), Some(30)])],
            100,
        );
        table.upsert(
            "mac2".into(),
            vec![LookupValue::ListInt32(vec![])],
            100,
        );

        // Rows: mac1 (hit), mac3 (miss → null list), mac2 (hit → empty list)
        let key_col = StringArray::from(vec!["mac1", "mac3", "mac2"]);
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("modem_mac", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(key_col)]).unwrap();

        let enriched = table.enrich(&batch, 0).unwrap();
        assert_eq!(enriched.num_columns(), 2, "original + 1 list lookup col");

        let col = enriched.column_by_name("fl_reb_ids").expect("list column exists");
        assert_eq!(
            col.data_type(), &list_i32_type,
            "enriched column must stay List<Int32>, not degrade to Utf8"
        );
        let list = col.as_any().downcast_ref::<ListArray>().expect("must be ListArray");

        // Row 0: [10, 20, 30]
        let r0 = list.value(0);
        let r0 = r0.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(r0.values(), &[10, 20, 30]);

        // Row 1: miss → null list
        assert!(list.is_null(1), "cache miss must yield a NULL list, not empty/garbage");

        // Row 2: [] empty list (present but zero-length)
        assert!(!list.is_null(2), "empty-list hit must be non-null");
        assert_eq!(list.value(2).len(), 0, "empty list must have zero elements");
    }

    #[test]
    fn test_enrich_numeric_cols_preserved_before_set_column_types_with_declared_defaults() {
        // Regression guard for the race condition where enrich() runs before the first
        // secondary (NDR) batch calls set_column_types().  In that state, get_column_types()
        // falls back to default_column_types.  If defaults are all Utf8 (pipeline.rs bug),
        // Int32/Float64 values are lost: they hit the `_ => append_null` arm, producing a
        // StringArray with NULLs — which permanently poisons the BQ proto schema.
        //
        // The fix initialises defaults from static_columns via col_type_str_to_arrow().
        // This test:
        //   RED  — fails to compile until col_type_str_to_arrow is implemented.
        //   GREEN — passes once the helper exists and pipeline.rs:932 uses it.

        use crate::engine::pipeline::col_type_str_to_arrow;

        let col_types = vec![
            col_type_str_to_arrow("enum32"),   // realm    → Utf8
            col_type_str_to_arrow("int32"),    // beamid   → Int32
            col_type_str_to_arrow("float64"),  // latitude → Float64
        ];
        assert_eq!(col_types[1], DataType::Int32,   "col_type_str_to_arrow(\"int32\") must be Int32");
        assert_eq!(col_types[2], DataType::Float64, "col_type_str_to_arrow(\"float64\") must be Float64");

        let lt = LookupTable::new(
            vec!["realm".into(), "beamid".into(), "latitude".into()],
            col_types,
            60,
        );
        lt.upsert(
            "aa:bb:cc:dd:ee:ff".into(),
            vec![
                LookupValue::Utf8("us-west".into()),
                LookupValue::Int32(42),
                LookupValue::Float64(37.5),
            ],
            100,
        );

        // Enrich WITHOUT calling set_column_types() — simulates the race:
        // primary window flushes before the first NDR batch arrives.
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("mt_mac", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec!["aa:bb:cc:dd:ee:ff"]))],
        ).unwrap();
        let enriched = lt.enrich(&batch, 0).unwrap();

        // beamid must be Int32Array with value 42, NOT StringArray with NULLs.
        let beamid_col = enriched.column_by_name("beamid").expect("beamid column exists");
        assert_eq!(
            beamid_col.data_type(), &DataType::Int32,
            "beamid must be Int32Array when LookupTable default is Int32; \
             got {:?} — indicates defaults were Utf8 (pipeline.rs bug)",
            beamid_col.data_type()
        );
        let beamid_arr = beamid_col.as_any().downcast_ref::<Int32Array>()
            .expect("beamid must downcast as Int32Array");
        assert_eq!(beamid_arr.value(0), 42, "beamid value must be 42 after join");

        // latitude must be Float64Array with value 37.5.
        let lat_col = enriched.column_by_name("latitude").expect("latitude column exists");
        assert_eq!(
            lat_col.data_type(), &DataType::Float64,
            "latitude must be Float64Array when LookupTable default is Float64"
        );
        let lat_arr = lat_col.as_any().downcast_ref::<Float64Array>()
            .expect("latitude must downcast as Float64Array");
        assert!((lat_arr.value(0) - 37.5).abs() < 1e-10, "latitude value must be 37.5");
    }
}
