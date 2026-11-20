//! Segment-based Arrow storage for state tables declared `storage: arrow`.
//!
//! Every write appends one immutable segment, so a bootstrap batch is kept as-is
//! (no row copy) and a streaming change is a one-row segment. A row is current
//! while its live flag is set. Keys are found through a hash index whose
//! candidates are confirmed against the Arrow key values, so key strings are
//! never copied and a collision cannot return the wrong row.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use anyhow::{bail, Result};
use arrow::array::{Array, ArrayRef, AsArray, UInt32Array};
use arrow::compute::{concat_batches, take};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;
use smallvec::{smallvec, SmallVec};
use tracing::warn;

pub type RowId = u32;
pub const MAX_SEGMENTS: usize = 64;
pub const SMALL_SEGMENT_ROWS: usize = 1024;
pub type KeyHasher = fn(&[Option<&str>]) -> u64;

/// Fixed seeds keep hashes stable across runs (tests rely on determinism).
pub fn default_key_hash(parts: &[Option<&str>]) -> u64 {
    let mut h = ahash::RandomState::with_seeds(0x5eed, 0xc0de, 0xfeed, 0xbeef).build_hasher();
    for p in parts {
        match p {
            None => 0u8.hash(&mut h),
            Some(s) => {
                1u8.hash(&mut h);
                s.hash(&mut h);
            }
        }
    }
    h.finish()
}

#[derive(Debug, Default)]
pub struct UpsertOutcome {
    pub inserted: Vec<RowId>,
    pub replaced: Vec<RowId>,
    pub compacted: bool,
}

#[derive(Debug, Default)]
pub struct DeleteOutcome {
    pub removed: Option<RowId>,
    pub compacted: bool,
}

#[derive(Debug)]
pub struct ArrowStore {
    schema: SchemaRef,
    key_len: usize,
    data: RwLock<StoreData>,
}

#[derive(Debug)]
pub struct StoreData {
    schema: SchemaRef,
    key_len: usize,
    hasher: KeyHasher,
    segments: Vec<RecordBatch>,
    /// `starts[i]` = first RowId of `segments[i]`.
    starts: Vec<RowId>,
    total: RowId,
    live: Vec<bool>,
    live_count: usize,
    index: HashMap<u64, SmallVec<[RowId; 1]>>,
    version: u64,
}

impl ArrowStore {
    pub fn new(schema: SchemaRef, key_len: usize) -> Result<Self> {
        Self::with_hasher(schema, key_len, default_key_hash)
    }

    pub fn with_hasher(schema: SchemaRef, key_len: usize, hasher: KeyHasher) -> Result<Self> {
        if key_len == 0 || key_len > schema.fields().len() {
            bail!("arrow store: key_len {} out of range for {} columns", key_len, schema.fields().len());
        }
        for f in &schema.fields()[..key_len] {
            if f.data_type() != &DataType::Utf8 {
                bail!("arrow store: key column `{}` must be Utf8, got {:?}", f.name(), f.data_type());
            }
        }
        let data = StoreData {
            schema: schema.clone(),
            key_len,
            hasher,
            segments: Vec::new(),
            starts: Vec::new(),
            total: 0,
            live: Vec::new(),
            live_count: 0,
            index: HashMap::new(),
            version: 0,
        };
        Ok(Self { schema, key_len, data: RwLock::new(data) })
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn key_len(&self) -> usize {
        self.key_len
    }

    pub fn read(&self) -> RwLockReadGuard<'_, StoreData> {
        self.data.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, StoreData> {
        self.data.write().unwrap_or_else(|e| e.into_inner())
    }

    /// A write that does not go through a `Graph`: bumps the version so any
    /// graph over this store rebuilds its indexes before its next read.
    pub fn upsert(&self, batch: RecordBatch) -> Result<usize> {
        let n = batch.num_rows();
        let mut d = self.write();
        d.append(batch)?;
        d.version += 1;
        Ok(n)
    }

    /// A write made by a `Graph`, which applies the outcome to its own indexes.
    pub fn upsert_tracked(&self, batch: RecordBatch) -> Result<UpsertOutcome> {
        self.write().append(batch)
    }

    pub fn delete_tracked(&self, key: &[Option<&str>]) -> DeleteOutcome {
        self.write().delete(key)
    }
}

impl StoreData {
    fn locate(&self, row: RowId) -> (usize, usize) {
        debug_assert!(row < self.total, "row ID {} is out of range (total {}); row IDs are invalid after compaction", row, self.total);
        let seg = self.starts.partition_point(|&s| s <= row) - 1;
        (seg, (row - self.starts[seg]) as usize)
    }

    pub fn str_at(&self, col: usize, row: RowId) -> Option<&str> {
        let (s, r) = self.locate(row);
        let a = self.segments[s].column(col).as_string_opt::<i32>()?;
        if a.is_null(r) { None } else { Some(a.value(r)) }
    }

    pub fn bool_at(&self, col: usize, row: RowId) -> Option<bool> {
        let (s, r) = self.locate(row);
        let a = self.segments[s].column(col).as_boolean_opt()?;
        if a.is_null(r) { None } else { Some(a.value(r)) }
    }

    pub fn is_live(&self, row: RowId) -> bool {
        self.live.get(row as usize).copied().unwrap_or(false)
    }

    fn key_eq(&self, row: RowId, key: &[Option<&str>]) -> bool {
        (0..self.key_len).all(|c| self.str_at(c, row) == key[c])
    }

    fn row_hash(&self, row: RowId) -> u64 {
        let parts: SmallVec<[Option<&str>; 8]> = (0..self.key_len).map(|c| self.str_at(c, row)).collect();
        (self.hasher)(&parts)
    }

    pub fn probe(&self, key: &[Option<&str>]) -> Option<RowId> {
        if key.len() != self.key_len {
            return None;
        }
        self.index
            .get(&(self.hasher)(key))?
            .iter()
            .copied()
            .find(|&r| self.is_live(r) && self.key_eq(r, key))
    }

    pub fn live_rows(&self) -> impl Iterator<Item = RowId> + '_ {
        (0..self.total).filter(move |&r| self.live[r as usize])
    }

    pub fn len(&self) -> usize {
        self.live_count
    }

    pub fn is_empty(&self) -> bool {
        self.live_count == 0
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    #[cfg(test)]
    pub fn column_values(&self, col: usize) -> Vec<&ArrayRef> {
        self.segments.iter().map(|s| s.column(col)).collect()
    }

    /// Extract live rows from a segment. Returns None if no live rows, Some(batch) if all rows are live
    /// (re-using the segment's RecordBatch), or Some(batch) with a `take` if partially live.
    fn segment_live_rows(&self, seg_idx: usize) -> Result<Option<RecordBatch>> {
        let seg = &self.segments[seg_idx];
        let start = self.starts[seg_idx];
        let idx: Vec<u32> = (0..seg.num_rows() as u32)
            .filter(|&r| self.live[(start + r) as usize])
            .collect();
        if idx.is_empty() {
            return Ok(None);
        }
        if idx.len() == seg.num_rows() {
            return Ok(Some(seg.clone()));
        }
        let indices = UInt32Array::from(idx);
        let cols: Vec<ArrayRef> = seg
            .columns()
            .iter()
            .map(|c| take(c.as_ref(), &indices, None))
            .collect::<Result<_, _>>()?;
        Ok(Some(RecordBatch::try_new(self.schema.clone(), cols)?))
    }

    /// Live rows of every segment, in row order, as one batch.
    pub fn to_batch(&self) -> Result<RecordBatch> {
        let mut pieces = Vec::with_capacity(self.segments.len());
        for i in 0..self.segments.len() {
            if let Some(batch) = self.segment_live_rows(i)? {
                pieces.push(batch);
            }
        }
        if pieces.is_empty() {
            return Ok(RecordBatch::new_empty(self.schema.clone()));
        }
        Ok(concat_batches(&self.schema, &pieces)?)
    }

    fn unindex(&mut self, row: RowId) {
        let h = self.row_hash(row);
        if let Some(bucket) = self.index.get_mut(&h) {
            bucket.retain(|r| *r != row);
            if bucket.is_empty() {
                self.index.remove(&h);
            }
        }
    }

    fn append(&mut self, batch: RecordBatch) -> Result<UpsertOutcome> {
        let same = batch.schema().fields().len() == self.schema.fields().len()
            && batch.schema().fields().iter().zip(self.schema.fields()).all(|(a, b)| a.name() == b.name() && a.data_type() == b.data_type());
        if !same {
            bail!("arrow store: batch schema {:?} does not match table schema {:?}", batch.schema(), self.schema);
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(UpsertOutcome::default());
        }
        let first = self.total;
        let Some(end) = (first as usize).checked_add(n).filter(|e| *e <= RowId::MAX as usize) else {
            bail!("arrow store: more than {} rows", RowId::MAX);
        };
        // Re-wrap with the table schema so every segment shares one SchemaRef.
        let batch = RecordBatch::try_new(self.schema.clone(), batch.columns().to_vec())?;
        self.segments.push(batch);
        self.starts.push(first);
        self.total = end as RowId;
        self.live.resize(end, false);

        let mut out = UpsertOutcome::default();
        for row in first..self.total {
            let parts: SmallVec<[Option<String>; 8]> = (0..self.key_len).map(|c| self.str_at(c, row).map(str::to_owned)).collect();
            let key: SmallVec<[Option<&str>; 8]> = parts.iter().map(|p| p.as_deref()).collect();
            if let Some(old) = self.probe(&key) {
                self.live[old as usize] = false;
                self.live_count -= 1;
                self.unindex(old);
                if old < first {
                    out.replaced.push(old);
                }
            }
            let h = (self.hasher)(&key);
            self.index.entry(h).or_insert_with(|| smallvec![]).push(row);
            self.live[row as usize] = true;
            self.live_count += 1;
        }
        out.inserted = (first..self.total).filter(|&r| self.live[r as usize]).collect();
        out.compacted = self.maybe_compact();
        Ok(out)
    }

    fn delete(&mut self, key: &[Option<&str>]) -> DeleteOutcome {
        let Some(row) = self.probe(key) else { return DeleteOutcome::default() };
        self.live[row as usize] = false;
        self.live_count -= 1;
        self.unindex(row);
        let compacted = self.maybe_compact();
        DeleteOutcome { removed: Some(row), compacted }
    }

    fn maybe_compact(&mut self) -> bool {
        let dead_heavy = self.total > 0 && self.live_count * 2 < self.total as usize;

        // Dead-heavy: always do full compaction
        if dead_heavy {
            return match self.compact_full() {
                Ok(()) => true,
                Err(e) => {
                    warn!(error = %e, "arrow store: compaction failed; keeping segments, will retry on next write");
                    false
                }
            };
        }

        // Too many segments: try tiered compaction first
        if self.segments.len() > MAX_SEGMENTS {
            return match self.compact_small_segments() {
                Ok(()) => true,
                Err(e) => {
                    warn!(error = %e, "arrow store: small segment compaction failed; keeping segments, will retry on next write");
                    false
                }
            };
        }

        false
    }

    /// Tiered compaction: merge only small segments, keeping large segments as-is.
    /// If still > MAX_SEGMENTS after merging small segments, do a full compaction.
    /// Resulting order: large segments in their original relative order, then the merged small segment.
    fn compact_small_segments(&mut self) -> Result<()> {
        // Partition segments into large and small
        let mut large_indices = Vec::new();
        let mut small_batches = Vec::new();

        for (i, seg) in self.segments.iter().enumerate() {
            if seg.num_rows() >= SMALL_SEGMENT_ROWS {
                large_indices.push(i);
            } else {
                if let Some(batch) = self.segment_live_rows(i)? {
                    small_batches.push(batch);
                }
            }
        }

        // If we still have > MAX_SEGMENTS after merging small ones, do full compaction
        let resulting_count = large_indices.len() + if small_batches.is_empty() { 0 } else { 1 };
        if resulting_count > MAX_SEGMENTS {
            return self.compact_full();
        }

        // Build new state: large segments first (in original order), then merged small segment
        let mut new_segments = Vec::new();
        let mut new_starts = Vec::new();
        let mut new_total: RowId = 0;

        // Add large segments (drop any that have no live rows)
        for &i in &large_indices {
            if let Some(batch) = self.segment_live_rows(i)? {
                new_segments.push(batch);
                new_starts.push(new_total);
                new_total += new_segments.last().unwrap().num_rows() as RowId;
            }
        }

        // Add merged small segment if any
        if !small_batches.is_empty() {
            let merged = concat_batches(&self.schema, &small_batches)?;
            new_segments.push(merged);
            new_starts.push(new_total);
            new_total += new_segments.last().unwrap().num_rows() as RowId;
        }

        // Rebuild state
        self.segments = new_segments;
        self.starts = new_starts;
        self.total = new_total;
        self.live = vec![true; new_total as usize];
        self.live_count = new_total as usize;
        self.index.clear();

        for row in 0..self.total {
            let h = self.row_hash(row);
            self.index.entry(h).or_insert_with(|| smallvec![]).push(row);
        }

        self.version += 1;
        Ok(())
    }

    /// Full compaction: merge all segments into one.
    fn compact_full(&mut self) -> Result<()> {
        let merged = self.to_batch()?;
        let n = merged.num_rows();
        self.segments.clear();
        self.starts.clear();
        self.index.clear();
        if n > 0 {
            self.segments.push(merged);
            self.starts.push(0);
        }
        self.total = n as RowId;
        self.live = vec![true; n];
        self.live_count = n;
        for row in 0..self.total {
            let h = self.row_hash(row);
            self.index.entry(h).or_insert_with(|| smallvec![]).push(row);
        }
        self.version += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{BooleanArray, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Utf8, true),
            Field::new("k2", DataType::Utf8, true),
            Field::new("v", DataType::Utf8, true),
            Field::new("ok", DataType::Boolean, true),
        ]))
    }

    fn batch(rows: &[(Option<&str>, Option<&str>, Option<&str>, bool)]) -> RecordBatch {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
                Arc::new(BooleanArray::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    }

    fn store() -> ArrowStore {
        ArrowStore::new(schema(), 2).unwrap()
    }

    #[test]
    fn upsert_then_probe_reads_values_from_arrow() {
        let s = store();
        assert_eq!(s.upsert(batch(&[(Some("a"), Some("1"), Some("x"), true)])).unwrap(), 1);
        let d = s.read();
        let row = d.probe(&[Some("a"), Some("1")]).unwrap();
        assert_eq!(d.str_at(2, row), Some("x"));
        assert_eq!(d.bool_at(3, row), Some(true));
        assert_eq!(d.len(), 1);
        assert!(d.probe(&[Some("a"), Some("2")]).is_none());
    }

    #[test]
    fn latest_write_wins_across_and_within_batches() {
        let s = store();
        s.upsert(batch(&[(Some("a"), Some("1"), Some("old"), true)])).unwrap();
        let o = s
            .upsert_tracked(batch(&[
                (Some("a"), Some("1"), Some("mid"), true),
                (Some("a"), Some("1"), Some("new"), true),
            ]))
            .unwrap();
        assert_eq!(o.inserted, vec![2], "only the last row per key is live");
        assert_eq!(o.replaced, vec![0], "only pre-existing rows are reported replaced");
        let d = s.read();
        assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some("1")]).unwrap()), Some("new"));
        assert_eq!(d.len(), 1);
    }

    #[test]
    fn null_key_part_is_a_value() {
        let s = store();
        s.upsert(batch(&[
            (Some("a"), None, Some("null-k2"), true),
            (Some("a"), Some(""), Some("empty-k2"), true),
        ]))
        .unwrap();
        let d = s.read();
        assert_eq!(d.len(), 2, "null and empty string are different keys");
        assert_eq!(d.str_at(2, d.probe(&[Some("a"), None]).unwrap()), Some("null-k2"));
        assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some("")]).unwrap()), Some("empty-k2"));
    }

    #[test]
    fn delete_removes_the_row() {
        let s = store();
        s.upsert(batch(&[(Some("a"), Some("1"), None, true)])).unwrap();
        let o = s.delete_tracked(&[Some("a"), Some("1")]);
        assert_eq!(o.removed, Some(0));
        assert!(s.read().probe(&[Some("a"), Some("1")]).is_none());
        assert_eq!(s.read().len(), 0);
        assert_eq!(s.delete_tracked(&[Some("a"), Some("1")]).removed, None);
        // upsert after delete works
        s.upsert(batch(&[(Some("a"), Some("1"), Some("back"), true)])).unwrap();
        let d = s.read();
        assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some("1")]).unwrap()), Some("back"));
    }

    #[test]
    fn hash_collision_never_returns_the_wrong_row() {
        fn collide(_: &[Option<&str>]) -> u64 { 42 }
        let s = ArrowStore::with_hasher(schema(), 2, collide).unwrap();
        s.upsert(batch(&[
            (Some("a"), Some("1"), Some("one"), true),
            (Some("b"), Some("2"), Some("two"), true),
        ]))
        .unwrap();
        let d = s.read();
        assert_eq!(d.len(), 2);
        assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some("1")]).unwrap()), Some("one"));
        assert_eq!(d.str_at(2, d.probe(&[Some("b"), Some("2")]).unwrap()), Some("two"));
        assert!(d.probe(&[Some("c"), Some("3")]).is_none());
    }

    #[test]
    fn compaction_keeps_exactly_the_live_rows_and_bumps_version() {
        let s = store();
        let v0 = s.read().version();
        let mut compacted = false;
        for i in 0..=MAX_SEGMENTS {
            let k = format!("k{}", i % 10);
            let o = s.upsert_tracked(batch(&[(Some("a"), Some(&k), Some(&k), true)])).unwrap();
            compacted |= o.compacted;
        }
        assert!(compacted, "more than MAX_SEGMENTS segments must compact");
        let d = s.read();
        assert!(d.segment_count() <= MAX_SEGMENTS);
        assert_eq!(d.len(), 10);
        assert!(d.version() > v0, "compaction bumps the version");
        for i in 0..10 {
            let k = format!("k{}", i);
            assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some(&k)]).unwrap()), Some(k.as_str()));
        }
        let out = d.to_batch().unwrap();
        assert_eq!(out.num_rows(), 10);
    }

    #[test]
    fn segment_limit_compaction_with_distinct_keys() {
        let s = store();
        let mut compacted = false;
        // Write MAX_SEGMENTS+1 one-row batches with distinct keys
        for i in 0..=MAX_SEGMENTS {
            let k = format!("k{}", i);
            let o = s.upsert_tracked(batch(&[(Some("a"), Some(&k), Some(&k), true)])).unwrap();
            compacted |= o.compacted;
        }
        assert!(compacted, "MAX_SEGMENTS+1 one-row batches must trigger compaction");
        let d = s.read();
        assert!(d.segment_count() <= MAX_SEGMENTS);
        assert_eq!(d.len(), MAX_SEGMENTS + 1);
        // All keys still probe to the right values
        for i in 0..=MAX_SEGMENTS {
            let k = format!("k{}", i);
            assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some(&k)]).unwrap()), Some(k.as_str()));
        }
    }

    #[test]
    fn tiered_compaction_keeps_large_segments() {
        let s = store();
        // Write one large segment (>= SMALL_SEGMENT_ROWS rows, distinct keys)
        let large_keys: Vec<String> = (0..SMALL_SEGMENT_ROWS).map(|i| format!("k{}", i)).collect();
        let large_batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(vec![Some("large"); SMALL_SEGMENT_ROWS])),
                Arc::new(StringArray::from(large_keys.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>())),
                Arc::new(StringArray::from(vec![Some("val"); SMALL_SEGMENT_ROWS])),
                Arc::new(BooleanArray::from(vec![true; SMALL_SEGMENT_ROWS])),
            ],
        )
        .unwrap();
        let col_before = large_batch.column(2).clone();
        s.upsert(large_batch).unwrap();

        // Write MAX_SEGMENTS one-row segments with distinct keys
        for i in 0..MAX_SEGMENTS {
            let k = format!("small{}", i);
            s.upsert_tracked(batch(&[(Some("small"), Some(&k), Some("smallval"), true)])).unwrap();
        }

        // After compaction, the large segment's column should still be Arc::ptr_eq
        let d = s.read();
        assert!(d.segment_count() <= MAX_SEGMENTS);
        let col_after = d.column_values(2);
        let found_original = col_after.iter().any(|c| Arc::ptr_eq(&col_before, c));
        assert!(found_original, "large segment's buffer should be preserved");

        // All keys probe correctly
        for i in 0..SMALL_SEGMENT_ROWS {
            let k = format!("k{}", i);
            assert_eq!(d.str_at(2, d.probe(&[Some("large"), Some(&k)]).unwrap()), Some("val"));
        }
        for i in 0..MAX_SEGMENTS {
            let k = format!("small{}", i);
            assert_eq!(d.str_at(2, d.probe(&[Some("small"), Some(&k)]).unwrap()), Some("smallval"));
        }
    }

    #[test]
    fn tiered_compaction_drops_fully_dead_large_segments() {
        let s = store();

        // Create first large segment with 1024 rows
        let keys1: Vec<String> = (0..SMALL_SEGMENT_ROWS).map(|i| format!("k{}", i)).collect();
        let batch1 = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(vec![Some("a"); SMALL_SEGMENT_ROWS])),
                Arc::new(StringArray::from(keys1.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>())),
                Arc::new(StringArray::from(vec![Some("old"); SMALL_SEGMENT_ROWS])),
                Arc::new(BooleanArray::from(vec![true; SMALL_SEGMENT_ROWS])),
            ],
        )
        .unwrap();
        let col1 = batch1.column(2).clone();
        s.upsert(batch1).unwrap();

        // Create second large segment that overwrites all keys from first segment
        let keys2: Vec<String> = (0..SMALL_SEGMENT_ROWS).map(|i| format!("k{}", i)).collect();
        let batch2 = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(vec![Some("a"); SMALL_SEGMENT_ROWS])),
                Arc::new(StringArray::from(keys2.iter().map(|s| Some(s.as_str())).collect::<Vec<_>>())),
                Arc::new(StringArray::from(vec![Some("new"); SMALL_SEGMENT_ROWS])),
                Arc::new(BooleanArray::from(vec![true; SMALL_SEGMENT_ROWS])),
            ],
        )
        .unwrap();
        s.upsert(batch2).unwrap();

        // Add 66 small one-row segments with distinct keys to exceed MAX_SEGMENTS
        // Total segments = 2 large + 66 small = 68 > 64
        // Total rows = 1024 + 1024 + 66 = 2114
        // Live rows = 1024 (second large) + 66 (small) = 1090
        // live * 2 = 2180 >= 2114, so NOT dead-heavy
        let mut compacted = false;
        for i in 0..66 {
            let k = format!("small{}", i);
            let o = s.upsert_tracked(batch(&[(Some("b"), Some(&k), Some("smallval"), true)])).unwrap();
            compacted |= o.compacted;
        }

        assert!(compacted, "should compact when exceeding MAX_SEGMENTS");
        let d = s.read();
        assert!(d.segment_count() <= MAX_SEGMENTS);

        // Verify the first large segment was dropped (no ptr_eq to col1)
        let cols = d.column_values(2);
        let has_old_segment = cols.iter().any(|c| Arc::ptr_eq(&col1, c));
        assert!(!has_old_segment, "fully-dead large segment should be dropped");

        // All live keys probe correctly
        assert_eq!(d.len(), SMALL_SEGMENT_ROWS + 66);
        for i in 0..SMALL_SEGMENT_ROWS {
            let k = format!("k{}", i);
            assert_eq!(d.str_at(2, d.probe(&[Some("a"), Some(&k)]).unwrap()), Some("new"));
        }
        for i in 0..66 {
            let k = format!("small{}", i);
            assert_eq!(d.str_at(2, d.probe(&[Some("b"), Some(&k)]).unwrap()), Some("smallval"));
        }
    }

    #[test]
    fn tracked_writes_keep_version_external_writes_bump_it() {
        let s = store();
        let v0 = s.read().version();
        s.upsert_tracked(batch(&[(Some("a"), Some("1"), None, true)])).unwrap();
        assert_eq!(s.read().version(), v0);
        s.upsert(batch(&[(Some("a"), Some("2"), None, true)])).unwrap();
        assert!(s.read().version() > v0);
    }

    #[test]
    fn appended_batch_is_kept_without_copying() {
        let s = store();
        let b = batch(&[(Some("a"), Some("1"), Some("x"), true)]);
        let col = b.column(2).clone();
        s.upsert(b).unwrap();
        let d = s.read();
        assert!(Arc::ptr_eq(&col, d.column_values(2)[0]), "segment must reuse the batch's buffers");
    }

    #[test]
    fn rejects_wrong_schema_and_non_utf8_keys() {
        let bad_key = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        assert!(ArrowStore::new(bad_key, 1).unwrap_err().to_string().contains("must be Utf8"));
        let s = store();
        let other = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k1", DataType::Utf8, true)])),
            vec![Arc::new(StringArray::from(vec!["a"]))],
        )
        .unwrap();
        assert!(s.upsert(other).unwrap_err().to_string().contains("schema"));
    }

    #[test]
    fn to_batch_of_empty_store_has_the_schema() {
        let out = store().read().to_batch().unwrap();
        assert_eq!(out.num_rows(), 0);
        assert_eq!(out.schema(), schema());
    }
}
