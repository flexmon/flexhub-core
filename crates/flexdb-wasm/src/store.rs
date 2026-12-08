//! FlexStore: the page's single copy of decoded flex data.
//!
//! Datasets (base + time shards) live here once; SQL tables, renderers and panels
//! all read from them. Shards that nobody retains are evicted least-recently-used
//! when decoded bytes exceed the budget.
//!
//! Arrow datasets (query results, e.g. fetched from FlexDB — see `arrow_table`)
//! share the budget: each is one unit for holds and eviction.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use anyhow::{anyhow, Result};
use serde_json::{json, Value};

use crate::arrow_table::{decode_ipc, ArrowSet};
use crate::flex_table::Dataset;

/// Decoded data on wasm32 (3.25 GiB). The rest of the 4 GiB address space is query
/// working memory (`DEFAULT_QUERY_MEMORY_BYTES`) and the runtime itself.
pub const DEFAULT_BUDGET_BYTES: usize = 13 << 28;

pub struct Evicted {
    pub dataset: String,
    /// The shard's first epoch; None for a whole Arrow dataset.
    pub first_epoch: Option<u64>,
    pub bytes: usize,
}

pub struct FlexStore {
    datasets: HashMap<String, Arc<RwLock<Dataset>>>,
    arrow: HashMap<String, Arc<RwLock<ArrowSet>>>,
    budget: usize,
    /// Logical clock for least-recently-used ordering; shared with the SQL tables.
    pub clock: Arc<AtomicU64>,
    high_water: usize,
    evictions: u64,
    /// Bytes reserved for shards being decoded elsewhere (decode workers) but not yet adopted.
    pending: usize,
}

impl Default for FlexStore {
    fn default() -> Self {
        Self::new(DEFAULT_BUDGET_BYTES)
    }
}

impl FlexStore {
    pub fn new(budget: usize) -> Self {
        Self {
            datasets: HashMap::new(),
            arrow: HashMap::new(),
            budget,
            clock: Arc::new(AtomicU64::new(0)),
            high_water: 0,
            evictions: 0,
            pending: 0,
        }
    }

    pub fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn set_budget(&mut self, bytes: usize) -> Vec<Evicted> {
        self.budget = bytes;
        self.enforce_budget(None)
    }

    pub fn budget(&self) -> usize {
        self.budget
    }

    /// Open (or replace) a dataset from its manifest and base file.
    pub fn open(&mut self, name: &str, manifest_json: &str, base: &[u8]) -> Result<Arc<RwLock<Dataset>>> {
        if self.arrow.contains_key(name) {
            return Err(anyhow!("{name} is an Arrow dataset; close it first"));
        }
        let ds = Arc::new(RwLock::new(Dataset::new(manifest_json, base)?));
        self.datasets.insert(name.to_string(), ds.clone());
        self.note_usage();
        Ok(ds)
    }

    /// Close a dataset of either kind, freeing its memory.
    pub fn close(&mut self, name: &str) -> bool {
        if let Some(set) = self.arrow.remove(name) {
            set.write().unwrap().drop_data();
            return true;
        }
        self.datasets.remove(name).is_some()
    }

    /// Store `set` as Arrow dataset `name`, replacing an existing one (whose data is
    /// freed). Evicts to make room; refuses if the budget can't hold it, leaving any
    /// existing set and the cache untouched. A name used by a flex dataset is
    /// refused: that data may be shared with other consumers.
    pub fn open_arrow(&mut self, name: &str, set: ArrowSet, retain: bool) -> Result<Arc<RwLock<ArrowSet>>> {
        if self.datasets.contains_key(name) {
            return Err(anyhow!("{name} is a flex dataset; an Arrow dataset can't replace it"));
        }
        // Take the old set out so its bytes count as free room, but keep its data
        // until the new one is accepted: a refused replace puts it back intact.
        let old = self.arrow.remove(name);
        let bytes = set.bytes();
        if !self.make_room(bytes) {
            if let Some(old) = old {
                self.arrow.insert(name.to_string(), old);
            }
            return Err(anyhow!("FlexStore budget exhausted: cannot hold {} MB for {name}", bytes >> 20));
        }
        if let Some(old) = old {
            old.write().unwrap().drop_data();
        }
        let set = Arc::new(RwLock::new(set));
        {
            let mut s = set.write().unwrap();
            s.retain = u32::from(retain);
            s.last_used.store(self.tick(), Ordering::Relaxed);
        }
        self.arrow.insert(name.to_string(), set.clone());
        self.note_usage();
        Ok(set)
    }

    pub fn get_arrow(&self, name: &str) -> Result<Arc<RwLock<ArrowSet>>> {
        self.arrow.get(name).cloned().ok_or_else(|| anyhow!("no Arrow dataset {name}"))
    }

    /// Append an IPC payload to Arrow dataset `name`, making room first. Returns rows
    /// added. A payload that fails to decode, has other columns or can't fit evicts
    /// nothing. The payload is already in memory, so decoding it before making room
    /// costs nothing extra (a file-format payload is decoded with a copy).
    pub fn append_arrow(&mut self, name: &str, bytes: Vec<u8>) -> Result<usize> {
        let set = self.get_arrow(name)?;
        // Validate before making room, so a bad payload can't evict anything.
        let (schema, chunk) = decode_ipc(bytes)?;
        set.read().unwrap().check_columns(&schema)?;
        // Protect the set itself from the eviction that makes room for it. Undo with a
        // decrement, not by restoring a saved count: that undoes only this hold and
        // can't overwrite one taken or released while the lock was free.
        set.write().unwrap().retain += 1;
        let fits = self.make_room(chunk.bytes);
        set.write().unwrap().retain -= 1;
        if !fits {
            return Err(anyhow!("FlexStore budget exhausted: cannot append {} MB to {name}", chunk.bytes >> 20));
        }
        let rows = set.write().unwrap().push(chunk);
        set.read().unwrap().last_used.store(self.tick(), Ordering::Relaxed);
        self.note_usage();
        Ok(rows)
    }

    pub fn retain_arrow(&self, name: &str) -> Result<u32> {
        let set = self.get_arrow(name)?;
        let mut set = set.write().unwrap();
        set.retain += 1;
        Ok(set.retain)
    }

    /// Drop one hold on an Arrow dataset; it becomes evictable when none remain.
    pub fn release_arrow(&mut self, name: &str) -> Result<u32> {
        let left = {
            let set = self.get_arrow(name)?;
            let mut set = set.write().unwrap();
            set.retain = set.retain.saturating_sub(1);
            set.retain
        };
        self.enforce_budget(None);
        Ok(left)
    }

    pub fn get(&self, name: &str) -> Result<Arc<RwLock<Dataset>>> {
        self.datasets.get(name).cloned().ok_or_else(|| anyhow!("no dataset {name}"))
    }

    pub fn total_bytes(&self) -> usize {
        let flex: usize = self.datasets.values().map(|d| d.read().unwrap().data_bytes()).sum();
        flex + self.arrow.values().map(|a| a.read().unwrap().bytes()).sum::<usize>()
    }

    /// Mark the shard at `first_epoch` as most recently used.
    pub fn touch(&self, name: &str, first_epoch: u64) {
        if let Some(ds) = self.datasets.get(name) {
            if let Some(shard) = ds.read().unwrap().shards.get(&first_epoch) {
                shard.last_used.store(self.tick(), Ordering::Relaxed);
            }
        }
    }

    pub fn retain(&self, name: &str, first_epoch: u64) -> Result<u32> {
        let ds = self.get(name)?;
        let mut ds = ds.write().unwrap();
        let shard = ds.shards.get_mut(&first_epoch).ok_or_else(|| anyhow!("{name}: no resident shard at epoch {first_epoch}"))?;
        shard.retain += 1;
        Ok(shard.retain)
    }

    /// Drop one hold on a shard; it becomes evictable when no holds remain.
    pub fn release(&mut self, name: &str, first_epoch: u64) -> Result<u32> {
        let left = {
            let ds = self.get(name)?;
            let mut ds = ds.write().unwrap();
            let shard = ds.shards.get_mut(&first_epoch).ok_or_else(|| anyhow!("{name}: no resident shard at epoch {first_epoch}"))?;
            shard.retain = shard.retain.saturating_sub(1);
            shard.retain
        };
        self.enforce_budget(None);
        Ok(left)
    }

    /// Record a new shard's arrival: update LRU, then evict to the budget (never
    /// evicting the shard just added).
    pub fn after_load(&mut self, name: &str, first_epoch: u64) -> Vec<Evicted> {
        self.touch(name, first_epoch);
        let evicted = self.enforce_budget(Some((name, first_epoch)));
        self.note_usage();
        evicted
    }

    /// Make room for `incoming` more bytes by evicting unretained shards. Returns
    /// whether they now fit the budget; evicts nothing if it can't make enough room.
    /// Call before allocating: running out of wasm memory aborts the module, so the
    /// store must refuse rather than overcommit.
    pub fn make_room(&mut self, incoming: usize) -> bool {
        // Check feasibility first: evicting and then refusing would discard cached
        // data for nothing. Same checked sums as `fits` (usize is 32 bits on wasm32).
        let floor = self.total_bytes().saturating_sub(self.reclaimable());
        let ok = floor.checked_add(self.pending).and_then(|t| t.checked_add(incoming)).is_some_and(|t| t <= self.budget);
        if ok {
            self.evict_until(self.budget.saturating_sub(incoming).saturating_sub(self.pending), None);
        }
        ok && self.fits(incoming)
    }

    /// Whether `incoming` more bytes fit the budget without evicting anything.
    pub fn fits(&self, incoming: usize) -> bool {
        // usize is 32 bits on wasm32: near a 3+ GiB budget a plain sum can wrap.
        self.total_bytes().checked_add(self.pending).and_then(|t| t.checked_add(incoming)).is_some_and(|t| t <= self.budget)
    }

    /// Reserve room for a shard about to be decoded elsewhere, evicting if needed.
    /// Decoding allocates before the store sees the data, so concurrent decodes must
    /// be counted up front or together they could exhaust wasm memory.
    pub fn begin_ingest(&mut self, bytes: usize) -> bool {
        if !self.make_room(bytes) {
            return false;
        }
        self.pending += bytes;
        true
    }

    /// Release a reservation from `begin_ingest` (the shard was adopted, or failed).
    pub fn end_ingest(&mut self, bytes: usize) {
        self.pending = self.pending.saturating_sub(bytes);
    }

    /// Evict unretained shards, least recently used first, until within budget.
    pub fn enforce_budget(&mut self, protect: Option<(&str, u64)>) -> Vec<Evicted> {
        self.evict_until(self.budget, protect)
    }

    fn evict_until(&mut self, limit: usize, protect: Option<(&str, u64)>) -> Vec<Evicted> {
        let mut total = self.total_bytes();
        let mut evicted = Vec::new();
        if total <= limit {
            return evicted;
        }
        let mut candidates = self.candidates(protect);
        candidates.sort_by_key(|c| c.0);
        for (_, name, key, bytes) in candidates {
            if total <= limit {
                break;
            }
            match key {
                Some(key) => {
                    self.datasets[&name].write().unwrap().shards.remove(&key);
                }
                None => {
                    if let Some(set) = self.arrow.remove(&name) {
                        set.write().unwrap().drop_data();
                    }
                }
            }
            total -= bytes;
            self.evictions += 1;
            evicted.push(Evicted { dataset: name, first_epoch: key, bytes });
        }
        evicted
    }

    /// Bytes that eviction could free: every unretained shard and Arrow dataset.
    fn reclaimable(&self) -> usize {
        self.candidates(None).iter().map(|c| c.3).sum()
    }

    /// Evictable units as (last used, dataset, shard key — None for a whole Arrow dataset, bytes).
    fn candidates(&self, protect: Option<(&str, u64)>) -> Vec<(u64, String, Option<u64>, usize)> {
        let mut candidates = Vec::new();
        for (name, ds) in &self.datasets {
            for (&key, shard) in &ds.read().unwrap().shards {
                if shard.retain == 0 && protect != Some((name.as_str(), key)) {
                    candidates.push((shard.last_used.load(Ordering::Relaxed), name.clone(), Some(key), shard.bytes()));
                }
            }
        }
        for (name, set) in &self.arrow {
            let set = set.read().unwrap();
            if set.retain == 0 {
                candidates.push((set.last_used.load(Ordering::Relaxed), name.clone(), None, set.bytes()));
            }
        }
        candidates
    }

    fn note_usage(&mut self) {
        self.high_water = self.high_water.max(self.total_bytes());
    }

    pub fn stats(&self) -> Value {
        let mut datasets: serde_json::Map<String, Value> = self
            .datasets
            .iter()
            .map(|(name, ds)| {
                let ds = ds.read().unwrap();
                let shards: Vec<Value> = ds
                    .shards
                    .iter()
                    .map(|(&k, s)| json!({ "firstEpoch": k, "epochs": s.epoch_count, "bytes": s.bytes(), "retain": s.retain }))
                    .collect();
                (name.clone(), json!({
                    "kind": "flex",
                    "bytes": ds.data_bytes(),
                    "epochs": ds.epoch_count(),
                    "rows": ds.rows(),
                    "shards": shards,
                }))
            })
            .collect();
        for (name, set) in &self.arrow {
            let set = set.read().unwrap();
            datasets.insert(name.clone(), json!({
                "kind": "arrow",
                "bytes": set.bytes(),
                "rows": set.rows(),
                "chunks": set.chunks.len(),
                "retain": set.retain,
            }));
        }
        json!({
            "bytes": self.total_bytes(),
            "budget": self.budget,
            "highWater": self.high_water,
            "evictions": self.evictions,
            "pending": self.pending,
            "datasets": datasets,
        })
    }
}
