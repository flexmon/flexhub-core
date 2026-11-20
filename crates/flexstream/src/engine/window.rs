//! Window management for Level 2 streaming aggregation.
//!
//! Supports tumbling and hop (sliding) windows with event-time semantics.
//! Windows are assigned using pure arithmetic (zero allocation), and the
//! `WindowStore` manages open windows with watermark-based flushing.

use std::collections::BTreeMap;

/// Key identifying a unique window interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WindowKey {
    /// Window start epoch (seconds).
    pub start: i64,
    /// Window end epoch (seconds).
    pub end: i64,
}

impl WindowKey {
    pub fn new(start: i64, end: i64) -> Self {
        Self { start, end }
    }

    /// Duration of this window in seconds.
    pub fn duration_secs(&self) -> i64 {
        self.end - self.start
    }
}

impl std::fmt::Display for WindowKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}, {})", self.start, self.end)
    }
}

// ─── Window Assigner ───

/// Assigns event timestamps to window(s).
///
/// - **Tumbling**: each event belongs to exactly one window (size == slide).
/// - **Hop**: each event may belong to `ceil(size / slide)` overlapping windows.
#[derive(Debug, Clone)]
pub struct WindowAssigner {
    /// Window size in seconds.
    pub size_secs: i64,
    /// Slide interval in seconds (equals size for tumbling).
    pub slide_secs: i64,
}

impl WindowAssigner {
    /// Create a tumbling window assigner.
    pub fn tumbling(size_secs: u64) -> Self {
        let s = size_secs as i64;
        Self { size_secs: s, slide_secs: s }
    }

    /// Create a hop (sliding) window assigner.
    pub fn hop(size_secs: u64, slide_secs: u64) -> Self {
        Self {
            size_secs: size_secs as i64,
            slide_secs: slide_secs as i64,
        }
    }

    /// Is this a tumbling window (size == slide)?
    pub fn is_tumbling(&self) -> bool {
        self.size_secs == self.slide_secs
    }

    /// Assign an event timestamp to its window(s).
    ///
    /// For tumbling windows, returns exactly one window.
    /// For hop windows, returns all windows that contain this timestamp.
    pub fn assign(&self, event_ts: i64) -> Vec<WindowKey> {
        if self.is_tumbling() {
            // Tumbling: floor-align to window boundary
            let start = event_ts - (event_ts.rem_euclid(self.size_secs));
            vec![WindowKey::new(start, start + self.size_secs)]
        } else {
            // Hop: event belongs to ceil(size / slide) windows
            let mut windows = Vec::with_capacity((self.size_secs / self.slide_secs + 1) as usize);
            // Find the earliest window start that could contain this event
            let last_start = event_ts - (event_ts.rem_euclid(self.slide_secs));
            let mut start = last_start - self.size_secs + self.slide_secs;
            while start <= last_start {
                let end = start + self.size_secs;
                if event_ts >= start && event_ts < end {
                    windows.push(WindowKey::new(start, end));
                }
                start += self.slide_secs;
            }
            windows
        }
    }

    /// Assign a tumbling event to exactly one window (optimized — no allocation).
    #[inline]
    pub fn assign_tumbling(&self, event_ts: i64) -> WindowKey {
        let start = event_ts - (event_ts.rem_euclid(self.size_secs));
        WindowKey::new(start, start + self.size_secs)
    }

    /// Assign a hop event to its windows via callback (optimized — no heap allocation).
    ///
    /// For a hop window with `size=60s, slide=15s`, each event belongs to
    /// `ceil(60/15) = 4` windows. This method calls `emit` for each window
    /// without allocating a Vec — critical on the hot path at 131K+ rows/sec.
    #[inline]
    pub fn assign_hop<F: FnMut(WindowKey)>(&self, event_ts: i64, mut emit: F) {
        let last_start = event_ts - (event_ts.rem_euclid(self.slide_secs));
        let mut start = last_start - self.size_secs + self.slide_secs;
        while start <= last_start {
            let end = start + self.size_secs;
            if event_ts >= start && event_ts < end {
                emit(WindowKey::new(start, end));
            }
            start += self.slide_secs;
        }
    }
}

// ─── Memory Estimation ───

/// Trait for values that can estimate their heap memory usage.
pub trait MemoryEstimate {
    /// Estimated heap bytes consumed by this value.
    fn estimated_memory_bytes(&self) -> usize;
}

// ─── Window Store ───

/// Tracks open windows and determines when they should be flushed.
///
/// Uses a `BTreeMap` for ordered iteration (flush oldest windows first).
/// The value `V` is typically `Vec<GroupAccumulator>` or a HashMap of group accumulators.
pub struct WindowStore<V> {
    /// Open windows ordered by start time.
    windows: BTreeMap<WindowKey, V>,
    /// Current watermark — the highest observed event time minus tolerance.
    watermark: i64,
    /// Watermark tolerance (late arrival grace period) in seconds.
    tolerance: i64,
    /// Maximum open windows before force-flushing the oldest.
    max_open: usize,
}

impl<V> WindowStore<V> {
    /// Create a new window store.
    pub fn new(tolerance_secs: i64, max_open: usize) -> Self {
        Self {
            windows: BTreeMap::new(),
            watermark: 0,
            tolerance: tolerance_secs,
            max_open,
        }
    }

    /// Get or insert a window's value.
    pub fn get_or_insert_with<F: FnOnce() -> V>(&mut self, key: WindowKey, init: F) -> &mut V {
        self.windows.entry(key).or_insert_with(init)
    }

    /// Advance the watermark based on observed event time.
    /// Returns true if the watermark actually advanced.
    pub fn advance_watermark(&mut self, event_ts: i64) -> bool {
        let new_wm = event_ts - self.tolerance;
        if new_wm > self.watermark {
            self.watermark = new_wm;
            true
        } else {
            false
        }
    }

    /// Current watermark value.
    pub fn watermark(&self) -> i64 {
        self.watermark
    }

    /// Collect all windows that should be flushed (watermark >= window end).
    ///
    /// Returns windows in chronological order. Each flushed window is removed
    /// from the store.
    pub fn flush_closed(&mut self) -> Vec<(WindowKey, V)> {
        let mut flushed = Vec::new();
        // BTreeMap is ordered — drain from oldest until we hit an open window
        while let Some(entry) = self.windows.first_entry() {
            if entry.key().end <= self.watermark {
                let (key, value) = entry.remove_entry();
                flushed.push((key, value));
            } else {
                break;
            }
        }
        flushed
    }

    /// Force-flush the oldest windows if we exceed max_open.
    /// Returns any force-flushed windows.
    pub fn flush_excess(&mut self) -> Vec<(WindowKey, V)> {
        let mut flushed = Vec::new();
        while self.windows.len() > self.max_open {
            if let Some(entry) = self.windows.first_entry() {
                let (key, value) = entry.remove_entry();
                flushed.push((key, value));
            }
        }
        flushed
    }

    /// Number of currently open windows.
    pub fn open_count(&self) -> usize {
        self.windows.len()
    }

    /// Check if a specific window is still open.
    pub fn contains(&self, key: &WindowKey) -> bool {
        self.windows.contains_key(key)
    }

    /// Is this event late? (event_ts < watermark - tolerance is impossible since
    /// watermark = max_event_ts - tolerance, so we check: event's window already flushed)
    pub fn is_late(&self, window: &WindowKey) -> bool {
        window.end <= self.watermark && !self.windows.contains_key(window)
    }
}

impl<V: MemoryEstimate> WindowStore<V> {
    /// Total estimated memory across all open windows (bytes).
    /// Used by the backpressure system to decide when to pause the consumer.
    pub fn total_memory_bytes(&self) -> usize {
        self.windows.values().map(|v| v.estimated_memory_bytes()).sum()
    }
}

// ─── Shared (Concurrent) Window Store ───

use crate::engine::aggregator::{GroupAccumulator, GroupKey, SharedWindowAggState};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Instant, Duration};

// ─── Per-Key Watermark ───

/// Watermark state for one lane of a key.
struct LaneWmState {
    /// Lane value ("" = default lane).
    lane: String,
    /// Highest watermark seen for the lane (epoch seconds).
    wm: i64,
    /// Watermark that has held for at least `ready_delay` (what counts now).
    settled: i64,
    /// When `wm` last increased.
    raised_at: Instant,
}

impl LaneWmState {
    fn ready(&self, now: Instant, delay: Duration) -> i64 {
        if now.duration_since(self.raised_at) >= delay { self.wm } else { self.settled }
    }
}

/// Tracks, per key, how far that key's rows are complete.
///
/// A key's watermark `W` means: every row for this key with a window timestamp
/// before `W` has arrived. Once `W >= window.end` (and has held for
/// `ready_delay`), the key's groups in that window are final and can be
/// emitted without waiting for the global watermark.
///
/// A key can be split into lanes (separate input streams that each stamp
/// their own timestamp). Each lane keeps its own watermark; the key's
/// watermark is the slowest lane's. A lane quiet for `lane_idle` is dropped
/// so it stops holding the key back.
pub struct KeyWatermarkTracker {
    /// Positions of the key columns inside the group-by key.
    key_positions: Vec<usize>,
    ready_delay: Duration,
    idle_evict: Duration,
    lane_idle: Duration,
    /// Few lanes per key, so a Vec beats a map.
    keys: dashmap::DashMap<String, Vec<LaneWmState>>,
}

impl KeyWatermarkTracker {
    pub fn new(key_positions: Vec<usize>, ready_delay_secs: u64, idle_evict_secs: u64) -> Self {
        Self {
            key_positions,
            ready_delay: Duration::from_secs(ready_delay_secs),
            idle_evict: Duration::from_secs(idle_evict_secs),
            lane_idle: Duration::from_secs(idle_evict_secs),
            keys: dashmap::DashMap::new(),
        }
    }

    /// How long a quiet lane keeps holding its key back.
    pub fn with_lane_idle(mut self, lane_idle_secs: u64) -> Self {
        self.lane_idle = Duration::from_secs(lane_idle_secs);
        self
    }

    /// Raise a key lane's watermark (monotonic). `key` uses the same segment
    /// format as `GroupKey` compact strings, joined by `\x00`; `lane` is ""
    /// when the key has no lanes.
    pub fn update(&self, key: &str, lane: &str, wm: i64) {
        let now = Instant::now();
        let delay = self.ready_delay;
        let fresh = |lane: &str| LaneWmState { lane: lane.to_string(), wm, settled: i64::MIN, raised_at: now };
        if let Some(mut lanes) = self.keys.get_mut(key) {
            match lanes.iter_mut().find(|l| l.lane == lane) {
                Some(st) => {
                    if wm > st.wm {
                        // The old value counts once it has held for ready_delay.
                        if now.duration_since(st.raised_at) >= delay {
                            st.settled = st.wm;
                        }
                        st.wm = wm;
                        st.raised_at = now;
                    }
                }
                // New lane: nothing settled yet, so it holds the key back.
                None => lanes.push(fresh(lane)),
            }
            return;
        }
        // First sighting: nothing settled yet.
        self.keys.insert(key.to_string(), vec![fresh(lane)]);
    }

    /// The watermark that counts right now for a key (its slowest lane), if known.
    pub fn ready_watermark(&self, key: &str, now: Instant) -> Option<i64> {
        self.keys.get(key).and_then(|lanes| {
            lanes.iter().map(|l| l.ready(now, self.ready_delay)).min()
        })
    }

    /// Extract the watermark key from a group key's compact string.
    pub fn key_of(&self, group: &GroupKey) -> String {
        let segs: Vec<&str> = group.compact_str().split('\x00').collect();
        let mut out = String::with_capacity(64);
        for (i, &pos) in self.key_positions.iter().enumerate() {
            if i > 0 { out.push('\x00'); }
            out.push_str(segs.get(pos).copied().unwrap_or(""));
        }
        out
    }

    /// Drop lanes quiet for `lane_idle` (always keeping a key's freshest lane)
    /// and forget keys that have not advanced for `idle_evict`.
    pub fn evict_idle(&self) {
        let now = Instant::now();
        let (ttl, lane_ttl) = (self.idle_evict, self.lane_idle);
        self.keys.retain(|_, lanes| {
            let Some(newest) = lanes.iter().map(|l| l.raised_at).max() else { return false };
            if now.duration_since(newest) >= ttl { return false; }
            if lanes.len() > 1 {
                lanes.retain(|l| l.raised_at == newest || now.duration_since(l.raised_at) < lane_ttl);
            }
            true
        });
    }

    /// Number of keys tracked.
    pub fn len(&self) -> usize {
        self.keys.len()
    }
}

/// Tracks the watermark and the last time it was updated for a single partition.
pub struct PartitionWatermarkState {
    pub watermark: i64,
    pub updated_at: Instant,
}

/// Thread-safe window store for shared-state aggregation.
///
/// All partition tasks accumulate into the same store concurrently.
/// A single flusher task reads closed windows and materializes output.
///
/// ## Per-Partition Watermark
/// Each partition tracks its own watermark. The global watermark used for
/// window closure is the **minimum** across all partitions. This ensures
/// a window is only closed when ALL partitions have advanced past it —
/// critical for correctness during catch-up when partitions consume at
/// different rates.
pub struct SharedWindowStore {
    /// Open windows — DashMap for concurrent get-or-insert.
    windows: dashmap::DashMap<WindowKey, Arc<SharedWindowAggState>>,
    /// Per-partition watermarks state (watermark + last updated time).
    partition_watermarks: dashmap::DashMap<usize, PartitionWatermarkState>,
    /// Watermark tolerance (late arrival grace period) in seconds.
    tolerance: i64,
    /// Maximum open windows before force-flushing oldest.
    max_open: usize,
    /// Duration after which a partition receiving no events is considered idle 
    /// and excluded from the global watermark calculation.
    idle_timeout: Duration,
    /// The last computed global watermark. Used as a fallback if all partitions become idle.
    last_global_watermark: AtomicI64,
    /// Number of aggregation columns (needed for creating new WindowAggState).
    n_aggs: usize,
    /// Windows that have been flushed — prevents re-creation from late data.
    flushed_windows: dashmap::DashSet<WindowKey>,
    /// Debug: count of records dropped due to flushed_windows check.
    pub flushed_drops: std::sync::atomic::AtomicU64,
    /// Debug: count of records successfully assigned to windows.
    pub window_hits: std::sync::atomic::AtomicU64,
    /// Optional per-key watermark for early per-group emission.
    key_watermarks: Option<KeyWatermarkTracker>,
    /// Late drops (group already emitted early) from windows already closed.
    closed_key_late_drops: std::sync::atomic::AtomicU64,
    /// Held by the flush ticker for each tick that may emit rows.
    flush_gate: tokio::sync::Mutex<()>,
    /// Set on SIGTERM before the window snapshot; the ticker stops emitting.
    flushing_stopped: std::sync::atomic::AtomicBool,
}

impl SharedWindowStore {
    /// Create a new shared window store.
    pub fn new(tolerance_secs: i64, max_open: usize, n_aggs: usize, idle_timeout_secs: u64) -> Self {
        Self {
            windows: dashmap::DashMap::new(),
            partition_watermarks: dashmap::DashMap::new(),
            tolerance: tolerance_secs,
            max_open,
            idle_timeout: Duration::from_secs(idle_timeout_secs),
            last_global_watermark: AtomicI64::new(0),
            n_aggs,
            flushed_windows: dashmap::DashSet::new(),
            flushed_drops: std::sync::atomic::AtomicU64::new(0),
            window_hits: std::sync::atomic::AtomicU64::new(0),
            key_watermarks: None,
            closed_key_late_drops: std::sync::atomic::AtomicU64::new(0),
            flush_gate: tokio::sync::Mutex::new(()),
            flushing_stopped: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Permission for one flush tick. `None` once `stop_flushing` has run.
    /// Hold the guard for the whole tick so `stop_flushing` can wait it out.
    pub async fn flush_permit(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        let guard = self.flush_gate.lock().await;
        if self.flushing_stopped.load(std::sync::atomic::Ordering::Acquire) {
            None
        } else {
            Some(guard)
        }
    }

    /// Stop the flush ticker for good and wait for any tick in progress to finish.
    /// Call before `snapshot_windows` on SIGTERM: a window flushed after the
    /// snapshot would reach the sinks AND the checkpoint, and the next pod
    /// would send it again (CPENG-1210).
    pub async fn stop_flushing(&self) {
        self.flushing_stopped.store(true, std::sync::atomic::Ordering::Release);
        drop(self.flush_gate.lock().await);
    }

    /// Enable per-key closing.
    pub fn with_key_watermarks(mut self, tracker: KeyWatermarkTracker) -> Self {
        self.key_watermarks = Some(tracker);
        self
    }

    /// The per-key watermark tracker, if per-key closing is enabled.
    pub fn key_watermarks(&self) -> Option<&KeyWatermarkTracker> {
        self.key_watermarks.as_ref()
    }

    /// Remove and return every group whose key watermark has reached its
    /// window's end, across all open windows (oldest window first). The
    /// windows stay open; the global rule closes whatever is left.
    pub fn take_ready_groups(&self) -> Vec<(WindowKey, HashMap<GroupKey, GroupAccumulator>)> {
        let Some(tracker) = self.key_watermarks.as_ref() else { return Vec::new() };
        let now = Instant::now();
        let mut open: Vec<(WindowKey, Arc<SharedWindowAggState>)> = self.windows.iter()
            .map(|e| (*e.key(), Arc::clone(e.value())))
            .collect();
        open.sort_by_key(|(k, _)| *k);

        // Each key's ready watermark is looked up once per call.
        let mut ready_cache: HashMap<String, Option<i64>> = HashMap::new();
        let mut out = Vec::new();
        for (wk, state) in open {
            let ready_keys: Vec<GroupKey> = state.groups.iter()
                .filter(|g| {
                    let k = tracker.key_of(g.key());
                    let ready = *ready_cache.entry(k)
                        .or_insert_with_key(|k| tracker.ready_watermark(k, now));
                    matches!(ready, Some(w) if w >= wk.end)
                })
                .map(|g| g.key().clone())
                .collect();
            if ready_keys.is_empty() { continue; }
            let taken = state.take_groups(&ready_keys);
            if !taken.is_empty() {
                out.push((wk, taken));
            }
        }
        out
    }

    /// Total rows dropped because their group was already emitted early.
    pub fn key_late_drops(&self) -> u64 {
        let open: u64 = self.windows.iter()
            .map(|e| e.value().late_drops.load(Ordering::Relaxed))
            .sum();
        open + self.closed_key_late_drops.load(Ordering::Relaxed)
    }

    fn note_closed(&self, state: &SharedWindowAggState) {
        self.closed_key_late_drops.fetch_add(state.late_drops.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    /// Get or create a window's aggregation state (thread-safe).
    /// Returns None if the window was already flushed (late data rejection).
    pub fn get_or_create_window(&self, key: WindowKey) -> Option<Arc<SharedWindowAggState>> {
        if self.flushed_windows.contains(&key) {
            self.flushed_drops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return None;
        }
        self.window_hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let n = self.n_aggs;
        Some(self.windows
            .entry(key)
            .or_insert_with(|| Arc::new(SharedWindowAggState::new(n)))
            .clone())
    }

    /// Advance watermark for a specific partition (lock-free per-partition).
    /// The global watermark is the minimum across all partitions.
    #[inline]
    pub fn advance_watermark(&self, event_ts: i64) {
        // Legacy single-arg — used by aggregator which doesn't pass partition.
        // Uses a sentinel partition=usize::MAX. This is fine for single-partition
        // callers but should be migrated to advance_watermark_for_partition.
        self.advance_watermark_for_partition(usize::MAX, event_ts);
    }

    /// Advance watermark for a specific partition.
    /// Each partition tracks its own watermark independently.
    #[inline]
    pub fn advance_watermark_for_partition(&self, partition: usize, event_ts: i64) {
        let new_wm = event_ts - self.tolerance;
        let now = Instant::now();
        self.partition_watermarks
            .entry(partition)
            .and_modify(|state| { 
                if new_wm > state.watermark { state.watermark = new_wm; }
                state.updated_at = now;
            })
            .or_insert(PartitionWatermarkState { watermark: new_wm, updated_at: now });
    }

    /// Current global watermark — minimum across all ACTIVE partition watermarks.
    /// Partitions that haven't received an event within `idle_timeout` are ignored.
    /// This ensures a window closes even if a single partition stops producing records.
    pub fn watermark(&self) -> i64 {
        if self.partition_watermarks.is_empty() {
            return self.last_global_watermark.load(Ordering::Relaxed);
        }

        let now = Instant::now();
        let mut active_watermarks = Vec::with_capacity(32);

        for entry in self.partition_watermarks.iter() {
            let state = entry.value();
            if now.duration_since(state.updated_at) <= self.idle_timeout {
                active_watermarks.push(state.watermark);
            }
        }

        if active_watermarks.is_empty() {
            // All partitions are idle. Fall back strictly to the last known global watermark.
            // This prevents the watermark from resetting to 0.
            return self.last_global_watermark.load(Ordering::Relaxed);
        }

        let current_global_wm = active_watermarks.into_iter().min().unwrap_or(0);
        
        // Ensure the global watermark never moves backwards
        let last_wm = self.last_global_watermark.load(Ordering::Relaxed);
        let updated_wm = current_global_wm.max(last_wm);
        self.last_global_watermark.store(updated_wm, Ordering::Relaxed);
        
        updated_wm
    }

    /// Collect all windows that should be flushed (min-watermark >= window end).
    /// Returns windows in chronological order. Each flushed window is removed.
    pub fn flush_closed(&self) -> Vec<(WindowKey, Arc<SharedWindowAggState>)> {
        let wm = self.watermark();
        let mut flushed = Vec::new();

        let keys_to_flush: Vec<WindowKey> = self.windows.iter()
            .filter(|entry| entry.key().end <= wm)
            .map(|entry| *entry.key())
            .collect();

        let mut keys_to_flush = keys_to_flush;
        keys_to_flush.sort();

        for key in keys_to_flush {
            if let Some((k, v)) = self.windows.remove(&key) {
                self.flushed_windows.insert(k);
                self.note_closed(&v);
                flushed.push((k, v));
            }
        }

        // Evict very old flushed windows to prevent memory leaks.
        // Keep them around for 1 hour or 5x tolerance to catch late data.
        let evict_threshold = wm - (self.tolerance * 5).max(3600);
        self.flushed_windows.retain(|k| k.end >= evict_threshold);

        flushed
    }

    /// Force-flush the oldest windows if we exceed max_open.
    /// During catch-up, this may produce incomplete windows (some partitions
    /// haven't contributed yet). This is acceptable — once partitions align
    /// near real-time, flush_closed handles everything correctly via min-watermark.
    pub fn flush_excess(&self) -> Vec<(WindowKey, Arc<SharedWindowAggState>)> {
        let mut flushed = Vec::new();

        while self.windows.len() > self.max_open {
            let oldest = self.windows.iter()
                .map(|entry| *entry.key())
                .min();

            if let Some(key) = oldest {
                if let Some((k, v)) = self.windows.remove(&key) {
                    self.flushed_windows.insert(k);
                    self.note_closed(&v);
                    flushed.push((k, v));
                }
            } else {
                break;
            }
        }

        let wm = self.watermark();
        let evict_threshold = wm - (self.tolerance * 5).max(3600);
        self.flushed_windows.retain(|k| k.end >= evict_threshold);

        flushed
    }

    /// Number of currently open windows.
    pub fn open_count(&self) -> usize {
        self.windows.len()
    }

    /// Total estimated memory across all open windows (bytes).
    pub fn total_memory_bytes(&self) -> usize {
        self.windows.iter()
            .map(|entry| entry.value().estimated_memory_bytes())
            .sum()
    }

    /// Oldest window end timestamp across all open windows (0 if none).
    pub fn oldest_window_end(&self) -> i64 {
        self.windows.iter().map(|e| e.key().end).min().unwrap_or(0)
    }

    /// Newest window end timestamp across all open windows (0 if none).
    pub fn newest_window_end(&self) -> i64 {
        self.windows.iter().map(|e| e.key().end).max().unwrap_or(0)
    }

    /// Number of partition watermarks registered.
    pub fn partition_count(&self) -> usize {
        self.partition_watermarks.len()
    }

    /// Diagnostic: returns (partition_id, watermark, is_active) for each partition.
    pub fn partition_watermark_diagnostics(&self) -> Vec<(usize, i64, bool)> {
        let now = Instant::now();
        self.partition_watermarks.iter().map(|entry| {
            let pid = *entry.key();
            let state = entry.value();
            let active = now.duration_since(state.updated_at) <= self.idle_timeout;
            (pid, state.watermark, active)
        }).collect()
    }

    /// Number of flushed window keys tracked (prevents late data re-creation).
    pub fn flushed_windows_count(&self) -> usize {
        self.flushed_windows.len()
    }

    /// Number of records dropped due to late data hitting flushed windows.
    pub fn flushed_drops(&self) -> u64 {
        self.flushed_drops.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Snapshot all open windows WITHOUT draining — for SIGTERM checkpoint.
    /// Returns (WindowKey, Arc<SharedWindowAggState>) pairs for serialization.
    pub fn snapshot_windows(&self) -> Vec<(WindowKey, Arc<SharedWindowAggState>)> {
        self.windows.iter()
            .map(|entry| (*entry.key(), Arc::clone(entry.value())))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_flush_permit_refused_after_stop_flushing() {
        let store = SharedWindowStore::new(0, 10, 1, 60);
        assert!(store.flush_permit().await.is_some());
        store.stop_flushing().await;
        assert!(store.flush_permit().await.is_none());
    }

    #[tokio::test]
    async fn test_stop_flushing_waits_for_tick_in_progress() {
        let store = Arc::new(SharedWindowStore::new(0, 10, 1, 60));
        let tick_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let ticker = {
            let (store, tick_done) = (store.clone(), tick_done.clone());
            tokio::spawn(async move {
                let _guard = store.flush_permit().await.expect("permit before shutdown");
                started_tx.send(()).unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
                tick_done.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };
        started_rx.await.unwrap();
        store.stop_flushing().await;
        assert!(tick_done.load(std::sync::atomic::Ordering::SeqCst),
            "stop_flushing must not return while a flush tick holds the gate");
        ticker.await.unwrap();
    }

    #[test]
    fn test_tumbling_assignment() {
        let assigner = WindowAssigner::tumbling(60);

        // Timestamp at exact boundary
        let wk = assigner.assign_tumbling(1773327600);
        assert_eq!(wk.start, 1773327600);
        assert_eq!(wk.end, 1773327660);

        // Timestamp mid-window
        let wk = assigner.assign_tumbling(1773327630);
        assert_eq!(wk.start, 1773327600);
        assert_eq!(wk.end, 1773327660);

        // Timestamp at next boundary
        let wk = assigner.assign_tumbling(1773327660);
        assert_eq!(wk.start, 1773327660);
        assert_eq!(wk.end, 1773327720);
    }

    #[test]
    fn test_hop_assignment() {
        let assigner = WindowAssigner::hop(60, 30);

        // Timestamp should belong to 2 windows (size=60, slide=30)
        let windows = assigner.assign(1773327640);
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0].start, 1773327600);
        assert_eq!(windows[0].end, 1773327660);
        assert_eq!(windows[1].start, 1773327630);
        assert_eq!(windows[1].end, 1773327690);
    }

    #[test]
    fn test_window_store_flush() {
        let mut store: WindowStore<Vec<i64>> = WindowStore::new(30, 5);

        // Insert records into two windows
        let w1 = WindowKey::new(100, 160);
        let w2 = WindowKey::new(160, 220);

        store.get_or_insert_with(w1, Vec::new).push(1);
        store.get_or_insert_with(w2, Vec::new).push(2);
        assert_eq!(store.open_count(), 2);

        // Advance watermark — w1 should now be closed (end=160 <= wm=190)
        store.advance_watermark(220); // wm = 220 - 30 = 190
        let flushed = store.flush_closed();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].0, w1);
        assert_eq!(store.open_count(), 1);

        // Advance watermark further — w2 closes
        store.advance_watermark(280); // wm = 280 - 30 = 250
        let flushed = store.flush_closed();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].0, w2);
        assert_eq!(store.open_count(), 0);
    }

    #[test]
    fn test_window_store_max_open() {
        let mut store: WindowStore<u32> = WindowStore::new(0, 3);
        for i in 0..5 {
            let wk = WindowKey::new(i * 60, (i + 1) * 60);
            store.get_or_insert_with(wk, || i as u32);
        }
        assert_eq!(store.open_count(), 5);

        let flushed = store.flush_excess();
        assert_eq!(flushed.len(), 2); // 5 - 3 = 2 excess
        assert_eq!(store.open_count(), 3);
    }

    #[test]
    fn test_assign_hop_callback_matches_assign() {
        let assigner = WindowAssigner::hop(60, 30);
        let ts = 1773327640_i64;

        // Collect via assign() (Vec)
        let vec_result = assigner.assign(ts);

        // Collect via assign_hop() (callback)
        let mut cb_result = Vec::new();
        assigner.assign_hop(ts, |wk| cb_result.push(wk));

        assert_eq!(vec_result, cb_result, "assign_hop must produce same windows as assign");
    }

    #[test]
    fn test_assign_hop_4_windows() {
        // size=60s, slide=15s → ceil(60/15) = 4 overlapping windows
        let assigner = WindowAssigner::hop(60, 15);

        let mut windows = Vec::new();
        assigner.assign_hop(1773327640, |wk| windows.push(wk));

        assert_eq!(windows.len(), 4, "60s/15s hop should produce 4 windows");
        // All windows should contain the event
        for wk in &windows {
            assert!(1773327640 >= wk.start && 1773327640 < wk.end,
                "Event should be within window {}", wk);
        }
        // Windows should be in chronological order
        for pair in windows.windows(2) {
            assert!(pair[0].start < pair[1].start, "Windows should be ordered");
        }
    }

    #[test]
    fn test_hop_window_flush_lifecycle() {
        // size=60s, slide=30s: windows overlap, oldest closes on slide boundary
        let assigner = WindowAssigner::hop(60, 30);
        let mut store: WindowStore<Vec<i64>> = WindowStore::new(0, 10); // no tolerance

        // Event at t=1000 → belongs to windows [990..1050) and [960..1020)
        // (slide-aligned starts)
        let mut assigned = Vec::new();
        assigner.assign_hop(1000, |wk| {
            store.get_or_insert_with(wk, Vec::new).push(1000);
            assigned.push(wk);
        });
        assert_eq!(assigned.len(), 2);
        assert_eq!(store.open_count(), 2);

        // Event at t=1020 → watermark advances to 1020
        assigner.assign_hop(1020, |wk| {
            store.get_or_insert_with(wk, Vec::new).push(1020);
        });
        store.advance_watermark(1020);

        // Window ending at 1020 should now be flushed
        let flushed = store.flush_closed();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].0.end, 1020);

        // Remaining windows should still be open
        assert!(store.open_count() >= 1);
    }

    #[test]
    fn test_idle_partition_watermark() {
        let store = SharedWindowStore::new(0, 10, 2, 2); // 2s idle timeout

        // P0 and P1 advance to 100
        store.advance_watermark_for_partition(0, 100);
        store.advance_watermark_for_partition(1, 100);

        // P2 is lagging at 50
        store.advance_watermark_for_partition(2, 50);

        // Initially (within 2s), the global watermark is bounded by P2 (min = 50)
        assert_eq!(store.watermark(), 50);

        // Sleep for > 2 seconds so P2 becomes "idle"
        std::thread::sleep(std::time::Duration::from_millis(2100));

        // P0 and P1 keep receiving data
        store.advance_watermark_for_partition(0, 120);
        store.advance_watermark_for_partition(1, 140);

        // Now P2 is idle, so global watermark should exclude P2 and advance to min(120, 140) = 120
        assert_eq!(store.watermark(), 120);
    }

    #[test]
    fn test_flushed_windows_reject_late_data() {
        // Hop window: size=60s, slide=30s → each event belongs to 2 windows
        let store = SharedWindowStore::new(0, 10, 2, 300);

        // Create two windows
        let w1 = WindowKey::new(960, 1020);
        let w2 = WindowKey::new(990, 1050);
        assert!(store.get_or_create_window(w1).is_some());
        assert!(store.get_or_create_window(w2).is_some());
        assert_eq!(store.open_count(), 2);

        // Advance watermark past w1's end (1020) so it gets flushed
        store.advance_watermark_for_partition(0, 1020);
        let flushed = store.flush_closed();
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].0, w1);
        assert_eq!(store.open_count(), 1);
        assert_eq!(store.flushed_windows_count(), 1);

        // Late data tries to re-create w1 → should be rejected (returns None)
        assert!(store.get_or_create_window(w1).is_none(),
            "Flushed window should reject late data");
        assert_eq!(store.flushed_drops(), 1);

        // w2 is still open → should still work
        assert!(store.get_or_create_window(w2).is_some());
        assert_eq!(store.open_count(), 1); // no new window created
    }

    #[test]
    fn test_flush_excess_tracks_flushed_windows() {
        let store = SharedWindowStore::new(0, 2, 1, 300); // max_open=2

        // Create 4 windows
        for i in 0..4 {
            let wk = WindowKey::new(i * 60, (i + 1) * 60);
            store.get_or_create_window(wk);
        }
        assert_eq!(store.open_count(), 4);

        // Force-flush excess (4 - 2 = 2 flushed)
        let flushed = store.flush_excess();
        assert_eq!(flushed.len(), 2);
        assert_eq!(store.open_count(), 2);
        assert_eq!(store.flushed_windows_count(), 2);

        // Attempting to re-create flushed windows should fail
        for (wk, _) in &flushed {
            assert!(store.get_or_create_window(*wk).is_none(),
                "Force-flushed window {} should reject late data", wk);
        }
        assert_eq!(store.flushed_drops(), 2);
    }
}
