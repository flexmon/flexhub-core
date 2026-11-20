//! Per-key LAG state engine for computing delta columns.
//!
//! Maintains a DashMap of (composite_key → LagEntry) shared across
//! all partition tasks. For each new record, computes the delta
//! (new_value - previous_value) and produces delta columns alongside the
//! original counters.
//!
//! Key design:
//! - State is SHARED across partitions via Arc<DashMap> — entities that handover
//!   between Kafka partitions (e.g. terminals moving between carriers/bsids)
//!   preserve their LAG history without state loss.
//! - DashMap uses sharded internal locking (~16 segments) — different entity
//!   keys hash to different shards, giving near-zero lock contention.
//! - ~5 MB for 100K unique keys × 12 delta columns (shared, not per-partition)
//! - Counter values stored as a fixed-size Vec<i64> (column-order indexed)
//!   instead of HashMap<String, i64> to eliminate per-row HashMap churn
//!
//! Memory management:
//! - Each entry tracks `last_seen_epoch` — the shard window start when the
//!   entity was last observed.
//! - After a shard is flushed to *Flex, `evict_before_epoch()` removes all
//!   entries not seen since the flushed epoch — releasing memory for offline
//!   entities without TTL guesswork.

use anyhow::Result;
use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use dashmap::DashMap;
use std::fmt::Write;
use std::sync::Arc;
use tracing::{debug, info};

use crate::config::pipeline::{LagColumnSpec, TimeColumnUnit};

/// Per-entity LAG state entry.
///
/// Stores the last counter values for delta computation plus the epoch
/// in which this entity was last observed (for eviction).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LagEntry {
    /// Last counter values (indexed by column_specs position).
    pub values: Vec<i64>,
    /// Shard epoch (window_start) when this entity was last seen.
    /// Used for epoch-based eviction after shard flush.
    pub last_seen_epoch: i64,
}

/// Per-terminal handover tracking for Mode 2 attach-time recovery.
///
/// Records the LAST (carrier, record_ts) observed for a given terminal
/// across all its LAG entries. On first-observation of a LAG key, if
/// the terminal was previously seen on a DIFFERENT carrier within
/// `attach_recovery_max_age_secs`, the stored `last_record_ts` is used
/// as an attach-time estimate for the rate check.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TrackedTerminal {
    /// Last carrier this terminal was seen on (stringified).
    pub last_carrier: String,
    /// Raw record_ts value (in time_column native units) at last sighting.
    pub last_record_ts: i64,
    /// Shard epoch (window_start) when this terminal was last seen — used
    /// for eviction alongside the main LagState via `evict_before_epoch`.
    pub last_seen_epoch: i64,
}

/// LAG state for computing delta columns.
///
/// The underlying `DashMap` is shared across all partition tasks — entities
/// that move between Kafka partitions (terminal handover) retain their
/// previous counter values and produce correct deltas.
pub struct LagState {
    /// Composite key → LAG entry (counters + last_seen_epoch).
    /// Shared across all partitions via Arc<DashMap>.
    state: Arc<DashMap<String, LagEntry>>,
    /// Column specs: which source columns to compute deltas for.
    column_specs: Vec<LagColumnSpec>,
    /// Key column names (used to construct composite key).
    key_columns: Vec<String>,
    /// Cached key column indices (populated on first apply call).
    cached_key_indices: std::sync::OnceLock<Vec<usize>>,
    /// Cached source column indices (populated on first apply call).
    cached_source_indices: std::sync::OnceLock<Vec<usize>>,
    /// If true, floored negative deltas to zero.
    floor_at_zero: bool,
    /// If true (default), reset-recovery may fire on negative deltas
    /// where the column has `recovery_max_rate` set. Set to false to
    /// disable the mechanism stage-wide without removing per-column
    /// ceilings — useful for A/B testing or debugging.
    reset_recovery: bool,
    /// Grace period (seconds) before evicting unseen entities.
    state_ttl: i64,
    /// Optional: source column name used as time basis for reset-recovery
    /// rate check. Must match one of `column_specs[*].source`.
    time_column: Option<String>,
    /// Multiplier to convert a raw time_column delta to seconds
    /// (1.0 for `TimeColumnUnit::Seconds`, 0.001 for `Milliseconds`).
    time_scale_to_secs: f64,
    /// Cached position of `time_column` within `column_specs` (populated
    /// on first `apply` call, once the schema is available).
    cached_time_spec_idx: std::sync::OnceLock<Option<usize>>,
    /// Attach-time-recovery enable flag. When true, first-observation of
    /// a LAG key may emit `new_counter` as delta (see LagConfig doc).
    attach_time_recovery: bool,
    /// Batch column carrying per-row attach time. Must be set when
    /// `attach_time_recovery` is true.
    attach_time_column: Option<String>,
    /// Multiplier to convert a raw attach_time_column value to seconds.
    attach_time_scale_to_secs: f64,
    /// Maximum age (seconds) of an attach for recovery to fire. Rows
    /// where `(record_ts - attach_time)` in seconds exceeds this fall
    /// back to today's first-obs behavior (delta = 0).
    attach_max_age_secs: f64,
    /// Cached position of `attach_time_column` in the batch schema
    /// (populated on first `apply` call). None if not configured.
    cached_attach_time_batch_idx: std::sync::OnceLock<Option<usize>>,
    // ─── Mode 2: internal bsid tracking ───────────────────────────────
    /// Batch column identifying the terminal (typically macaddr).
    attach_recovery_track_column: Option<String>,
    /// Batch column identifying the carrier (typically bsid).
    attach_recovery_carrier_column: Option<String>,
    /// Terminals excluded from Mode 2 tracking (typically multicast MAC).
    attach_recovery_skip_terminals: std::collections::HashSet<String>,
    /// Cached batch column indices for track + carrier columns.
    cached_track_col_idx: std::sync::OnceLock<Option<usize>>,
    cached_carrier_col_idx: std::sync::OnceLock<Option<usize>>,
    /// Per-terminal tracking state: terminal_id → last (carrier, record_ts).
    /// Sized to grow proportionally with the number of unique terminals
    /// seen (typically same order of magnitude as LagState.state itself,
    /// since one entry per terminal-id regardless of cid/sdfid).
    tracking_state: Arc<DashMap<String, TrackedTerminal>>,
    /// Instant captured at LagState construction — used to gate attach
    /// recovery during the pod-uptime warmup period. Warmup duration is
    /// derived implicitly from `attach_max_age_secs` — until pod uptime
    /// reaches that value, we can't distinguish a recent-real-attach from
    /// a pre-restart-attach whose bytes were counted by the prior pod.
    pod_start_instant: std::time::Instant,
}

impl LagState {
    /// Create a new LagState with a shared state map.
    ///
    /// The `shared_state` DashMap is created once and shared across all
    /// partition tasks for this lag_key. This ensures that entity handovers
    /// between partitions preserve LAG delta history.
    pub fn new_shared(
        key_columns: Vec<String>,
        column_specs: Vec<LagColumnSpec>,
        shared_state: Arc<DashMap<String, LagEntry>>,
        floor_at_zero: bool,
    ) -> Self {
        Self {
            state: shared_state,
            column_specs,
            key_columns,
            cached_key_indices: std::sync::OnceLock::new(),
            cached_source_indices: std::sync::OnceLock::new(),
            floor_at_zero,
            reset_recovery: true,
            state_ttl: 0,
            time_column: None,
            time_scale_to_secs: 1.0,
            cached_time_spec_idx: std::sync::OnceLock::new(),
            attach_time_recovery: false,
            attach_time_column: None,
            attach_time_scale_to_secs: 1.0,
            attach_max_age_secs: 0.0,
            cached_attach_time_batch_idx: std::sync::OnceLock::new(),
            attach_recovery_track_column: None,
            attach_recovery_carrier_column: None,
            attach_recovery_skip_terminals: std::collections::HashSet::new(),
            cached_track_col_idx: std::sync::OnceLock::new(),
            cached_carrier_col_idx: std::sync::OnceLock::new(),
            tracking_state: Arc::new(DashMap::new()),
            pod_start_instant: std::time::Instant::now(),
        }
    }

    pub fn with_state_ttl(mut self, ttl: i64) -> Self {
        self.state_ttl = ttl;
        self
    }

    /// Enable or disable reset-recovery stage-wide. Independent of
    /// per-column `recovery_max_rate`: when false, the mechanism does
    /// not fire even for columns that have a ceiling set.
    pub fn with_reset_recovery(mut self, enabled: bool) -> Self {
        self.reset_recovery = enabled;
        self
    }

    /// Set the source column that supplies the time basis for
    /// `recovery_max_rate` checks. Must reference one of the
    /// LAG source columns (`column_specs[*].source`).
    pub fn with_time_column(mut self, time_column: Option<String>) -> Self {
        self.time_column = time_column;
        self
    }

    /// Declare the unit of the `time_column` values so `time_delta`
    /// can be normalized to seconds before the rate check.
    ///
    /// Applies to whatever value `ResolvedSourceCol::value()` returns,
    /// which is already seconds for Arrow `Timestamp(Second|Millisecond)`
    /// columns — for those, leave the default (`Seconds`). Only set to
    /// `Milliseconds` when the time_column is a raw `Int64` carrying ms.
    pub fn with_time_column_unit(mut self, unit: TimeColumnUnit) -> Self {
        self.time_scale_to_secs = match unit {
            TimeColumnUnit::Seconds => 1.0,
            TimeColumnUnit::Milliseconds => 0.001,
        };
        self
    }

    /// Override the pod-start instant. Primarily for tests: passing an
    /// Instant well in the past skips the implicit warmup gate so
    /// fallback / Mode 1 recovery can be exercised without a real wait.
    pub fn with_pod_start_instant(mut self, instant: std::time::Instant) -> Self {
        self.pod_start_instant = instant;
        self
    }

    /// Configure Mode 2 attach recovery via internal bsid tracking.
    /// Mutually exclusive with `with_attach_time_recovery`'s
    /// `attach_column` (Mode 1) — enforced by validation in `apply()`.
    ///
    /// `track_col` names the batch column identifying the terminal.
    /// `carrier_col` names the batch column identifying the carrier.
    /// Both must be set for Mode 2 to activate.
    ///
    /// `skip_terminals` lists terminal-id string values to exclude from
    /// tracking — typical use is the multicast MAC "ffffffffffff".
    pub fn with_bsid_tracking(
        mut self,
        track_col: Option<String>,
        carrier_col: Option<String>,
        skip_terminals: Vec<String>,
    ) -> Self {
        self.attach_recovery_track_column = track_col;
        self.attach_recovery_carrier_column = carrier_col;
        self.attach_recovery_skip_terminals = skip_terminals.into_iter().collect();
        self
    }

    /// Enable attach-time recovery on first observation of a LAG key.
    /// See `LagConfig::attach_time_recovery` for semantics + gating.
    pub fn with_attach_time_recovery(
        mut self,
        enabled: bool,
        attach_column: Option<String>,
        unit: TimeColumnUnit,
        max_age_secs: Option<u64>,
    ) -> Self {
        self.attach_time_recovery = enabled;
        self.attach_time_column = attach_column;
        self.attach_time_scale_to_secs = match unit {
            TimeColumnUnit::Seconds => 1.0,
            TimeColumnUnit::Milliseconds => 0.001,
        };
        self.attach_max_age_secs = max_age_secs.map(|v| v as f64).unwrap_or(0.0);
        self
    }
}

/// Pre-resolved key column accessor — eliminates per-row downcast chains (Fix 4).
enum ResolvedKeyCol<'a> {
    Str(&'a StringArray),
    I32(&'a Int32Array),
    I64(&'a Int64Array),
    Unknown,
}

impl<'a> ResolvedKeyCol<'a> {
    fn resolve(col: &'a dyn arrow::array::Array) -> Self {
        if let Some(a) = col.as_any().downcast_ref::<StringArray>() { ResolvedKeyCol::Str(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() { ResolvedKeyCol::I32(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() { ResolvedKeyCol::I64(a) }
        else { ResolvedKeyCol::Unknown }
    }

    #[inline(always)]
    fn write_to(&self, row: usize, buf: &mut String) {
        match self {
            ResolvedKeyCol::Str(arr) => {
                if arr.is_null(row) { buf.push('\x01'); } // NULL_MARKER — distinct from ""
                else { buf.push_str(arr.value(row)); }
            }
            ResolvedKeyCol::I32(arr) => {
                if arr.is_null(row) { buf.push('\x01'); }
                else { let _ = write!(buf, "{}", arr.value(row)); }
            }
            ResolvedKeyCol::I64(arr) => {
                if arr.is_null(row) { buf.push('\x01'); }
                else { let _ = write!(buf, "{}", arr.value(row)); }
            }
            ResolvedKeyCol::Unknown => { buf.push('\x01'); } // unknown type → NULL
        }
    }
}

/// Pre-resolved source column accessor — eliminates per-row downcast chains (Fix 5).
enum ResolvedSourceCol<'a> {
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    F64(&'a Float64Array),
    TsSec(&'a TimestampSecondArray),
    TsMs(&'a TimestampMillisecondArray),
    Unknown,
}

impl<'a> ResolvedSourceCol<'a> {
    fn resolve(col: &'a dyn arrow::array::Array) -> Self {
        if let Some(a) = col.as_any().downcast_ref::<Int64Array>() { ResolvedSourceCol::I64(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() { ResolvedSourceCol::I32(a) }
        else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() { ResolvedSourceCol::F64(a) }
        else if let Some(a) = col.as_any().downcast_ref::<TimestampSecondArray>() { ResolvedSourceCol::TsSec(a) }
        else if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() { ResolvedSourceCol::TsMs(a) }
        else { ResolvedSourceCol::Unknown }
    }

    #[inline(always)]
    fn value(&self, row: usize) -> i64 {
        match self {
            ResolvedSourceCol::I64(arr) => if arr.is_null(row) { 0 } else { arr.value(row) },
            ResolvedSourceCol::I32(arr) => if arr.is_null(row) { 0 } else { arr.value(row) as i64 },
            ResolvedSourceCol::F64(arr) => if arr.is_null(row) { 0 } else { arr.value(row) as i64 },
            ResolvedSourceCol::TsSec(arr) => if arr.is_null(row) { 0 } else { arr.value(row) },
            ResolvedSourceCol::TsMs(arr) => if arr.is_null(row) { 0 } else { arr.value(row) / 1000 },
            ResolvedSourceCol::Unknown => 0,
        }
    }
}

impl LagState {
    /// Apply LAG delta computation to a RecordBatch.
    ///
    /// For each row:
    /// 1. Build the composite key from key columns
    /// 2. Look up previous values in the HashMap
    /// 3. Compute deltas: new_value - previous_value
    /// 4. Store new values in the HashMap with current epoch
    /// 5. Append delta columns to the RecordBatch
    ///
    /// Returns a new RecordBatch with the delta columns appended.
    ///
    /// Performance-critical hot path — optimized for zero per-row allocation:
    /// - Pre-resolved column types outside row loop (Fixes 4 & 5)
    /// - Single DashMap `get_mut()` per row (one hash probe + one lock)
    /// - `copy_from_slice` instead of `Vec::clone()` for existing entries
    /// - `key_buf.clone()` only on first observation of new entities (amortized)
    pub fn apply(&self, batch: &RecordBatch, current_epoch: i64) -> Result<RecordBatch> {
        let num_rows = batch.num_rows();
        let schema = batch.schema();
        let num_lag_cols = self.column_specs.len();

        // Resolve and cache column indices on first call (schema is stable)
        let key_indices = self.cached_key_indices.get_or_init(|| {
            let mut indices = Vec::with_capacity(self.key_columns.len());
            for name in &self.key_columns {
                if let Ok(idx) = schema.index_of(name) {
                    indices.push(idx);
                } else {
                    tracing::error!("LAG key column '{}' not found in schema", name);
                }
            }
            indices
        });
        if key_indices.len() < self.key_columns.len() {
            anyhow::bail!("Missing LAG key columns in schema");
        }

        let source_indices = self.cached_source_indices.get_or_init(|| {
            let mut indices = Vec::with_capacity(self.column_specs.len());
            for spec in &self.column_specs {
                if let Ok(idx) = schema.index_of(&spec.source) {
                    indices.push(idx);
                } else {
                    tracing::error!("LAG source column '{}' not found in schema", spec.source);
                }
            }
            indices
        });
        if source_indices.len() < self.column_specs.len() {
            anyhow::bail!("Missing LAG source columns in schema");
        }

        // Resolve time_column → spec index (validated once, cached).
        // Fail loud if any column sets recovery_max_rate without
        // a stage-level time_column, or if time_column doesn't reference
        // one of the LAG source columns.
        let time_spec_idx = *self.cached_time_spec_idx.get_or_init(|| {
            match &self.time_column {
                Some(name) => self.column_specs.iter().position(|s| &s.source == name),
                None => None,
            }
        });
        // Per-column recovery-rate config validation: catches illegal
        // mixing of `recovery_max_rate` with the mode-specific
        // `reset_recovery_max_rate` / `attach_recovery_max_rate`, and
        // catches partial specification (one specific mode set, other
        // unset).
        for spec in &self.column_specs {
            if let Err(msg) = spec.validate_recovery_rates() {
                anyhow::bail!("{msg}");
            }
        }
        let any_recovery_rate = self.column_specs.iter().any(|s| {
            s.recovery_max_rate.is_some()
                || s.reset_recovery_max_rate.is_some()
                || s.attach_recovery_max_rate.is_some()
        });
        if any_recovery_rate && self.time_column.is_none() {
            anyhow::bail!(
                "LAG recovery rate ceilings (recovery_max_rate / \
                 reset_recovery_max_rate / attach_recovery_max_rate) \
                 require stage-level `time_column`"
            );
        }
        if let Some(name) = &self.time_column {
            if time_spec_idx.is_none() {
                anyhow::bail!(
                    "LAG time_column '{}' must reference one of the LAG source columns",
                    name
                );
            }
        }

        // Attach-time-recovery: cache batch-column indices for Mode 1
        // (`attach_time_column`) and Mode 2 (`attach_recovery_track_column`
        // + `attach_recovery_carrier_column`) and validate up-front.
        let attach_batch_idx = *self.cached_attach_time_batch_idx.get_or_init(|| {
            self.attach_time_column.as_ref()
                .and_then(|name| schema.index_of(name).ok())
        });
        let track_col_idx = *self.cached_track_col_idx.get_or_init(|| {
            self.attach_recovery_track_column.as_ref()
                .and_then(|name| schema.index_of(name).ok())
        });
        let carrier_col_idx = *self.cached_carrier_col_idx.get_or_init(|| {
            self.attach_recovery_carrier_column.as_ref()
                .and_then(|name| schema.index_of(name).ok())
        });
        if self.attach_time_recovery {
            // Common: max_age and time_column always required.
            if self.attach_max_age_secs <= 0.0 {
                anyhow::bail!(
                    "LAG attach_time_recovery requires `attach_recovery_max_age_secs` > 0"
                );
            }
            if self.time_column.is_none() {
                anyhow::bail!(
                    "LAG attach_time_recovery requires `time_column` (used as the 'current time' reference)"
                );
            }
            // Mode selection.
            //  Mode 1: attach_time_column set. Optional track_column enables
            //          skip-list lookup (no tracking, no carrier column).
            //  Mode 2: track_column AND carrier_column set (attach_time_column NOT set).
            //  Config errors: carrier_column without track_column; both
            //  attach_time_column and carrier_column set; neither Mode 1 nor
            //  full Mode 2; skip_terminals set with no track_column.
            let mode1 = self.attach_time_column.is_some();
            let has_track = self.attach_recovery_track_column.is_some();
            let has_carrier = self.attach_recovery_carrier_column.is_some();
            let mode2_full = has_track && has_carrier;
            let carrier_only = has_carrier && !has_track;
            if carrier_only {
                anyhow::bail!(
                    "LAG attach_recovery_carrier_column requires `attach_recovery_track_column`"
                );
            }
            if mode1 && has_carrier {
                anyhow::bail!(
                    "LAG attach_time_recovery: cannot set both `attach_time_column` (Mode 1) and `attach_recovery_carrier_column` (Mode 2 marker)"
                );
            }
            if !mode1 && !mode2_full {
                anyhow::bail!(
                    "LAG attach_time_recovery: requires either `attach_time_column` (Mode 1) or both `attach_recovery_track_column` + `attach_recovery_carrier_column` (Mode 2)"
                );
            }
            if !self.attach_recovery_skip_terminals.is_empty() && !has_track {
                anyhow::bail!(
                    "LAG attach_recovery_skip_terminals requires `attach_recovery_track_column` to identify per-row terminals"
                );
            }
            // Schema checks for the mode + optional skip-list column.
            if mode1 && attach_batch_idx.is_none() {
                let name = self.attach_time_column.as_ref().unwrap();
                anyhow::bail!("LAG attach_time_column '{}' not found in batch schema", name);
            }
            if has_track && track_col_idx.is_none() {
                let name = self.attach_recovery_track_column.as_ref().unwrap();
                anyhow::bail!("LAG attach_recovery_track_column '{}' not found in batch schema", name);
            }
            if has_carrier && carrier_col_idx.is_none() {
                let name = self.attach_recovery_carrier_column.as_ref().unwrap();
                anyhow::bail!("LAG attach_recovery_carrier_column '{}' not found in batch schema", name);
            }
        }

        // Pre-resolve key column types ONCE per batch (Fix 4)
        let resolved_keys: Vec<ResolvedKeyCol> = key_indices.iter()
            .map(|&idx| ResolvedKeyCol::resolve(batch.column(idx).as_ref()))
            .collect();

        // Pre-resolve source column types ONCE per batch (Fix 5)
        let resolved_sources: Vec<ResolvedSourceCol> = source_indices.iter()
            .map(|&idx| ResolvedSourceCol::resolve(batch.column(idx).as_ref()))
            .collect();

        // Attach-time column (batch-level, not a LAG source). Track both
        // the resolved value accessor and a null-check on the raw Array,
        // because ResolvedSourceCol returns 0 on null which is
        // indistinguishable from a genuine zero attach_time otherwise.
        let attach_col_ref: Option<&dyn arrow::array::Array> =
            attach_batch_idx.map(|idx| batch.column(idx).as_ref());
        let attach_resolved: Option<ResolvedSourceCol> =
            attach_col_ref.map(ResolvedSourceCol::resolve);

        // Attach-recovery warmup gate — derived from attach_max_age_secs.
        // Post-restart, any attach age ≤ max_age could still reflect
        // pre-restart activity (bytes counted by prior pod). Once uptime
        // reaches max_age, any admissible attach must have happened AFTER
        // pod-start → safe. Applies to Mode 1 recovery AND Mode 2 fallback.
        // Mode 2 tracked-fresh is naturally safe (empty tracking post-restart).
        let warmup_done = self.attach_max_age_secs <= 0.0
            || self.pod_start_instant.elapsed().as_secs_f64()
                >= self.attach_max_age_secs;

        // Mode 2 tracking columns — resolve like key columns (Utf8/Int32/Int64)
        // so bsid (enum32→Utf8 after column_transform) and macaddr work.
        let track_col_ref: Option<&dyn arrow::array::Array> =
            track_col_idx.map(|idx| batch.column(idx).as_ref());
        let carrier_col_ref: Option<&dyn arrow::array::Array> =
            carrier_col_idx.map(|idx| batch.column(idx).as_ref());
        let track_resolved: Option<ResolvedKeyCol> =
            track_col_ref.map(ResolvedKeyCol::resolve);
        let carrier_resolved: Option<ResolvedKeyCol> =
            carrier_col_ref.map(ResolvedKeyCol::resolve);
        let mode2_active = self.attach_time_recovery
            && track_col_idx.is_some()
            && carrier_col_idx.is_some();
        // Per-row scratch bufs — cleared per row, mode2_terminal_id/carrier
        // are cloned into the tracking map only when we actually write.
        let mut terminal_buf = String::with_capacity(32);
        let mut carrier_buf = String::with_capacity(32);

        // Pre-allocate delta builders
        let mut delta_builders: Vec<Int64Builder> = (0..num_lag_cols)
            .map(|_| Int64Builder::with_capacity(num_rows))
            .collect();

        // Pre-allocate current_values buffer (reused across rows)
        let mut current_values: Vec<i64> = vec![0i64; num_lag_cols];
        let mut key_buf = String::with_capacity(128); // Thread-safe local allocation per batch

        // Per-batch diagnostic counters (TEMP)
        let mut diag_new_keys = 0u32;
        let mut diag_hit_keys = 0u32;
        let mut diag_zero_deltas = 0u32;
        let mut diag_nonzero_deltas = 0u32;
        // Per-column tallies for reset-recovery visibility. Each vector
        // is indexed by column position in `column_specs`.
        let mut diag_neg_by_col: Vec<u32> = vec![0; num_lag_cols];
        let mut diag_reset_accepted_by_col: Vec<u32> = vec![0; num_lag_cols];
        let mut diag_reset_rejected_by_col: Vec<u32> = vec![0; num_lag_cols];
        // Per-column tallies for attach-time-recovery. Attempts here
        // count ONLY rows where the mechanism actually ran the rate
        // check (attach col non-null AND age within max) — silent
        // fall-throughs (no attach col value, stale attach, etc.) are
        // not counted, matching today's first-obs behavior.
        let mut diag_attach_accepted_by_col: Vec<u32> = vec![0; num_lag_cols];
        let mut diag_attach_rejected_by_col: Vec<u32> = vec![0; num_lag_cols];
        let mut diag_first_key_sample: Option<String> = None;

        // Process each row
        for row_idx in 0..num_rows {
            // Build composite key into reusable buffer — pre-resolved types (Fix 4)
            key_buf.clear();
            for (i, resolved) in resolved_keys.iter().enumerate() {
                if i > 0 {
                    key_buf.push('\x00');
                }
                resolved.write_to(row_idx, &mut key_buf);
            }

            // Get current values — pre-resolved types (Fix 5)
            for (i, resolved) in resolved_sources.iter().enumerate() {
                current_values[i] = resolved.value(row_idx);
            }

            // Per-row terminal extraction (used by BOTH Mode 1 skip-list
            // check and Mode 2 tracking). row_terminal_skipped=true when
            // the value is present and matches the skip list.
            // row_terminal_id is Some(&str) only for terminals that are
            // NOT skipped and NOT null.
            let (row_terminal_id, row_terminal_skipped): (Option<&str>, bool) =
                if track_col_idx.is_some() {
                    let t_col = track_col_ref.unwrap();
                    if t_col.is_null(row_idx) {
                        (None, false)
                    } else {
                        terminal_buf.clear();
                        track_resolved.as_ref().unwrap().write_to(row_idx, &mut terminal_buf);
                        if self.attach_recovery_skip_terminals.contains(terminal_buf.as_str()) {
                            (None, true)
                        } else {
                            (Some(terminal_buf.as_str()), false)
                        }
                    }
                } else {
                    (None, false)
                };
            // Mode 2 carrier — only extracted when Mode 2 is fully configured
            // AND we have a non-skipped terminal for this row.
            let row_carrier_id: Option<&str> = if mode2_active && row_terminal_id.is_some() {
                let c_col = carrier_col_ref.unwrap();
                if c_col.is_null(row_idx) {
                    None
                } else {
                    carrier_buf.clear();
                    carrier_resolved.as_ref().unwrap().write_to(row_idx, &mut carrier_buf);
                    Some(carrier_buf.as_str())
                }
            } else {
                None
            };

            // TEMP: sample first key for visibility
            if diag_first_key_sample.is_none() {
                diag_first_key_sample = Some(format!("{:?}", key_buf.as_bytes()));
            }

            // ── Single DashMap lookup: get_mut for existing, insert for new ──
            // This replaces the previous get() + get_mut() double-lookup pattern,
            // cutting hash probes and lock acquisitions in half.
            if let Some(mut entry) = self.state.get_mut(key_buf.as_str()) {
                diag_hit_keys += 1;
                // Existing key — compute deltas, then update in-place
                if entry.values.len() == num_lag_cols {
                    // Time delta for reset-recovery rate check. Raw units
                    // come from time_column; time_scale_to_secs converts
                    // to seconds (1.0 for TsSec/TsMs — already normalized
                    // by ResolvedSourceCol — or Int64 seconds; 0.001 for
                    // Int64 milliseconds).
                    let time_delta_raw: i64 = time_spec_idx
                        .map(|t| current_values[t] - entry.values[t])
                        .unwrap_or(0);
                    let time_delta_secs: f64 =
                        time_delta_raw as f64 * self.time_scale_to_secs;
                    for i in 0..num_lag_cols {
                        let delta = current_values[i] - entry.values[i];
                        if delta < 0 {
                            diag_neg_by_col[i] += 1;
                        }
                        let final_delta = if self.floor_at_zero && delta < 0 {
                            // Reset-recovery path: gated stage-wide by
                            // `reset_recovery`, then per-column by
                            // `recovery_max_rate`. With reset_recovery=false
                            // the mechanism is entirely bypassed (same as
                            // today's floor_at_zero without recovery).
                            if !self.reset_recovery {
                                diag_reset_rejected_by_col[i] += 1;
                                0
                            } else {
                                match self.column_specs[i].effective_reset_rate() {
                                    Some(max_rate) if time_delta_secs > 0.0 => {
                                        let rate = current_values[i] as f64
                                            / time_delta_secs;
                                        if rate <= max_rate {
                                            diag_reset_accepted_by_col[i] += 1;
                                            current_values[i]
                                        } else {
                                            diag_reset_rejected_by_col[i] += 1;
                                            0
                                        }
                                    }
                                    _ => {
                                        // No ceiling configured, or time_delta<=0.
                                        // Same behavior as floor_at_zero without
                                        // reset-recovery — counted as rejected so
                                        // the "accepted" bucket only reflects true
                                        // reset-recovery wins.
                                        diag_reset_rejected_by_col[i] += 1;
                                        0
                                    }
                                }
                            }
                        } else {
                            delta
                        };
                        if final_delta == 0 { diag_zero_deltas += 1; } else { diag_nonzero_deltas += 1; }
                        delta_builders[i].append_value(final_delta);
                    }
                } else {
                    // Column count mismatch (config changed between deploys)
                    debug!(
                        key = %key_buf,
                        stored = entry.values.len(),
                        expected = num_lag_cols,
                        "LAG column count mismatch — resetting entry"
                    );
                    for builder in delta_builders.iter_mut() {
                        builder.append_value(0);
                    }
                    // Resize to match new column count
                    entry.values.resize(num_lag_cols, 0);
                }
                // Update values in-place — copy_from_slice, zero allocation
                entry.values.copy_from_slice(&current_values);
                entry.last_seen_epoch = current_epoch;
            } else {
                diag_new_keys += 1;
                // First observation for this key. Recovery may fire via
                // Mode 1 (per-row attach column) OR Mode 2 (tracked prior
                // carrier for this terminal). Modes are mutually exclusive
                // per config validation above. If neither fires, delta = 0.
                let mut age_secs_for_rate: f64 = 0.0;
                let mut can_attach_recover = false;
                if self.attach_time_recovery {
                    // Mode 1 path — bail out if terminal is skip-listed for
                    // this row OR pod is still in warmup period (see
                    // `warmup_done` above for rationale).
                    if !row_terminal_skipped && warmup_done {
                        if let (Some(col), Some(resolved)) = (attach_col_ref, attach_resolved.as_ref()) {
                            if !col.is_null(row_idx) {
                                let attach_raw = resolved.value(row_idx);
                                let attach_time_secs =
                                    attach_raw as f64 * self.attach_time_scale_to_secs;
                                if let Some(t) = time_spec_idx {
                                    let now_secs =
                                        current_values[t] as f64 * self.time_scale_to_secs;
                                    let age_secs = now_secs - attach_time_secs;
                                    if age_secs > 0.0 && age_secs <= self.attach_max_age_secs {
                                        can_attach_recover = true;
                                        age_secs_for_rate = age_secs;
                                    }
                                }
                            }
                        }
                    }
                    // Mode 2 path — fire recovery for any first-observation
                    // of a non-skip-listed terminal. Uses tracked age when
                    // available (tighter/more accurate), falls back to
                    // `attach_max_age_secs` as the assumed denominator
                    // otherwise — matches SPDB's safe_sub semantics
                    // (`cache is None` OR `key not in cache` both fire
                    // recovery via prev=False, b=0; SPDB's `max_bytes` cap
                    // is `rate_ceiling × 300s`, ours is `recovery_max_rate
                    // × attach_max_age_secs`).
                    //
                    // Cases covered:
                    //   1. Truly-new terminal (no tracking entry) → fallback age
                    //   2. Terminal reappearing after tracking evicted → fallback age
                    //   3. Handover (tracked, different carrier) → actual tracked age
                    //   4. New cid/sdfid on tracked terminal same carrier → actual tracked age
                    //   5. Tracked but stale (age > max_age) → fallback age
                    //
                    // Skip-listed terminals: row_terminal_id is already None
                    // → recovery does not fire (correct — mcast fan-out).
                    //
                    // (row_carrier_id is unused for rate check, but retained
                    // for tracking-map update at end of loop.)
                    let _ = row_carrier_id;
                    if !can_attach_recover {
                        if let (Some(term), Some(t)) = (row_terminal_id, time_spec_idx)
                        {
                            let now_secs =
                                current_values[t] as f64 * self.time_scale_to_secs;
                            // Distinguish "fresh tracked" (precise, ungated)
                            // from "fallback" (assumed age, gated by warmup).
                            let (age_secs, is_fallback): (f64, bool) =
                                if let Some(tracked) = self.tracking_state.get(term) {
                                    let last_secs = tracked.last_record_ts as f64
                                        * self.time_scale_to_secs;
                                    let actual = now_secs - last_secs;
                                    if actual > 0.0 && actual <= self.attach_max_age_secs {
                                        (actual, false)
                                    } else {
                                        // Stale tracking → SPDB-style fallback
                                        (self.attach_max_age_secs, true)
                                    }
                                } else {
                                    // No tracking entry → SPDB-style fallback
                                    (self.attach_max_age_secs, true)
                                };
                            // Fallback is gated by the pod-uptime warmup
                            // (derived from attach_max_age_secs — see
                            // `warmup_done` above). Tracked-fresh path is
                            // never gated (empty tracking post-restart
                            // naturally suppresses recovery there).
                            if !is_fallback || warmup_done {
                                can_attach_recover = true;
                                age_secs_for_rate = age_secs;
                            }
                        }
                    }
                }
                for i in 0..num_lag_cols {
                    let final_delta: i64 = if can_attach_recover {
                        match self.column_specs[i].effective_attach_rate() {
                            Some(max_rate) => {
                                let rate = current_values[i] as f64 / age_secs_for_rate;
                                if rate <= max_rate {
                                    diag_attach_accepted_by_col[i] += 1;
                                    current_values[i]
                                } else {
                                    diag_attach_rejected_by_col[i] += 1;
                                    0
                                }
                            }
                            None => 0, // no per-col ceiling → silent 0 (today's behavior)
                        }
                    } else {
                        0
                    };
                    delta_builders[i].append_value(final_delta);
                }
                // Only clone key_buf on genuinely new entities (amortized)
                self.state.insert(
                    key_buf.clone(),
                    LagEntry {
                        values: current_values.clone(),
                        last_seen_epoch: current_epoch,
                    },
                );
            }

            // Mode 2 tracking update — always after row processing
            // (both existing-key and first-obs branches). Only runs when
            // Mode 2 is fully configured (carrier column set) AND terminal
            // is present and not skip-listed. Two String allocations per
            // Mode-2-active row for the DashMap entry; acceptable at 2k rows/sec.
            if let (Some(term), Some(carrier), Some(t)) =
                (row_terminal_id, row_carrier_id, time_spec_idx)
            {
                self.tracking_state.insert(
                    term.to_string(),
                    TrackedTerminal {
                        last_carrier: carrier.to_string(),
                        last_record_ts: current_values[t],
                        last_seen_epoch: current_epoch,
                    },
                );
            }
        }

        let diag_negative_pre_floor: u32 = diag_neg_by_col.iter().sum();
        let diag_reset_accepted: u32 = diag_reset_accepted_by_col.iter().sum();
        let diag_reset_rejected: u32 = diag_reset_rejected_by_col.iter().sum();
        let diag_attach_accepted: u32 = diag_attach_accepted_by_col.iter().sum();
        let diag_attach_rejected: u32 = diag_attach_rejected_by_col.iter().sum();

        // Per-batch LAG diagnostics. Debug-gated — enable with
        //   RUST_LOG=lag_diag=debug,lag_reset=debug,lag_attach=debug
        // (or `flexstream=debug`) when investigating LAG behaviour. Per-row
        // counter accumulation above is effectively free (integer inc on a
        // Vec<u32>) so we leave it always-on.
        tracing::debug!(
            target: "lag_diag",
            keys = ?self.key_columns,
            epoch = current_epoch,
            rows = num_rows,
            new_keys = diag_new_keys,
            hit_keys = diag_hit_keys,
            zero_deltas = diag_zero_deltas,
            nonzero_deltas = diag_nonzero_deltas,
            negative_pre_floor = diag_negative_pre_floor,
            reset_accepted = diag_reset_accepted,
            reset_rejected = diag_reset_rejected,
            attach_accepted = diag_attach_accepted,
            attach_rejected = diag_attach_rejected,
            state_size = self.state.len(),
            first_key = ?diag_first_key_sample,
            "LAG batch diagnostics"
        );

        // Per-column breakdown ONLY when at least one reset attempt fired
        // in this batch — keeps normal batches at one log line.
        // Format: "output_col:attempted/accepted/rejected,..." — comma-
        // separated, only columns with attempted>0 are emitted so a busy
        // pipeline with many columns doesn't produce a wide log record.
        if diag_negative_pre_floor > 0 {
            let mut breakdown = String::with_capacity(128);
            for i in 0..num_lag_cols {
                if diag_neg_by_col[i] == 0 { continue; }
                if !breakdown.is_empty() { breakdown.push(','); }
                let _ = write!(
                    breakdown,
                    "{}:{}/{}/{}",
                    self.column_specs[i].output,
                    diag_neg_by_col[i],
                    diag_reset_accepted_by_col[i],
                    diag_reset_rejected_by_col[i],
                );
            }
            tracing::debug!(
                target: "lag_reset",
                keys = ?self.key_columns,
                epoch = current_epoch,
                total_attempted = diag_negative_pre_floor,
                total_accepted = diag_reset_accepted,
                total_rejected = diag_reset_rejected,
                per_column = %breakdown,
                "LAG reset-recovery breakdown"
            );
        }

        // Second breakdown line for attach-time recovery — emitted only
        // when the mechanism actually ran (accepted+rejected > 0). Silent
        // fall-throughs (missing attach, stale age) aren't counted so this
        // stays quiet on pipelines without genuine handovers.
        let diag_attach_total = diag_attach_accepted + diag_attach_rejected;
        if diag_attach_total > 0 {
            let mut breakdown = String::with_capacity(128);
            for i in 0..num_lag_cols {
                let att = diag_attach_accepted_by_col[i] + diag_attach_rejected_by_col[i];
                if att == 0 { continue; }
                if !breakdown.is_empty() { breakdown.push(','); }
                let _ = write!(
                    breakdown,
                    "{}:{}/{}/{}",
                    self.column_specs[i].output,
                    att,
                    diag_attach_accepted_by_col[i],
                    diag_attach_rejected_by_col[i],
                );
            }
            tracing::debug!(
                target: "lag_attach",
                keys = ?self.key_columns,
                epoch = current_epoch,
                total_attempted = diag_attach_total,
                total_accepted = diag_attach_accepted,
                total_rejected = diag_attach_rejected,
                per_column = %breakdown,
                "LAG attach-time-recovery breakdown"
            );
        }

        // Build delta arrays and append to batch
        let mut all_fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        let mut all_arrays: Vec<Arc<dyn arrow::array::Array>> =
            batch.columns().iter().cloned().collect();

        for (i, spec) in self.column_specs.iter().enumerate() {
            all_fields.push(Field::new(&spec.output, DataType::Int64, true));
            all_arrays.push(Arc::new(delta_builders[i].finish()));
        }

        let output_schema = arrow::datatypes::Schema::new(all_fields);
        Ok(RecordBatch::try_new(Arc::new(output_schema), all_arrays)?)
    }

    /// Evict all entries not seen since the given epoch.
    ///
    /// Called after a shard flush: once the *Flex file is written to GCS,
    /// entities not observed in the flushed epoch (or any subsequent epoch)
    /// can have their state released — they are offline and shouldn't
    /// consume memory indefinitely.
    ///
    /// Returns the number of evicted entries.
    pub fn evict_before_epoch(&self, flushed_epoch: i64) -> usize {
        let before = self.state.len();
        // Epochs here are Kafka message timestamps in MILLISECONDS (the batch
        // epoch and the partition watermark); `state_ttl` is configured in
        // seconds. Subtracting the raw value made `state_ttl: 1200` retain state
        // for 1.2 s, so an entity reporting less often than that lost its
        // previous value and its next delta came out as 0.
        let eviction_threshold = flushed_epoch - self.state_ttl.saturating_mul(1000);
        self.state.retain(|_, entry| entry.last_seen_epoch >= eviction_threshold);
        let evicted = before.saturating_sub(self.state.len());
        if evicted > 0 {
            info!(
                evicted,
                remaining = self.state.len(),
                flushed_epoch,
                "LAG state evicted stale entries"
            );
        }
        // Piggyback tracking-map eviction on the same threshold — terminals
        // not seen for `state_ttl` seconds fall out of both maps together.
        // If they reappear, first-obs is genuine and Mode 2 correctly does
        // not fire (no prior carrier recorded).
        let track_before = self.tracking_state.len();
        self.tracking_state.retain(|_, tt| tt.last_seen_epoch >= eviction_threshold);
        let track_evicted = track_before.saturating_sub(self.tracking_state.len());
        if track_evicted > 0 {
            info!(
                evicted = track_evicted,
                remaining = self.tracking_state.len(),
                flushed_epoch,
                "LAG tracking-map evicted stale terminals"
            );
        }
        evicted
    }

    /// Number of unique keys in shared state.
    pub fn key_count(&self) -> usize {
        self.state.len()
    }

    /// Estimated memory usage in bytes (shared across all partitions).
    pub fn estimated_memory_bytes(&self) -> usize {
        let entry_size = self.column_specs.len() * 8 + 8; // Vec<i64> + last_seen_epoch
        let key_size = self.state.len() * 64; // avg key size
        let value_size = self.state.len() * entry_size;
        key_size + value_size
    }

    /// Serialize state to bytes (for GCS snapshot).
    pub fn snapshot(&self) -> Vec<(String, LagEntry)> {
        self.state
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    /// Restore state from a snapshot.
    pub fn restore(&self, snapshot: Vec<(String, LagEntry)>) {
        self.state.clear();
        for (key, entry) in snapshot {
            self.state.insert(key, entry);
        }
        debug!(keys = self.state.len(), "LAG state restored from snapshot");
    }
}

/// Extract an i64 value from a column at a given row index.
/// Legacy helper — used by tests. Hot-path code uses ResolvedSourceCol instead.
#[cfg(test)]
#[inline]
fn get_i64_value(col: &dyn arrow::array::Array, idx: usize) -> i64 {
    if col.is_null(idx) {
        return 0;
    }
    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        arr.value(idx)
    } else if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        arr.value(idx) as i64
    } else if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        arr.value(idx) as i64
    } else if let Some(arr) = col.as_any().downcast_ref::<TimestampSecondArray>() {
        arr.value(idx)
    } else if let Some(arr) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
        arr.value(idx) / 1000 // Convert ms → seconds
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema, TimeUnit};

    /// Helper: build a RecordBatch with key + counter columns.
    fn make_batch(keys: &[&str], counters: &[(&str, &[i64])]) -> RecordBatch {
        let mut fields: Vec<Field> = vec![Field::new("key", DataType::Utf8, false)];
        let mut arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(StringArray::from(keys.to_vec())),
        ];
        for (name, values) in counters {
            fields.push(Field::new(*name, DataType::Int64, true));
            arrays.push(Arc::new(Int64Array::from(values.to_vec())));
        }
        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, arrays).unwrap()
    }

    /// Helper: build a RecordBatch with key + a TimestampSecond column.
    fn make_batch_with_timestamp(keys: &[&str], ts_values: &[i64]) -> RecordBatch {
        let fields = vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("record_ts", DataType::Timestamp(TimeUnit::Second, None), true),
        ];
        let arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(TimestampSecondArray::from(ts_values.to_vec())),
        ];
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn new_lag(key_cols: Vec<&str>, specs: Vec<(&str, &str)>) -> LagState {
        let shared = Arc::new(DashMap::new());
        LagState::new_shared(
            key_cols.into_iter().map(String::from).collect(),
            specs.into_iter().map(|(s, o)| LagColumnSpec {
                source: s.to_string(),
                output: o.to_string(),
                recovery_max_rate: None,
            reset_recovery_max_rate: None,
            attach_recovery_max_rate: None,
            }).collect(),
            shared,
            true, // default to true for tests
        )
    }

    #[test]
    fn test_first_observation_delta_is_zero() {
        let lag = new_lag(vec!["key"], vec![("bytes", "bytes_delta")]);
        let batch = make_batch(&["A"], &[("bytes", &[100])]);
        let result = lag.apply(&batch, 1000).unwrap();

        // Delta column should be 0 for first observation
        let delta_col = result.column_by_name("bytes_delta").unwrap();
        let delta = delta_col.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(delta.value(0), 0);
    }

    #[test]
    fn test_basic_delta_computation() {
        let lag = new_lag(vec!["key"], vec![("bytes", "bytes_delta")]);

        // First observation
        let batch1 = make_batch(&["A"], &[("bytes", &[100])]);
        lag.apply(&batch1, 1000).unwrap();

        // Second observation — delta should be 50
        let batch2 = make_batch(&["A"], &[("bytes", &[150])]);
        let result = lag.apply(&batch2, 1010).unwrap();

        let delta = result.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(delta.value(0), 50);
    }

    #[test]
    fn test_counter_wrap_clamped_to_zero() {
        let lag = new_lag(vec!["key"], vec![("packets", "packets_delta")]);

        // First: counter at 1000
        lag.apply(&make_batch(&["A"], &[("packets", &[1000])]), 1000).unwrap();

        // Second: counter wrapped to 200 (less than previous)
        let result = lag.apply(&make_batch(&["A"], &[("packets", &[200])]), 1010).unwrap();

        let delta = result.column_by_name("packets_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        // Negative delta clamped to 0
        assert_eq!(delta.value(0), 0);
    }

    #[test]
    fn test_multiple_keys_independent() {
        let lag = new_lag(vec!["key"], vec![("bytes", "bytes_delta")]);

        // First batch: A=100, B=200
        let batch1 = make_batch(&["A", "B"], &[("bytes", &[100, 200])]);
        lag.apply(&batch1, 1000).unwrap();

        // Second batch: A=150, B=300
        let batch2 = make_batch(&["A", "B"], &[("bytes", &[150, 300])]);
        let result = lag.apply(&batch2, 1010).unwrap();

        let delta = result.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(delta.value(0), 50);  // A: 150-100
        assert_eq!(delta.value(1), 100); // B: 300-200
    }

    #[test]
    fn test_multiple_counter_columns() {
        let lag = new_lag(
            vec!["key"],
            vec![("bytes", "bytes_delta"), ("packets", "packets_delta")],
        );

        lag.apply(&make_batch(
            &["A"],
            &[("bytes", &[1000]), ("packets", &[50])],
        ), 1000).unwrap();

        let result = lag.apply(&make_batch(
            &["A"],
            &[("bytes", &[1500]), ("packets", &[80])],
        ), 1010).unwrap();

        let bytes_delta = result.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        let packets_delta = result.column_by_name("packets_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();

        assert_eq!(bytes_delta.value(0), 500);
        assert_eq!(packets_delta.value(0), 30);
    }

    #[test]
    fn test_timestamp_column_support() {
        let lag = new_lag(vec!["key"], vec![("record_ts", "delta_ts")]);

        let batch1 = make_batch_with_timestamp(&["A"], &[1773707900]);
        lag.apply(&batch1, 1000).unwrap();

        let batch2 = make_batch_with_timestamp(&["A"], &[1773707910]);
        let result = lag.apply(&batch2, 1010).unwrap();

        let delta = result.column_by_name("delta_ts").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(delta.value(0), 10); // 10 seconds between observations
    }

    #[test]
    fn test_column_count_migration_no_panic() {
        // Simulate: old config had 1 LAG column, new config has 2
        let shared = Arc::new(DashMap::new());

        // Pre-populate with old state (1 column)
        shared.insert("A".to_string(), LagEntry {
            values: vec![100], // Only 1 column stored
            last_seen_epoch: 1000,
        });

        // New config with 2 columns
        let lag = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec { source: "bytes".to_string(), output: "bytes_delta".to_string() , recovery_max_rate: None, reset_recovery_max_rate: None, attach_recovery_max_rate: None },
                LagColumnSpec { source: "packets".to_string(), output: "packets_delta".to_string() , recovery_max_rate: None, reset_recovery_max_rate: None, attach_recovery_max_rate: None },
            ],
            shared,
            true,
        );

        // This should NOT panic — column count mismatch handled gracefully
        let batch = make_batch(&["A"], &[("bytes", &[200]), ("packets", &[50])]);
        let result = lag.apply(&batch, 1010).unwrap();

        // Both deltas should be 0 (treated as first observation due to mismatch)
        let bytes_delta = result.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        let packets_delta = result.column_by_name("packets_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();

        assert_eq!(bytes_delta.value(0), 0);
        assert_eq!(packets_delta.value(0), 0);

        // After reset, next observation should compute correct deltas
        let batch2 = make_batch(&["A"], &[("bytes", &[300]), ("packets", &[80])]);
        let result2 = lag.apply(&batch2, 1020).unwrap();

        let bytes_delta2 = result2.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        let packets_delta2 = result2.column_by_name("packets_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();

        assert_eq!(bytes_delta2.value(0), 100); // 300-200
        assert_eq!(packets_delta2.value(0), 30); // 80-50
    }

    #[test]
    fn test_evict_before_epoch() {
        let lag = new_lag(vec!["key"], vec![("bytes", "bytes_delta")]);

        // Add entries at different epochs
        lag.apply(&make_batch(&["A", "B"], &[("bytes", &[100, 200])]), 1000).unwrap();
        lag.apply(&make_batch(&["A"], &[("bytes", &[150])]), 1010).unwrap();
        // B was last seen at epoch 1000, A at epoch 1010

        assert_eq!(lag.key_count(), 2);

        // Evict entries not seen since epoch 1010 — B should be evicted
        let evicted = lag.evict_before_epoch(1010);
        assert_eq!(evicted, 1);
        assert_eq!(lag.key_count(), 1);
    }

    /// `state_ttl` is seconds; epochs are milliseconds. An entity reporting
    /// every 10 s must keep its state under `state_ttl: 1200` (20 min), and be
    /// evicted only after the full 20 minutes of silence.
    #[test]
    fn test_state_ttl_is_seconds_against_millisecond_epochs() {
        let lag = new_lag(vec!["key"], vec![("bytes", "bytes_delta")]).with_state_ttl(1200);
        let t0: i64 = 1_790_877_260_000; // epoch ms
        lag.apply(&make_batch(&["A"], &[("bytes", &[100])]), t0).unwrap();

        // 10 s later: retained, so the next report yields a real delta.
        assert_eq!(lag.evict_before_epoch(t0 + 10_000), 0);
        let out = lag.apply(&make_batch(&["A"], &[("bytes", &[130])]), t0 + 10_000).unwrap();
        let delta = out.column_by_name("bytes_delta").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(delta.value(0), 30);

        // Just under 20 min after the last report: still retained.
        assert_eq!(lag.evict_before_epoch(t0 + 10_000 + 1_199_000), 0);
        // Past 20 min of silence: evicted.
        assert_eq!(lag.evict_before_epoch(t0 + 10_000 + 1_201_000), 1);
    }

    #[test]
    fn test_get_i64_value_int32() {
        let arr = Int32Array::from(vec![42]);
        assert_eq!(get_i64_value(&arr, 0), 42);
    }

    #[test]
    fn test_get_i64_value_float64() {
        let arr = Float64Array::from(vec![3.7]);
        assert_eq!(get_i64_value(&arr, 0), 3); // truncated
    }

    #[test]
    fn test_get_i64_value_null_returns_zero() {
        let arr = Int64Array::from(vec![None::<i64>]);
        assert_eq!(get_i64_value(&arr, 0), 0);
    }

    #[test]
    fn test_get_i64_value_timestamp_second() {
        let arr = TimestampSecondArray::from(vec![1773707900i64]);
        assert_eq!(get_i64_value(&arr, 0), 1773707900);
    }

    #[test]
    fn test_get_i64_value_timestamp_millisecond() {
        let arr = TimestampMillisecondArray::from(vec![1773707900000i64]);
        assert_eq!(get_i64_value(&arr, 0), 1773707900); // ms → seconds
    }

    // ─── TDD: NULL vs '' key distinctness ───

    #[test]
    fn test_lag_null_vs_empty_key_are_distinct() {
        // A row with key2=NULL and a row with key2="" must hash to different
        // LAG state entries. Previously both produced the same composite key.
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["key1".to_string(), "key2".to_string()],
            vec![LagColumnSpec { source: "bytes".to_string(), output: "bytes_delta".to_string() , recovery_max_rate: None, reset_recovery_max_rate: None, attach_recovery_max_rate: None }],
            shared.clone(),
            true,
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("key1", DataType::Utf8, false),
            Field::new("key2", DataType::Utf8, true),
            Field::new("bytes", DataType::Int64, true),
        ]));
        // Row 0: key2 = NULL, Row 1: key2 = ""
        let key1_arr = Arc::new(StringArray::from(vec!["A", "A"]));
        let key2_arr = Arc::new(StringArray::from(vec![None::<&str>, Some("")]));
        let bytes_arr = Arc::new(Int64Array::from(vec![100i64, 200i64]));
        let batch = RecordBatch::try_new(
            schema,
            vec![key1_arr, key2_arr, bytes_arr],
        ).unwrap();

        lag.apply(&batch, 1000).unwrap();

        assert_eq!(shared.len(), 2,
            "NULL and '' in key column must produce 2 distinct LAG state entries, not 1");
    }

    // ─── recovery_max_rate tests ─────────────────────────────────

    /// Helper: batch with key + counter (Int64) + record_ts (TimestampSecond).
    fn make_reset_batch(keys: &[&str], counters: &[i64], ts: &[i64]) -> RecordBatch {
        let fields = vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("bytes", DataType::Int64, true),
            Field::new("record_ts", DataType::Timestamp(TimeUnit::Second, None), true),
        ];
        let arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(Int64Array::from(counters.to_vec())),
            Arc::new(TimestampSecondArray::from(ts.to_vec())),
        ];
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    /// Helper: LagState with recovery_max_rate on `bytes` + time_column.
    fn new_reset_lag(max_rate: Option<f64>, time_column: Option<&str>) -> LagState {
        let shared = Arc::new(DashMap::new());
        LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: max_rate,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(time_column.map(String::from))
    }

    #[test]
    fn test_reset_recovery_below_max_rate_uses_new_counter() {
        // max_rate = 1_000_000 B/s. old=100_000, new=500 over 10s → rate = 50 B/s < max.
        // Expect delta = new_counter (500), NOT 0.
        let lag = new_reset_lag(Some(1_000_000.0), Some("record_ts"));
        lag.apply(&make_reset_batch(&["A"], &[100_000], &[1000]), 1000).unwrap();
        let out = lag.apply(&make_reset_batch(&["A"], &[500], &[1010]), 1010).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 500, "reset with rate below max should emit new_counter as delta");
    }

    #[test]
    fn test_reset_recovery_above_max_rate_floors_to_zero() {
        // max_rate = 10 B/s. old=100, new=1_000_000 over 10s → rate = 100_000 B/s > max.
        // Not "reasonable" — falls back to floor (delta = 0).
        let lag = new_reset_lag(Some(10.0), Some("record_ts"));
        lag.apply(&make_reset_batch(&["A"], &[100], &[1000]), 1000).unwrap();
        let out = lag.apply(&make_reset_batch(&["A"], &[1_000_000], &[900]), 1010).unwrap();
        // new_counter < old_counter → reset path; rate = 1_000_000 / |ts_delta|... wait
        // ts is decreasing here (1000 → 900) so time_delta is negative → falls through to floor.
        // Rerun with a positive ts delta + counter that IS a reset:
        let lag2 = new_reset_lag(Some(10.0), Some("record_ts"));
        lag2.apply(&make_reset_batch(&["A"], &[100_000_000], &[1000]), 1000).unwrap();
        let out2 = lag2.apply(&make_reset_batch(&["A"], &[500_000], &[1010]), 1010).unwrap();
        // reset: old=100M, new=500k over 10s → implied rate = 50_000 B/s > 10 B/s max → floor to 0.
        let d = out2.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0, "reset with rate above max should floor to 0");
        let _ = out;
    }

    #[test]
    fn test_reset_recovery_zero_time_delta_floors_to_zero() {
        // time_delta = 0 → cannot compute rate; fall through to floor.
        let lag = new_reset_lag(Some(f64::MAX), Some("record_ts"));
        lag.apply(&make_reset_batch(&["A"], &[1_000_000], &[1000]), 1000).unwrap();
        let out = lag.apply(&make_reset_batch(&["A"], &[500], &[1000]), 1010).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0, "reset with time_delta=0 should floor to 0 even with huge max_rate");
    }

    #[test]
    fn test_reset_recovery_first_observation_delta_zero() {
        // First observation of a key: delta is 0 (existing behavior, unchanged).
        let lag = new_reset_lag(Some(1_000_000.0), Some("record_ts"));
        let out = lag.apply(&make_reset_batch(&["A"], &[500], &[1000]), 1000).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0, "first observation always emits delta=0");
    }

    #[test]
    fn test_reset_recovery_normal_delta_unaffected() {
        // Non-reset case (new > old): recovery_max_rate must not perturb normal delta.
        let lag = new_reset_lag(Some(1.0), Some("record_ts")); // very low max_rate
        lag.apply(&make_reset_batch(&["A"], &[100], &[1000]), 1000).unwrap();
        let out = lag.apply(&make_reset_batch(&["A"], &[150], &[1010]), 1010).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 50, "normal (positive) delta unaffected by recovery_max_rate");
    }

    /// time_column is Int64 carrying **milliseconds** (e.g. the output of
    /// `expression: event_ts * 1000`). Without `time_column_unit` set, the
    /// LAG rate check would treat the delta as seconds and be off by 1000×,
    /// silently accepting resets 1000× larger than intended.
    #[test]
    fn test_reset_recovery_time_column_unit_milliseconds() {
        // Batch with key + bytes (Int64) + record_ts (Int64 ms, NOT Timestamp).
        fn make_ms_batch(keys: &[&str], counters: &[i64], ts_ms: &[i64]) -> RecordBatch {
            let fields = vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("bytes", DataType::Int64, true),
                Field::new("record_ts", DataType::Int64, true),
            ];
            let arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
                Arc::new(StringArray::from(keys.to_vec())),
                Arc::new(Int64Array::from(counters.to_vec())),
                Arc::new(Int64Array::from(ts_ms.to_vec())),
            ];
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
        }

        let shared = Arc::new(DashMap::new());
        // 2500 Mbps ceiling = 312_500_000 bytes/s. Reset with new=1_000_000
        // over time_delta = 10_000 ms → 10 s → rate = 100_000 B/s ≪ ceiling.
        let lag = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(312_500_000.0),
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(Some("record_ts".to_string()))
        .with_time_column_unit(TimeColumnUnit::Milliseconds);

        lag.apply(&make_ms_batch(&["A"], &[500_000_000], &[1_000_000]), 1000).unwrap();
        let out = lag.apply(&make_ms_batch(&["A"], &[1_000_000], &[1_010_000]), 1010).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        // 10_000 ms = 10 s → rate = 100_000 B/s → well under 312_500_000 → new_counter accepted.
        assert_eq!(d.value(0), 1_000_000,
            "reset with ms-unit time_column, rate below ceiling → new_counter as delta");

        // Same batch shape but with the WRONG unit (seconds default) would
        // interpret time_delta as 10_000 seconds → rate = 100 B/s → still under
        // ceiling → false positive of a different flavor. Cover the ms=fail case:
        // fresh state, huge reset value that ONLY looks safe if we misread ms as s.
        let shared2 = Arc::new(DashMap::new());
        let lag_seconds = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(312_500_000.0),
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared2,
            true,
        )
        .with_time_column(Some("record_ts".to_string()));
        // time_delta = 10_000 (ms in reality, but treated as seconds default);
        // reset new = 100_000_000_000 (huge). Correct interp: rate = 100G / 10s = 10 GB/s → REJECT.
        // Buggy interp (as seconds): rate = 100G / 10_000s = 10 MB/s → ACCEPT (wrong).
        lag_seconds.apply(&make_ms_batch(&["B"], &[999_999_999_999], &[1_000_000]), 1000).unwrap();
        let out_bad = lag_seconds.apply(&make_ms_batch(&["B"], &[100_000_000_000], &[1_010_000]), 1010).unwrap();
        let d_bad = out_bad.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        // Without ms unit, we WRONGLY treat 10_000 ms as 10_000 s → rate = 10 MB/s → accept.
        // This test documents the bug the unit knob fixes: default seconds on an ms column
        // silently under-computes the rate.
        assert_eq!(d_bad.value(0), 100_000_000_000,
            "default seconds unit on ms column silently accepts oversized resets — set time_column_unit: milliseconds");
    }

    #[test]
    fn test_reset_recovery_flag_off_bypasses_mechanism() {
        // Even with a permissive per-column recovery_max_rate, when the
        // stage-level reset_recovery flag is false, negative deltas floor
        // to 0 (same as today's floor_at_zero without recovery).
        let lag = new_reset_lag(Some(f64::MAX), Some("record_ts"))
            .with_reset_recovery(false);
        lag.apply(&make_reset_batch(&["A"], &[1_000_000], &[1000]), 1000).unwrap();
        let out = lag.apply(&make_reset_batch(&["A"], &[500], &[1010]), 1010).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "reset_recovery=false disables the mechanism even with a permissive ceiling");
    }

    #[test]
    fn test_reset_recovery_requires_time_column() {
        // Any column with recovery_max_rate set but no stage-level time_column → error.
        let lag = new_reset_lag(Some(1_000_000.0), None);
        let err = lag.apply(&make_reset_batch(&["A"], &[100], &[1000]), 1000).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("recovery_max_rate") && msg.contains("time_column"),
            "expected config error mentioning recovery_max_rate and time_column, got: {msg}"
        );
    }

    // ─── attach-time-recovery tests ────────────────────────────────────

    /// Helper: batch with key + counter (Int64) + record_ts (TimestampSecond) + attach_ts (Int64 seconds).
    fn make_attach_batch(
        keys: &[&str], counters: &[i64], ts: &[i64], attach: &[Option<i64>],
    ) -> RecordBatch {
        let fields = vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("bytes", DataType::Int64, true),
            Field::new("record_ts", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new("attach_ts", DataType::Int64, true),
        ];
        let arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(StringArray::from(keys.to_vec())),
            Arc::new(Int64Array::from(counters.to_vec())),
            Arc::new(TimestampSecondArray::from(ts.to_vec())),
            Arc::new(Int64Array::from_iter(attach.iter().copied())),
        ];
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    /// Helper: LagState with attach-time-recovery configured on `bytes`.
    fn new_attach_lag(
        max_rate: Option<f64>, attach_col: Option<&str>, max_age_secs: Option<u64>,
    ) -> LagState {
        let shared = Arc::new(DashMap::new());
        LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: max_rate,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(Some("record_ts".to_string()))
        .with_attach_time_recovery(
            attach_col.is_some(),
            attach_col.map(String::from),
            TimeColumnUnit::Seconds,
            max_age_secs,
        )
        // Bypass the implicit warmup gate so tests can exercise recovery
        // paths without a real wait.
        .with_pod_start_instant(
            std::time::Instant::now() - std::time::Duration::from_secs(3600),
        )
    }

    #[test]
    fn test_attach_recovery_below_max_age_and_rate_uses_new_counter() {
        // First observation, attach_time = 1000, record_ts = 1030 → age = 30s.
        // new_counter = 300 → rate = 10 B/s. max_age=60, max_rate=1000 → accept.
        let lag = new_attach_lag(Some(1000.0), Some("attach_ts"), Some(60));
        let out = lag.apply(
            &make_attach_batch(&["A"], &[300], &[1030], &[Some(1000)]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 300,
            "fresh attach + rate under max → new_counter emitted as delta");
    }

    #[test]
    fn test_attach_recovery_above_max_age_falls_back_to_zero() {
        // age = 3600s > max_age=60s → skip mechanism → delta = 0 (today's behavior).
        let lag = new_attach_lag(Some(1_000_000.0), Some("attach_ts"), Some(60));
        let out = lag.apply(
            &make_attach_batch(&["A"], &[1_000_000], &[4600], &[Some(1000)]),
            4600,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "stale attach (age > max_age) → mechanism skipped → delta 0");
    }

    #[test]
    fn test_attach_recovery_above_max_rate_rejects_to_zero() {
        // age = 10s, new_counter = 1M → rate = 100 KB/s, max_rate = 1 B/s → reject.
        let lag = new_attach_lag(Some(1.0), Some("attach_ts"), Some(60));
        let out = lag.apply(
            &make_attach_batch(&["A"], &[1_000_000], &[1010], &[Some(1000)]),
            1010,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "fresh attach but rate above max → rate-check rejects → delta 0");
    }

    #[test]
    fn test_attach_recovery_null_attach_falls_back_to_zero() {
        // attach_ts is NULL for this row → skip mechanism → delta = 0.
        let lag = new_attach_lag(Some(1_000_000.0), Some("attach_ts"), Some(60));
        let out = lag.apply(
            &make_attach_batch(&["A"], &[500], &[1030], &[None]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0, "null attach_ts → mechanism skipped → delta 0");
    }

    #[test]
    fn test_split_rate_attach_looser_than_reset() {
        // reset_recovery_max_rate = 1 B/s (strict), attach_recovery_max_rate = 1M B/s (loose).
        // First observation with counter=500 over 30s → attach rate = 16.7 B/s.
        // 16.7 <= 1M (attach cap) → attach recovers. If attach WRONGLY used the
        // reset cap of 1 B/s, it would reject.
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: None,
                    reset_recovery_max_rate: Some(1.0),
                    attach_recovery_max_rate: Some(1_000_000.0),
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                    reset_recovery_max_rate: None,
                    attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(Some("record_ts".to_string()))
        .with_attach_time_recovery(
            true,
            Some("attach_ts".to_string()),
            TimeColumnUnit::Seconds,
            Some(60),
        )
        .with_pod_start_instant(
            std::time::Instant::now() - std::time::Duration::from_secs(3600),
        );
        let out = lag.apply(
            &make_attach_batch(&["A"], &[500], &[1030], &[Some(1000)]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 500,
            "attach uses its own loose cap; reset's strict cap does not apply");
    }

    #[test]
    fn test_split_rate_config_error_on_mixing() {
        // Mixing `recovery_max_rate` with either specific mode is invalid.
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(100.0),
                    reset_recovery_max_rate: Some(50.0),
                    attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                    reset_recovery_max_rate: None,
                    attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(Some("record_ts".to_string()));
        let err = lag.apply(
            &make_attach_batch(&["A"], &[100], &[1010], &[Some(1000)]),
            1010,
        ).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("mutually exclusive"),
            "expected 'mutually exclusive' in error, got: {msg}"
        );
    }

    #[test]
    fn test_split_rate_config_error_on_only_one_specific() {
        // Specifying only reset_recovery_max_rate (without attach_recovery_max_rate) → error.
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: None,
                    reset_recovery_max_rate: Some(50.0),
                    attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                    reset_recovery_max_rate: None,
                    attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(Some("record_ts".to_string()));
        let err = lag.apply(
            &make_attach_batch(&["A"], &[100], &[1010], &[Some(1000)]),
            1010,
        ).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("must be specified together"),
            "expected 'must be specified together' in error, got: {msg}"
        );
    }

    #[test]
    fn test_attach_recovery_requires_max_age_secs() {
        // attach_time_recovery on with attach col but no max_age → config error.
        let lag = new_attach_lag(Some(1_000_000.0), Some("attach_ts"), None);
        let err = lag.apply(
            &make_attach_batch(&["A"], &[500], &[1030], &[Some(1000)]),
            1030,
        ).unwrap_err();
        assert!(
            format!("{err}").contains("attach_recovery_max_age_secs"),
            "expected error mentioning attach_recovery_max_age_secs, got: {err}"
        );
    }

    // ─── Mode 2 (bsid-tracking) attach-recovery tests ─────────────────

    /// Batch shape: key + bsid + macaddr + cid + bytes + record_ts.
    /// LAG key = [bsid, macaddr, cid].
    fn make_track_batch(
        bsids: &[&str], macs: &[&str], cids: &[i64],
        counters: &[i64], ts_secs: &[i64],
    ) -> RecordBatch {
        let fields = vec![
            Field::new("bsid", DataType::Utf8, true),
            Field::new("macaddr", DataType::Utf8, true),
            Field::new("cid", DataType::Int64, true),
            Field::new("bytes", DataType::Int64, true),
            Field::new("record_ts", DataType::Timestamp(TimeUnit::Second, None), true),
        ];
        let arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
            Arc::new(StringArray::from(bsids.to_vec())),
            Arc::new(StringArray::from(macs.to_vec())),
            Arc::new(Int64Array::from(cids.to_vec())),
            Arc::new(Int64Array::from(counters.to_vec())),
            Arc::new(TimestampSecondArray::from(ts_secs.to_vec())),
        ];
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn new_mode2_lag(
        max_rate: Option<f64>, max_age_secs: Option<u64>,
        skip: Vec<String>,
    ) -> LagState {
        let shared = Arc::new(DashMap::new());
        LagState::new_shared(
            vec!["bsid".to_string(), "macaddr".to_string(), "cid".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: max_rate,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared,
            true,
        )
        .with_time_column(Some("record_ts".to_string()))
        .with_attach_time_recovery(true, None, TimeColumnUnit::Seconds, max_age_secs)
        .with_bsid_tracking(
            Some("macaddr".to_string()),
            Some("bsid".to_string()),
            skip,
        )
        // Bypass the implicit warmup gate so tests can exercise recovery
        // paths without a real wait.
        .with_pod_start_instant(
            std::time::Instant::now() - std::time::Duration::from_secs(3600),
        )
    }

    #[test]
    fn test_mode2_handover_uses_last_record_ts() {
        // Two batches for terminal AA on bsid X, then a batch for terminal
        // AA on a DIFFERENT bsid Y → tracked handover → recovery fires.
        let lag = new_mode2_lag(Some(1_000_000.0), Some(120), vec![]);
        // Prime tracking: terminal AA seen on X at t=1000 with counter 100
        lag.apply(&make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000).unwrap();
        // Handover: terminal AA now on Y at t=1030 with counter 500 (first
        // stats emission on new carrier — 500 bytes over ~30s since attach).
        let out = lag.apply(
            &make_track_batch(&["Y"], &["AA"], &[9], &[500], &[1030]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        // age = 30s, rate = 500/30 ≈ 17 B/s → well under 1M max → accepted.
        assert_eq!(d.value(0), 500,
            "handover detected via tracking → new_counter emitted as delta");
    }

    #[test]
    fn test_mode2_first_ever_terminal_uses_fallback_age() {
        // SPDB-style fallback: truly-new terminal (no tracking entry)
        // gets recovery with max_age_secs as the assumed age. Matches
        // SPDB's `cache is None → prev=False → b=0` semantics.
        // max_age = 120s, new_counter = 500 → rate = 500/120 = 4.17 B/s
        // → well under 1M ceiling → accept as delta.
        let lag = new_mode2_lag(Some(1_000_000.0), Some(120), vec![]);
        let out = lag.apply(
            &make_track_batch(&["X"], &["NEW"], &[7], &[500], &[1000]),
            1000,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 500,
            "truly-new terminal uses max_age fallback → recovery fires with new_counter");
    }

    #[test]
    fn test_mode2_first_ever_terminal_fallback_rejected_by_rate() {
        // Same case but new_counter is so large it exceeds the ceiling
        // even against the max_age denominator → fallback safety net.
        // max_age = 120s, ceiling = 100 B/s → max acceptable = 12,000 B.
        // new_counter = 1_000_000 → rate = 8,333 B/s → REJECT to 0.
        let lag = new_mode2_lag(Some(100.0), Some(120), vec![]);
        let out = lag.apply(
            &make_track_batch(&["X"], &["NEW"], &[7], &[1_000_000], &[1000]),
            1000,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "fallback recovery still rate-checked → oversized counters rejected");
    }

    #[test]
    fn test_mode2_same_carrier_new_cid_recovers() {
        // Extended semantics: ANY first-observation of a tracked terminal
        // triggers recovery — not just handovers. Same carrier + new cid
        // (or new sdfid) also fires, matching SPDB's `key not in cache`
        // handling in safe_sub. This is the dominant case for the
        // distributed smac cid streams where sdfids come and go
        // constantly on stable terminal:carrier pairs.
        let lag = new_mode2_lag(Some(1_000_000.0), Some(120), vec![]);
        // Prime tracking: terminal AA on carrier X at t=1000
        lag.apply(&make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000).unwrap();
        // Same terminal, same bsid, DIFFERENT cid → new LAG key.
        // age = 30s, rate = 500/30 ≈ 17 B/s → under 1M ceiling → accept.
        let out = lag.apply(
            &make_track_batch(&["X"], &["AA"], &[8], &[500], &[1030]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 500,
            "same-carrier new-cid on tracked terminal → recovery fires with new_counter");
    }

    #[test]
    fn test_mode2_skip_list_excludes_terminal() {
        // Multicast MAC in the skip list should never trigger recovery,
        // even when cross-bsid appearance would look like a handover.
        let lag = new_mode2_lag(
            Some(1_000_000.0), Some(120),
            vec!["ffffffffffff".to_string()],
        );
        lag.apply(&make_track_batch(&["X"], &["ffffffffffff"], &[7], &[100], &[1000]), 1000).unwrap();
        let out = lag.apply(
            &make_track_batch(&["Y"], &["ffffffffffff"], &[9], &[500], &[1030]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "skip-listed terminal never enters tracking → recovery cannot fire");
    }

    #[test]
    fn test_implicit_warmup_suppresses_mode2_fallback() {
        // Fresh pod (pod_start_instant = now) — elapsed = ~0s < max_age = 120s
        // → warmup NOT done → Mode 2 fallback for untracked terminals is
        // suppressed. Same lag as new_mode2_lag but without the test-only
        // pod_start_instant bypass.
        let lag = new_mode2_lag(Some(1_000_000.0), Some(120), vec![])
            .with_pod_start_instant(std::time::Instant::now());
        let out = lag.apply(
            &make_track_batch(&["X"], &["NEW"], &[7], &[500], &[1000]),
            1000,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "implicit warmup suppresses Mode 2 fallback during pod start");
    }

    #[test]
    fn test_implicit_warmup_does_not_gate_mode2_tracked_fresh() {
        // Fresh pod (warmup NOT done) — but tracked-fresh recovery should
        // still fire. Post-restart tracking is empty, so this path only
        // exercises entries populated AFTER pod start → safe by construction.
        let lag = new_mode2_lag(Some(1_000_000.0), Some(120), vec![])
            .with_pod_start_instant(std::time::Instant::now());
        // Prime tracking on same-pod: terminal AA on bsid X at t=1000.
        lag.apply(&make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000).unwrap();
        // Same terminal on different bsid Y → tracked-fresh recovery.
        let out = lag.apply(
            &make_track_batch(&["Y"], &["AA"], &[9], &[500], &[1030]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 500,
            "implicit warmup does NOT gate tracked-fresh recovery");
    }

    #[test]
    fn test_implicit_warmup_suppresses_mode1() {
        // Fresh pod (warmup NOT done) — Mode 1 recovery is entirely suppressed
        // during warmup. Even with a fresh, well-formed attach that would
        // normally accept, we get delta=0.
        let lag = new_attach_lag(Some(1_000_000.0), Some("attach_ts"), Some(120))
            .with_pod_start_instant(std::time::Instant::now());
        let out = lag.apply(
            &make_attach_batch(&["A"], &[300], &[1030], &[Some(1000)]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "implicit warmup suppresses Mode 1 recovery during pod start");
    }

    #[test]
    fn test_mode2_stale_tracking_falls_back_to_max_age() {
        // Tracking exists but is stale (tracked age > max_age_secs).
        // Under SPDB-style fallback: use max_age as denominator, rate-check
        // still applies. Counter is small → passes rate check → accepted.
        let lag = new_mode2_lag(Some(1_000_000.0), Some(120), vec![]);
        lag.apply(&make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000).unwrap();
        // Terminal AA now on Y at t=4600 (tracked age = 3600s, stale).
        // Fallback age = 120s → rate = 500/120 ≈ 4.17 B/s → under 1M → accept.
        let out = lag.apply(
            &make_track_batch(&["Y"], &["AA"], &[9], &[500], &[4600]),
            4600,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 500,
            "stale tracking falls back to max_age → recovery still fires");
    }

    #[test]
    fn test_mode2_stale_tracking_fallback_rejected_by_rate() {
        // Stale tracking + oversized counter → fallback rate check rejects.
        // Same pattern as truly-new-fallback-rejected but with prior tracking.
        let lag = new_mode2_lag(Some(100.0), Some(120), vec![]);
        lag.apply(&make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000).unwrap();
        let out = lag.apply(
            &make_track_batch(&["Y"], &["AA"], &[9], &[1_000_000], &[4600]),
            4600,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "stale-tracking fallback still rate-checked → oversized rejected");
    }

    #[test]
    fn test_mode1_and_mode2_both_set_is_error() {
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["bsid".to_string(), "macaddr".to_string(), "cid".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(1e6),
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared, true,
        )
        .with_time_column(Some("record_ts".to_string()))
        // Mode 1
        .with_attach_time_recovery(
            true, Some("attach_ts".to_string()),
            TimeColumnUnit::Seconds, Some(120),
        )
        // Mode 2 also set — should error
        .with_bsid_tracking(
            Some("macaddr".to_string()), Some("bsid".to_string()), vec![],
        );
        // Even a batch missing attach_ts triggers validation before column lookup
        let err = lag.apply(
            &make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000,
        ).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("Mode 1") && msg.contains("Mode 2"),
            "expected error about Mode 1 vs Mode 2 conflict, got: {msg}"
        );
    }

    #[test]
    fn test_mode1_skip_list_excludes_terminal() {
        // Mode 1 (attach_time_column) with skip list on macaddr: rows for
        // the multicast MAC should NOT get recovery even if attach_ts is fresh.
        fn make_mode1_skip_batch(
            keys: &[&str], counters: &[i64], ts: &[i64], attach: &[Option<i64>],
        ) -> RecordBatch {
            // key doubles as macaddr in this test — one column serving both roles.
            let fields = vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("bytes", DataType::Int64, true),
                Field::new("record_ts", DataType::Timestamp(TimeUnit::Second, None), true),
                Field::new("attach_ts", DataType::Int64, true),
            ];
            let arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
                Arc::new(StringArray::from(keys.to_vec())),
                Arc::new(Int64Array::from(counters.to_vec())),
                Arc::new(TimestampSecondArray::from(ts.to_vec())),
                Arc::new(Int64Array::from_iter(attach.iter().copied())),
            ];
            RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
        }
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["key".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(1_000_000.0),
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared, true,
        )
        .with_time_column(Some("record_ts".to_string()))
        // Mode 1 config
        .with_attach_time_recovery(
            true, Some("attach_ts".to_string()), TimeColumnUnit::Seconds, Some(120),
        )
        // Mode 1 + skip-list-only (no carrier column)
        .with_bsid_tracking(
            Some("key".to_string()), None,
            vec!["ffffffffffff".to_string()],
        );
        // Row for skip-listed terminal — attach fresh, rate under ceiling → would
        // normally accept in Mode 1, but skip list should block it.
        let out = lag.apply(
            &make_mode1_skip_batch(&["ffffffffffff"], &[500], &[1030], &[Some(1000)]),
            1030,
        ).unwrap();
        let d = out.column_by_name("bytes_delta").unwrap()
            .as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(d.value(0), 0,
            "skip-listed terminal in Mode 1 should have recovery blocked → delta 0");
    }

    #[test]
    fn test_mode2_track_only_without_mode1_is_error() {
        // track_column set alone (no Mode 1, no carrier_column) → falls
        // through to the "requires either Mode 1 or Mode 2" error.
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["bsid".to_string(), "macaddr".to_string(), "cid".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(1e6),
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared, true,
        )
        .with_time_column(Some("record_ts".to_string()))
        .with_attach_time_recovery(true, None, TimeColumnUnit::Seconds, Some(120))
        .with_bsid_tracking(Some("macaddr".to_string()), None, vec![]);
        let err = lag.apply(
            &make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000,
        ).unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("Mode 1") && msg.contains("Mode 2"),
            "expected error requiring either Mode 1 or Mode 2, got: {msg}"
        );
    }

    #[test]
    fn test_carrier_column_alone_is_error() {
        // carrier_column set without track_column → explicit error.
        let shared = Arc::new(DashMap::new());
        let lag = LagState::new_shared(
            vec!["bsid".to_string(), "macaddr".to_string(), "cid".to_string()],
            vec![
                LagColumnSpec {
                    source: "bytes".to_string(),
                    output: "bytes_delta".to_string(),
                    recovery_max_rate: Some(1e6),
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
                LagColumnSpec {
                    source: "record_ts".to_string(),
                    output: "record_ts_delta".to_string(),
                    recovery_max_rate: None,
                reset_recovery_max_rate: None,
                attach_recovery_max_rate: None,
                },
            ],
            shared, true,
        )
        .with_time_column(Some("record_ts".to_string()))
        .with_attach_time_recovery(true, None, TimeColumnUnit::Seconds, Some(120))
        .with_bsid_tracking(None, Some("bsid".to_string()), vec![]);
        let err = lag.apply(
            &make_track_batch(&["X"], &["AA"], &[7], &[100], &[1000]), 1000,
        ).unwrap_err();
        assert!(
            format!("{err}").contains("attach_recovery_carrier_column"),
            "expected error about carrier_column requiring track_column, got: {err}"
        );
    }
}
