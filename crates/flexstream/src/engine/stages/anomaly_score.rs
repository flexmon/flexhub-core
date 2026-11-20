//! `anomaly_score` stage — per-key statistical baselines on numeric columns, and
//! a score for how far each row departs from them.
//!
//! For every metric, each key (one or more columns: a vessel, a container) keeps
//! an exponentially weighted mean and variance of the metric. A row is scored
//! against its key's baseline *before* the baseline learns from it:
//!
//! - **z** — `(x − mean) / sd`, once the key has `min_history` samples;
//! - **CUSUM** (optional) — the one-sided cumulative sums of the standardised
//!   residual less a slack `k`: a slow drift that never makes a large z still
//!   accumulates, and fires when a sum reaches `h`;
//! - **peer z** (optional) — the same z against a baseline shared by a peer group
//!   (`peer.key`: e.g. every container on the same ship): a unit working harder
//!   than its neighbours in the same weather stands out even when the weather moves
//!   them all.
//!
//! Each test's score is `1 − 2^−(t/threshold)²` — 0.5 at the threshold, 0.94 at
//! twice it — for the direction(s) asked for; the row's score is the largest over
//! all tests and metrics, and the reason lists every test at or above 0.5
//! (`duty_pct:peer_z=+6.1; return_c:cusum_up=9.3`). A value beyond the threshold
//! is learned clipped to the threshold, so an anomaly does not instantly become
//! the new normal.
//!
//! Baselines decay in event time (`half_life`, with `time_column`) or per sample
//! (`half_life_samples`). Rows matching a metric's `skip_when` conditions are
//! neither scored nor learned for it (its outputs are null): `defrost`,
//! `power=false`, `nav_status!=under_way`; after a row matching `settle_when`, the
//! key's next `settle_rows` rows are skipped as well (a unit pulling down after a
//! power cut). Keys idle for `state_ttl` (event time) are forgotten.
//!
//! # Output
//! The input rows (all of them, or with `emit: anomalous` only those scoring at
//! least `min_score`) plus, per metric `m` (named `name`, default its column):
//! `m_z`, `m_cusum` (signed: the larger sum, negative for a downward drift) and
//! `m_peer_z` as enabled (Float64, null without enough history), then
//! `anomaly_score` (Float64, 0..1) and `anomaly_reason` (Utf8, empty when
//! normal) — both names configurable.
//!
//! ```yaml
//! - type: anomaly_score
//!   key: [container_id]
//!   time_column: sim_ts
//!   metrics:
//!     - column: duty_pct
//!       half_life: 24h
//!       peer: { key: [mmsi, cargo_class] }
//!       direction: up
//!       skip_when: [defrost, "power=false"]
//!     - column: spread_c
//!       cusum: { k: 0.5, h: 8 }
//! ```

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use arrow::array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

use crate::config::pipeline::parse_duration_secs;
use crate::engine::stage::{Stage, StageBatch, StageContext};

/// Which departures count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    #[default]
    Both,
    Up,
    Down,
}

/// Which rows go downstream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EmitMode {
    #[default]
    All,
    Anomalous,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CusumSpec {
    /// Slack, in standard deviations: drift smaller than this never accumulates.
    #[serde(default = "default_cusum_k")]
    pub k: f64,
    /// Decision threshold, in standard deviations (score 0.5 here).
    #[serde(default = "default_cusum_h")]
    pub h: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PeerSpec {
    /// Columns naming the peer group.
    pub key: Vec<String>,
    /// The group's baseline decays per sample.
    #[serde(default = "default_peer_half_life_samples")]
    pub half_life_samples: f64,
    /// Samples the group needs before it scores.
    #[serde(default = "default_peer_min_history")]
    pub min_history: u32,
    /// Threshold for the peer z (defaults to the metric's).
    #[serde(default)]
    pub z_threshold: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetricSpec {
    pub column: String,
    /// Output prefix (default: the column name).
    #[serde(default)]
    pub name: Option<String>,
    /// Baseline half-life in event time ("24h"); needs `time_column`.
    #[serde(default)]
    pub half_life: Option<String>,
    /// Baseline half-life in samples, without `half_life`.
    #[serde(default = "default_half_life_samples")]
    pub half_life_samples: f64,
    #[serde(default = "default_min_history")]
    pub min_history: u32,
    #[serde(default = "default_z_threshold")]
    pub z_threshold: f64,
    #[serde(default)]
    pub direction: Direction,
    /// Floor on the standard deviation, in the metric's units (a quiet signal's
    /// tiny noise would otherwise make every wobble a large z).
    #[serde(default = "default_min_sd")]
    pub min_sd: f64,
    #[serde(default)]
    pub cusum: Option<CusumSpec>,
    #[serde(default)]
    pub peer: Option<PeerSpec>,
    /// `col` (true), `!col`, `col=value`, `col!=value`: rows matching any are skipped.
    #[serde(default)]
    pub skip_when: Vec<String>,
    /// After a row matching any of these (same syntax), the key's next
    /// `settle_rows` rows are skipped too: a unit recovering from a power cut.
    #[serde(default)]
    pub settle_when: Vec<String>,
    #[serde(default)]
    pub settle_rows: u32,
}

/// Config block for the `anomaly_score` stage (deserialized from YAML).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AnomalyScoreConfig {
    /// Columns naming the key (entity) each baseline belongs to.
    pub key: Vec<String>,
    /// Event time, epoch seconds (milliseconds are detected); orders a batch's
    /// rows, drives `half_life` and `state_ttl`.
    #[serde(default)]
    pub time_column: Option<String>,
    pub metrics: Vec<MetricSpec>,
    #[serde(default = "default_score_column")]
    pub score_column: String,
    #[serde(default = "default_reason_column")]
    pub reason_column: String,
    #[serde(default)]
    pub emit: EmitMode,
    /// With `emit: anomalous`, rows scoring below this are dropped.
    #[serde(default = "default_min_score")]
    pub min_score: f64,
    /// Keys idle this long (event time) are forgotten.
    #[serde(default = "default_state_ttl")]
    pub state_ttl: String,
}

fn default_cusum_k() -> f64 { 0.5 }
fn default_cusum_h() -> f64 { 8.0 }
fn default_peer_half_life_samples() -> f64 { 200.0 }
fn default_peer_min_history() -> u32 { 30 }
fn default_half_life_samples() -> f64 { 50.0 }
fn default_min_history() -> u32 { 10 }
fn default_z_threshold() -> f64 { 4.0 }
fn default_min_sd() -> f64 { 1e-6 }
fn default_score_column() -> String { "anomaly_score".to_string() }
fn default_reason_column() -> String { "anomaly_reason".to_string() }
fn default_min_score() -> f64 { 0.5 }
fn default_state_ttl() -> String { "48h".to_string() }

/// Score of a test statistic against its threshold: 0.5 at the threshold.
pub fn test_score(t: f64, threshold: f64) -> f64 {
    if !t.is_finite() || t <= 0.0 || threshold <= 0.0 {
        return 0.0;
    }
    1.0 - (-(t / threshold).powi(2)).exp2()
}

/// An exponentially weighted mean and variance (Welford until `warm` samples).
#[derive(Debug, Clone, Copy, Default)]
pub struct Ewm {
    pub n: u32,
    pub mean: f64,
    pub var: f64,
}

impl Ewm {
    /// z of `x` against the baseline (None before `min_history` samples).
    pub fn z(&self, x: f64, min_history: u32, min_sd: f64) -> Option<f64> {
        (self.n >= min_history.max(2)).then(|| (x - self.mean) / self.var.sqrt().max(min_sd))
    }

    /// Learn `x` with weight `alpha` (an equal-weight average while young).
    pub fn update(&mut self, x: f64, alpha: f64) {
        self.n = self.n.saturating_add(1);
        let a = alpha.max(1.0 / self.n as f64);
        let d = x - self.mean;
        self.mean += a * d;
        self.var = (1.0 - a) * (self.var + a * d * d);
    }
}

/// One-sided cumulative sums of the standardised residual.
#[derive(Debug, Clone, Copy, Default)]
struct Cusum {
    up: f64,
    down: f64,
}

#[derive(Debug, Clone, Default)]
struct KeyState {
    last_t: i64,
    metrics: Vec<(Ewm, Cusum)>,
    /// Rows still to skip per metric (settling).
    settle: Vec<u32>,
}

#[derive(Default)]
struct State {
    keys: HashMap<String, KeyState>,
    /// (metric index, peer key) → baseline.
    peers: HashMap<(usize, String), (Ewm, i64)>,
    max_t: i64,
    last_evict_t: i64,
}

/// A parsed `skip_when` condition.
#[derive(Debug, Clone)]
struct Condition {
    column: String,
    value: String,
    equal: bool,
}

impl Condition {
    fn parse(s: &str) -> Self {
        let s = s.trim();
        if let Some((c, v)) = s.split_once("!=") {
            Self { column: c.trim().into(), value: v.trim().into(), equal: false }
        } else if let Some((c, v)) = s.split_once('=') {
            Self { column: c.trim().into(), value: v.trim().into(), equal: true }
        } else if let Some(c) = s.strip_prefix('!') {
            Self { column: c.trim().into(), value: "true".into(), equal: false }
        } else {
            Self { column: s.into(), value: "true".into(), equal: true }
        }
    }
}

struct Metric {
    spec: MetricSpec,
    name: String,
    half_life_secs: Option<f64>,
    skip: Vec<Condition>,
    settle: Vec<Condition>,
}

impl Metric {
    fn alpha(&self, dt: Option<i64>) -> f64 {
        match (self.half_life_secs, dt) {
            (Some(hl), Some(dt)) if dt > 0 => 1.0 - (-(dt as f64) / hl).exp2(),
            _ => 1.0 - (-1.0 / self.spec.half_life_samples.max(1.0)).exp2(),
        }
    }
}

pub struct AnomalyScoreStage {
    cfg: AnomalyScoreConfig,
    metrics: Vec<Metric>,
    ttl_secs: i64,
    state: Mutex<State>,
}

/// A column cast to strings (nulls empty).
fn str_col(batch: &RecordBatch, name: &str) -> Result<StringArray> {
    let col = batch.column_by_name(name).with_context(|| {
        format!(
            "[AnomalyScore] column '{name}' not found. Available: {:?}",
            batch.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
        )
    })?;
    let cast = arrow::compute::cast(col, &DataType::Utf8).with_context(|| format!("[AnomalyScore] column '{name}' cannot be read as text"))?;
    Ok(cast.as_any().downcast_ref::<StringArray>().expect("cast to Utf8").clone())
}

fn f64_col(batch: &RecordBatch, name: &str) -> Result<Float64Array> {
    let col = batch.column_by_name(name).with_context(|| format!("[AnomalyScore] column '{name}' not found"))?;
    let cast = arrow::compute::cast(col, &DataType::Float64).with_context(|| format!("[AnomalyScore] column '{name}' is not numeric"))?;
    Ok(cast.as_any().downcast_ref::<Float64Array>().expect("cast to Float64").clone())
}

/// Per-row keys joined from several columns.
fn keys(batch: &RecordBatch, cols: &[String]) -> Result<Vec<String>> {
    let arrays = cols.iter().map(|c| str_col(batch, c)).collect::<Result<Vec<_>>>()?;
    Ok((0..batch.num_rows())
        .map(|r| {
            let mut k = String::new();
            for (i, a) in arrays.iter().enumerate() {
                if i > 0 {
                    k.push('\u{1f}');
                }
                if a.is_valid(r) {
                    k.push_str(a.value(r));
                }
            }
            k
        })
        .collect())
}

/// Epoch seconds (milliseconds detected and divided).
pub(crate) fn epoch_secs(v: i64) -> i64 {
    if v.abs() > 100_000_000_000 {
        v / 1000
    } else {
        v
    }
}

impl AnomalyScoreStage {
    pub fn new(cfg: &AnomalyScoreConfig) -> Result<Self> {
        if cfg.key.is_empty() {
            bail!("anomaly_score: `key` needs at least one column");
        }
        if cfg.metrics.is_empty() {
            bail!("anomaly_score: `metrics` is empty");
        }
        let mut metrics = Vec::new();
        for m in &cfg.metrics {
            if m.half_life.is_some() && cfg.time_column.is_none() {
                bail!("anomaly_score: metric '{}' has a `half_life` but the stage has no `time_column`", m.column);
            }
            metrics.push(Metric {
                name: m.name.clone().unwrap_or_else(|| m.column.clone()),
                half_life_secs: m.half_life.as_deref().map(|h| parse_duration_secs(h).max(1) as f64),
                skip: m.skip_when.iter().map(|s| Condition::parse(s)).collect(),
                settle: m.settle_when.iter().map(|s| Condition::parse(s)).collect(),
                spec: m.clone(),
            });
        }
        Ok(Self { cfg: cfg.clone(), metrics, ttl_secs: parse_duration_secs(&cfg.state_ttl) as i64, state: Mutex::new(State::default()) })
    }

    /// Keys with a baseline now.
    pub fn keys_tracked(&self) -> usize {
        self.state.lock().map(|s| s.keys.len()).unwrap_or(0)
    }

    fn score_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let n = batch.num_rows();
        let key = keys(batch, &self.cfg.key)?;
        let times: Option<Vec<Option<i64>>> = match &self.cfg.time_column {
            Some(c) => {
                let a = batch.column_by_name(c).with_context(|| format!("[AnomalyScore] time column '{c}' not found"))?;
                let a = arrow::compute::cast(a, &DataType::Int64).with_context(|| format!("[AnomalyScore] time column '{c}' is not an integer"))?;
                let a = a.as_any().downcast_ref::<Int64Array>().expect("cast to Int64");
                Some((0..n).map(|r| a.is_valid(r).then(|| epoch_secs(a.value(r)))).collect())
            }
            None => None,
        };
        // Process rows in event-time order (stable), output in input order.
        let mut order: Vec<usize> = (0..n).collect();
        if let Some(t) = &times {
            order.sort_by_key(|&r| t[r].unwrap_or(i64::MIN));
        }

        struct MetricInput {
            values: Float64Array,
            skip: Vec<bool>,
            settle: Vec<bool>,
            peer_keys: Option<Vec<String>>,
        }
        let matching = |conds: &[Condition]| -> Result<Vec<bool>> {
            let mut hit = vec![false; n];
            for c in conds {
                let col = str_col(batch, &c.column)?;
                for (r, h) in hit.iter_mut().enumerate() {
                    let v = if col.is_valid(r) { col.value(r) } else { "" };
                    if (v == c.value) == c.equal {
                        *h = true;
                    }
                }
            }
            Ok(hit)
        };
        let mut inputs = Vec::with_capacity(self.metrics.len());
        for m in &self.metrics {
            let values = f64_col(batch, &m.spec.column)?;
            let skip = matching(&m.skip)?;
            let settle = matching(&m.settle)?;
            let peer_keys = m.spec.peer.as_ref().map(|p| keys(batch, &p.key)).transpose()?;
            inputs.push(MetricInput { values, skip, settle, peer_keys });
        }

        let nm = self.metrics.len();
        let mut z_out: Vec<Vec<Option<f64>>> = vec![vec![None; n]; nm];
        let mut cusum_out: Vec<Vec<Option<f64>>> = vec![vec![None; n]; nm];
        let mut peer_out: Vec<Vec<Option<f64>>> = vec![vec![None; n]; nm];
        let mut score = vec![0.0f64; n];
        let mut reasons: Vec<String> = vec![String::new(); n];

        let mut st = self.state.lock().map_err(|_| anyhow::anyhow!("anomaly_score state poisoned"))?;
        let st = &mut *st;
        for &r in &order {
            let t = times.as_ref().and_then(|t| t[r]);
            if let Some(t) = t {
                st.max_t = st.max_t.max(t);
            }
            let ks = st.keys.entry(key[r].clone()).or_insert_with(|| KeyState {
                last_t: t.unwrap_or(0),
                metrics: vec![(Ewm::default(), Cusum::default()); nm],
                settle: vec![0; nm],
            });
            let dt = t.map(|t| t - ks.last_t);
            if let Some(t) = t {
                ks.last_t = ks.last_t.max(t);
            }
            for (i, m) in self.metrics.iter().enumerate() {
                let input = &inputs[i];
                if input.settle[r] {
                    ks.settle[i] = m.spec.settle_rows;
                } else if ks.settle[i] > 0 {
                    ks.settle[i] -= 1;
                    continue;
                }
                if input.skip[r] || !input.values.is_valid(r) {
                    continue;
                }
                let x = input.values.value(r);
                if !x.is_finite() {
                    continue;
                }
                let spec = &m.spec;
                let thr = spec.z_threshold;
                let dir = |z: f64| match spec.direction {
                    Direction::Both => z.abs(),
                    Direction::Up => z.max(0.0),
                    Direction::Down => (-z).max(0.0),
                };
                let mut add = |s: f64, what: String| {
                    if s > score[r] {
                        score[r] = s;
                    }
                    if s >= 0.5 {
                        if !reasons[r].is_empty() {
                            reasons[r].push_str("; ");
                        }
                        reasons[r].push_str(&what);
                    }
                };

                // Own baseline: z, CUSUM, then learn (clipped).
                let (ewm, cusum) = &mut ks.metrics[i];
                if let Some(z) = ewm.z(x, spec.min_history, spec.min_sd) {
                    z_out[i][r] = Some(z);
                    add(test_score(dir(z), thr), format!("{}:z={z:+.1}", m.name));
                    if let Some(c) = &spec.cusum {
                        let zc = z.clamp(-2.0 * thr, 2.0 * thr);
                        cusum.up = (cusum.up + zc - c.k).clamp(0.0, 3.0 * c.h);
                        cusum.down = (cusum.down - zc - c.k).clamp(0.0, 3.0 * c.h);
                        let signed = if cusum.up >= cusum.down { cusum.up } else { -cusum.down };
                        cusum_out[i][r] = Some(signed);
                        let (up, down) = match spec.direction {
                            Direction::Both => (cusum.up, cusum.down),
                            Direction::Up => (cusum.up, 0.0),
                            Direction::Down => (0.0, cusum.down),
                        };
                        if up >= down {
                            add(test_score(up, c.h), format!("{}:cusum_up={up:.1}", m.name));
                        } else {
                            add(test_score(down, c.h), format!("{}:cusum_down={down:.1}", m.name));
                        }
                    }
                    let sd = ewm.var.sqrt().max(spec.min_sd);
                    let learn = x.clamp(ewm.mean - thr * sd, ewm.mean + thr * sd);
                    ewm.update(learn, m.alpha(dt));
                } else {
                    ewm.update(x, m.alpha(dt));
                }

                // Peer baseline.
                if let (Some(p), Some(pk)) = (&spec.peer, &input.peer_keys) {
                    let (pe, pt) = st.peers.entry((i, pk[r].clone())).or_default();
                    if let Some(t) = t {
                        *pt = (*pt).max(t);
                    }
                    let pthr = p.z_threshold.unwrap_or(thr);
                    let alpha = 1.0 - (-1.0 / p.half_life_samples.max(1.0)).exp2();
                    if let Some(z) = pe.z(x, p.min_history, spec.min_sd) {
                        peer_out[i][r] = Some(z);
                        add(test_score(dir(z), pthr), format!("{}:peer_z={z:+.1}", m.name));
                        let sd = pe.var.sqrt().max(spec.min_sd);
                        pe.update(x.clamp(pe.mean - pthr * sd, pe.mean + pthr * sd), alpha);
                    } else {
                        pe.update(x, alpha);
                    }
                }
            }
        }

        // Forget idle keys now and then.
        if times.is_some() && self.ttl_secs > 0 && st.max_t - st.last_evict_t >= (self.ttl_secs / 10).max(60) {
            let cutoff = st.max_t - self.ttl_secs;
            let before = st.keys.len();
            st.keys.retain(|_, k| k.last_t >= cutoff);
            st.peers.retain(|_, (_, t)| *t >= cutoff || *t == 0);
            st.last_evict_t = st.max_t;
            if st.keys.len() < before {
                debug!(evicted = before - st.keys.len(), kept = st.keys.len(), "[AnomalyScore] idle keys forgotten");
            }
        }

        // Output columns.
        let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        for (i, m) in self.metrics.iter().enumerate() {
            fields.push(Arc::new(Field::new(format!("{}_z", m.name), DataType::Float64, true)));
            columns.push(Arc::new(Float64Array::from(std::mem::take(&mut z_out[i]))));
            if m.spec.cusum.is_some() {
                fields.push(Arc::new(Field::new(format!("{}_cusum", m.name), DataType::Float64, true)));
                columns.push(Arc::new(Float64Array::from(std::mem::take(&mut cusum_out[i]))));
            }
            if m.spec.peer.is_some() {
                fields.push(Arc::new(Field::new(format!("{}_peer_z", m.name), DataType::Float64, true)));
                columns.push(Arc::new(Float64Array::from(std::mem::take(&mut peer_out[i]))));
            }
        }
        fields.push(Arc::new(Field::new(&self.cfg.score_column, DataType::Float64, false)));
        columns.push(Arc::new(Float64Array::from(score.clone())));
        fields.push(Arc::new(Field::new(&self.cfg.reason_column, DataType::Utf8, false)));
        columns.push(Arc::new(StringArray::from(reasons)));
        let out = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).context("[AnomalyScore] building output batch")?;
        if self.cfg.emit == EmitMode::Anomalous {
            let keep = BooleanArray::from(score.iter().map(|s| *s >= self.cfg.min_score).collect::<Vec<_>>());
            return arrow::compute::filter_record_batch(&out, &keep).context("[AnomalyScore] filtering rows");
        }
        Ok(out)
    }
}

#[async_trait]
impl Stage for AnomalyScoreStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        if input.num_rows() == 0 {
            return Ok(vec![]);
        }
        let out = self.score_batch(&input.batch)?;
        if out.num_rows() == 0 {
            return Ok(vec![]);
        }
        Ok(vec![StageBatch { batch: out, ..input }])
    }

    fn name(&self) -> &str {
        "anomaly_score"
    }

    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        info!(
            key = ?self.cfg.key,
            metrics = ?self.metrics.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(),
            emit = ?self.cfg.emit,
            "[AnomalyScore] initialised"
        );
        Ok(())
    }
}
