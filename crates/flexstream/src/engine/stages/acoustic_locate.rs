//! `acoustic_locate` stage — locates and tracks sound sources (drones, missiles,
//! vehicles, gunfire) from the detections of many fixed acoustic sensors.
//!
//! A sensor reports when it heard a sound event (its GNSS-disciplined clock), how
//! loud it was, its dominant frequency and what its classifier thinks it is — never
//! where the source is. Sound travels at a known speed, so the same event reaches
//! sensors at different times: the differences of arrival (TDOA) of four or more
//! sensors fix the source in 3D, and the fixes of successive events make a track.
//!
//! # Input columns (one row per detection)
//! | column | type | meaning |
//! |---|---|---|
//! | `sensor_id` | string | the sensor — one detection per sensor per event |
//! | `event_ts` | int64 | epoch seconds the detection arrived (milliseconds are detected and divided) |
//! | `arrival_ms` | int64 | when the sound reached the sensor, ms on a clock all sensors share (any epoch) |
//! | `lat`, `lon` | float | the sensor's position, degrees |
//! | `snr_db` | float, optional | signal-to-noise: weights the arrival time (default 10 dB) |
//! | `level_db` | float, optional | received level (passed to `contacts`) |
//! | `freq_hz` | float, optional | dominant frequency (Doppler-shifted) |
//! | `class_drone`, `class_missile` | float, optional | the sensor's classifier |
//!
//! `arrival_ms` is the physical time of the sound and need not be wall time: a
//! simulation running faster than real time stamps it in simulated milliseconds.
//! Positions are on a spherical Earth (Earth-centred metres): each fix is solved in
//! an east-north-up frame at its first sensor, exact over any baseline.
//!
//! # Per slot
//! Rows are bucketed by `event_ts` into slots of `slot` seconds. A slot closes once
//! a detection `lateness` seconds past its end has been seen (event time); sound
//! from one event reaches distant sensors seconds after near ones, so `lateness`
//! must cover the spread (max baseline ÷ sound speed, in event-time seconds).
//! Detections for a closed slot are dropped and counted
//! (`flexstream_warnings_total{category="acoustic_locate_late"}`). Closing a slot:
//!
//! 0. **Following tracks.** Each track — confirmed, or tentative with two fixes or
//!    a Doppler velocity —
//!    first claims its own sound events: for every unassigned detection within
//!    hearing range of the track, the emission time it implies if the sound came
//!    from the track's predicted position. One event's detections imply the same
//!    time (within the track's uncertainty ÷ c, at most 0.4 s); other sources'
//!    scatter. A cluster is refined (outliers dropped) and, with `follow_min_sensors`
//!    sensors fitting (or one fewer whose Doppler velocity agrees with the track's
//!    within 30 m/s), no misses to speak of and a fit to the track, becomes its fix. In a dense stream of sources this is what keeps events apart: tracked
//!    sources take their own detections before any are combined blind.
//! 1. **Association.** Each unassigned detection of the slot, earliest first,
//!    seeds an event: candidates are other sensors' unassigned detections within
//!    `max_baseline_m` whose arrival differs by no more than their distance from
//!    the seed allows (`|Δt| ≤ d / c + 0.3 s`), with a compatible class. Minimal
//!    sets of the seed and three candidates (closest in time and in space first)
//!    give closed-form solutions (linearised TDOA: position and range to the
//!    seed); each gathers the candidates whose arrival fits within `residual_ms`
//!    (one per sensor) and that agree with the others on the source's level
//!    (`level_tol_db`, after spreading and absorption) and frequency (`freq_tol`,
//!    Doppler).
//!    Minimal sets come from the six sensors nearest the seed (each with its
//!    plausible detections), so the right combination is always tried. A set
//!    scores its inliers less `miss_weight` per *miss*: a working sensor (heard
//!    from within `known_window_s`) within `miss_radius_m` of the source that heard
//!    nothing at the time the sound would have reached it — a phantom solution
//!    built from several events' detections has misses, a real source has none.
//!    The best score wins. Detections from other events, false alarms and sensors
//!    whose clock has drifted do not fit.
//! 2. **Fix.** The best set is refined by weighted least squares — position in 3D
//!    and emission time; weight `1 / σ²`, σ = `timing_ms` + `timing_snr_ms` ×
//!    10^(−SNR/20) — and re-gathered. Four sensors fix x, y, z and the emission
//!    time exactly — any four arrivals fit, so such a fix cannot be checked. In a
//!    dense stream of sources a blind fix is kept only when its Doppler shifts fit
//!    one source moving at 15 m/s or more (`doppler_min_sensors`, 5; 4 is allowed,
//!    the fit then to 0.5 %, but such fixes are ghosts too often; a phantom —
//!    several events' detections that happen to fit a point — has the frequencies
//!    of several sources and does not), or it has `min_sensors` (10). Only those
//!    start and confirm tracks. With `allow_3_sensor`, smaller
//!    blind fixes (three sensors solved at `assumed_alt_m`) may extend confirmed
//!    tracks. The 1σ position error comes
//!    from the solution's covariance (the sensors' geometry).
//! 3. **Tracks.** Fixes, in emission order, update a constant-velocity Kalman filter
//!    per track (Earth-centred; white acceleration `track.accel_ms2`): a fix joins
//!    the track it fits best within `track.gate_sigma` (and `track.gate_m`), and no
//!    track takes two fixes closer than `track.min_interval_s`. An unmatched
//!    verified fix (not within 500 m of a confirmed track) starts a tentative track — with the horizontal velocity its
//!    detections' Doppler shifts give (1/f = 1/f0 − v·u/(c·f0), five frequencies),
//!    so it can be followed from its first fix; `track.confirm_fixes` verified fixes
//!    confirm it, one of them with five sensors or more. With `emit_tentative` a
//!    tentative track with a Doppler velocity (or two fixes) is emitted too, as
//!    `tentative`, while its last fix is under `track.extrapolate_s` old — a threat
//!    shows as soon as it is first located, firm once confirmed. A confirmed track coasts after `track.coast_s` without a fix and is
//!    dropped after `track.drop_s`; a tentative one after `track.tentative_drop_s`.
//!    Its reported position is extrapolated at most `track.extrapolate_s` past its
//!    last fix: a source that is shot down stops.
//!    Two tracks within 400 m and 25 m/s of each other are one source: the one with
//!    fewer fixes is dropped.
//! 4. **Class.** `missile` when the track is faster than `classify.missile_speed_ms`
//!    or its detections vote jet; otherwise `decoy` when the source frequency (the
//!    detections' frequency with the track's Doppler shift removed, median) is at
//!    least `classify.decoy_f0_hz`; otherwise `drone`.
//! 5. **Prediction.** With `targets` (named points), the target the track is flying
//!    towards — the one closest to its heading within `cone_deg` — and the time to
//!    reach it at its speed.
//!
//! # Outputs
//! `outputs:` selects the tables emitted per closed slot; with one entry the batch
//! is unnamed, with more they are named `tracks`, `contacts`, `fixes`.
//!
//! **tracks** — one row per confirmed track (and tentative, with `emit_tentative`): `event_ts` (slot start), `sim_ts`
//! (the time of the position, seconds on the arrival clock: the newest fix of the
//! slot, the track predicted to it), `track_id`, `lat`, `lon`, `alt_m`, `sigma_m`
//! (horizontal 1σ), `speed_kmh`, `heading_deg`, `class`, `class_id` (1 drone,
//! 2 decoy, 3 missile), `state` (`tracking` | `coasting` | `tentative` |
//! `dropped` — one last row when a track stops being shown, as readers hold its
//! last value), `state_id` (`class_id` while tracking, 4 coasting, 5 tentative,
//! 0 dropped), `sensors` (of its last fix), `fixes`, `age_s`
//! (since its last fix), `f0_hz` (NaN until known), `predicted_target` (empty if
//! none), `eta_s` (NaN if none), `track_hue`
//! (1..`hues`, a stable colour index).
//!
//! **contacts** — one row per sensor whose detection located a shown track in the
//! slot (its strongest), and one with `track_hue` 0 (`track_id` empty) when it
//! stops — readers hold a sensor's last value, so the halo must be cleared:
//! `event_ts`, `sensor_id`, `lat`, `lon`, `track_id`, `track_hue`, `class_id`,
//! `level_db`, `snr_db`.
//!
//! **fixes** — one row per fix: `event_ts`, `sim_ts` (emission time), `lat`, `lon`,
//! `alt_m`, `sigma_m`, `alt_sigma_m`, `sensors`, `residual_ms`, `dims` (3, or 2 for
//! a three-sensor fix), `track_id` (empty if it joined no track), `followed` (found
//! by following its track, step 0).
//!
//! The same detections give the same tracks: the stage is deterministic.
//!
//! # YAML Configuration
//! ```yaml
//! - type: acoustic_locate
//!   slot: 1s
//!   lateness: 8s                  # event-time spread of one sound across the network
//!   sound_speed_ms: 337.5         # night air ≈ 10 °C (331.3 + 0.606 × °C)
//!   max_baseline_m: 20000         # sensors further apart never hear the same event
//!   min_sensors: 10               # a blind fix kept on its sensor count alone ...
//!   doppler_min_sensors: 5        # ... or on this many whose Doppler fits one moving source
//!   follow_min_sensors: 6         # a fix found by following its track
//!   allow_3_sensor: false
//!   assumed_alt_m: 500
//!   residual_ms: 60               # arrival-time fit gate (timing + unmodelled wind)
//!   timing_ms: 10
//!   timing_snr_ms: 50
//!   max_alt_m: 4000
//!   sensor_height_m: 4            # poles and rooftops
//!   level_tol_db: 6               # one event's inliers agree on source level ...
//!   absorption_db_per_km: 1       #   (received level + spreading + absorption) ...
//!   freq_tol: 0.35                # ... and frequency (Doppler), else they are not one event
//!   miss_radius_m: 2500           # working sensors this close to a source hear it ...
//!   miss_weight: 0.7              # ... each that did not costs a hypothesis this many inliers
//!   known_window_s: 600           # "working": reported within this much event time
//!   track: { gate_sigma: 4, gate_m: 4000, accel_ms2: 3, confirm_fixes: 2,
//!            min_interval_s: 2, coast_s: 20, extrapolate_s: 10, drop_s: 40,
//!            tentative_drop_s: 30, max_speed_ms: 340 }
//!   classify: { missile_speed_ms: 110, decoy_f0_hz: 135 }
//!   targets: /etc/flexstream/skywatch/targets.geojson   # Point features with a `name`
//!   # or: targets: [{ name: Kyiv, lat: 50.45, lon: 30.52 }]
//!   cone_deg: 30
//!   emit_tentative: true          # tentative tracks too (state tentative)
//!   hues: 12
//!   outputs: [tracks, contacts]   # tracks | contacts | fixes
//! ```

use anyhow::{bail, Context, Result};
use arrow::array::{Array, ArrayRef, Float64Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tracing::{debug, info, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

const R_EARTH_M: f64 = 6_371_008.8;
/// Cell of the detection grid used to find candidates, degrees.
const CELL_DEG: f64 = 0.1;

// ─── Config ───────────────────────────────────────────────────────────────────

/// Table an `acoustic_locate` stage emits per closed slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LocateOutput {
    Tracks,
    Contacts,
    Fixes,
}

impl LocateOutput {
    fn table_name(self) -> &'static str {
        match self {
            Self::Tracks => "tracks",
            Self::Contacts => "contacts",
            Self::Fixes => "fixes",
        }
    }
}

/// Tracker settings (times in seconds of the arrival clock).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TrackConfig {
    #[serde(default = "default_gate_sigma")]
    pub gate_sigma: f64,
    #[serde(default = "default_gate_m")]
    pub gate_m: f64,
    #[serde(default = "default_accel")]
    pub accel_ms2: f64,
    #[serde(default = "default_confirm_fixes")]
    pub confirm_fixes: usize,
    #[serde(default = "default_min_interval")]
    pub min_interval_s: f64,
    #[serde(default = "default_coast")]
    pub coast_s: f64,
    /// A track's reported position is extrapolated at most this far past its last
    /// fix (a source shot down stops; its track should not fly on).
    #[serde(default = "default_extrapolate")]
    pub extrapolate_s: f64,
    #[serde(default = "default_drop")]
    pub drop_s: f64,
    #[serde(default = "default_tentative_drop")]
    pub tentative_drop_s: f64,
    #[serde(default = "default_max_speed")]
    pub max_speed_ms: f64,
}

impl Default for TrackConfig {
    fn default() -> Self {
        serde_yaml::from_str("{}").expect("all fields have defaults")
    }
}

/// Class rules.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClassifyConfig {
    #[serde(default = "default_missile_speed")]
    pub missile_speed_ms: f64,
    #[serde(default = "default_decoy_f0")]
    pub decoy_f0_hz: f64,
}

impl Default for ClassifyConfig {
    fn default() -> Self {
        serde_yaml::from_str("{}").expect("all fields have defaults")
    }
}

/// A named point a track may be heading for.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TargetSpec {
    pub name: String,
    pub lat: f64,
    pub lon: f64,
}

/// `targets:` — a GeoJSON file of Point features with a `name`, or a list.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum TargetsConfig {
    Path(String),
    List(Vec<TargetSpec>),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AcousticLocateConfig {
    #[serde(default = "default_slot")]
    pub slot: String,
    #[serde(default = "default_lateness")]
    pub lateness: String,
    #[serde(default = "default_sound_speed")]
    pub sound_speed_ms: f64,
    #[serde(default = "default_max_baseline")]
    pub max_baseline_m: f64,
    /// Sensors a blind fix needs to be kept on its own (no Doppler check).
    #[serde(default = "default_min_sensors")]
    pub min_sensors: usize,
    /// Sensors a blind fix needs when its Doppler shifts fit one moving source.
    #[serde(default = "default_doppler_min_sensors")]
    pub doppler_min_sensors: usize,
    /// Sensors a fix found by following a track needs (the track's prediction is a
    /// check of its own, so fewer than `min_sensors`).
    #[serde(default = "default_follow_min_sensors")]
    pub follow_min_sensors: usize,
    #[serde(default)]
    pub allow_3_sensor: bool,
    #[serde(default = "default_assumed_alt")]
    pub assumed_alt_m: f64,
    #[serde(default = "default_residual_ms")]
    pub residual_ms: f64,
    #[serde(default = "default_timing_ms")]
    pub timing_ms: f64,
    #[serde(default = "default_timing_snr_ms")]
    pub timing_snr_ms: f64,
    #[serde(default = "default_max_alt")]
    pub max_alt_m: f64,
    /// Inliers of one event agree on the source level (received level, or SNR, plus
    /// spherical spreading 20·log10(d)) within this many dB of their median.
    #[serde(default = "default_level_tol")]
    pub level_tol_db: f64,
    /// ... and on frequency within this fraction of their median (Doppler: a drone at
    /// 50 m/s shifts ±15 %; a jet's tolerance is three times this).
    #[serde(default = "default_freq_tol")]
    pub freq_tol: f64,
    /// Air absorption assumed in the source-level check, dB per km.
    #[serde(default = "default_absorption")]
    pub absorption_db_per_km: f64,
    /// Negative evidence: a working sensor (one heard from in the last
    /// `known_window_s` of event time) this close to a source hears it — a hypothesis
    /// loses `miss_weight` inliers' worth per such sensor that heard nothing then.
    #[serde(default = "default_miss_radius")]
    pub miss_radius_m: f64,
    #[serde(default = "default_miss_weight")]
    pub miss_weight: f64,
    #[serde(default = "default_known_window")]
    pub known_window_s: i64,
    /// Height of the sensors above the ground (poles, rooftops), metres.
    #[serde(default = "default_sensor_height")]
    pub sensor_height_m: f64,
    #[serde(default)]
    pub track: TrackConfig,
    #[serde(default)]
    pub classify: ClassifyConfig,
    #[serde(default)]
    pub targets: Option<TargetsConfig>,
    #[serde(default = "default_cone")]
    pub cone_deg: f64,
    /// Emit tentative tracks too (`state: tentative`), not only confirmed ones.
    #[serde(default = "default_true")]
    pub emit_tentative: bool,
    #[serde(default = "default_hues")]
    pub hues: u32,
    #[serde(default = "default_outputs")]
    pub outputs: Vec<LocateOutput>,
    #[serde(default = "default_max_open_slots")]
    pub max_open_slots: usize,
}

impl Default for AcousticLocateConfig {
    fn default() -> Self {
        serde_yaml::from_str("{}").expect("all fields have defaults")
    }
}

fn default_slot() -> String { "1s".to_string() }
fn default_lateness() -> String { "8s".to_string() }
fn default_sound_speed() -> f64 { 337.5 }
fn default_max_baseline() -> f64 { 20_000.0 }
fn default_min_sensors() -> usize { 10 }
fn default_doppler_min_sensors() -> usize { 5 }
fn default_follow_min_sensors() -> usize { 6 }
fn default_true() -> bool { true }
fn default_assumed_alt() -> f64 { 500.0 }
fn default_residual_ms() -> f64 { 60.0 }
fn default_timing_ms() -> f64 { 10.0 }
fn default_timing_snr_ms() -> f64 { 50.0 }
fn default_max_alt() -> f64 { 4000.0 }
fn default_sensor_height() -> f64 { 4.0 }
fn default_level_tol() -> f64 { 6.0 }
fn default_absorption() -> f64 { 1.0 }
fn default_miss_radius() -> f64 { 2500.0 }
fn default_miss_weight() -> f64 { 0.7 }
fn default_known_window() -> i64 { 600 }
fn default_freq_tol() -> f64 { 0.35 }
fn default_gate_sigma() -> f64 { 4.0 }
fn default_gate_m() -> f64 { 4000.0 }
fn default_accel() -> f64 { 3.0 }
fn default_confirm_fixes() -> usize { 2 }
fn default_min_interval() -> f64 { 2.0 }
fn default_coast() -> f64 { 20.0 }
fn default_drop() -> f64 { 40.0 }
fn default_extrapolate() -> f64 { 10.0 }
fn default_tentative_drop() -> f64 { 30.0 }
fn default_max_speed() -> f64 { 340.0 }
fn default_missile_speed() -> f64 { 110.0 }
fn default_decoy_f0() -> f64 { 135.0 }
fn default_cone() -> f64 { 30.0 }
fn default_hues() -> u32 { 12 }
fn default_outputs() -> Vec<LocateOutput> { vec![LocateOutput::Tracks] }
fn default_max_open_slots() -> usize { 32 }

// ─── Geometry ─────────────────────────────────────────────────────────────────

type V3 = [f64; 3];

fn ecef(lat: f64, lon: f64, alt: f64) -> V3 {
    let (la, lo) = (lat.to_radians(), lon.to_radians());
    let r = R_EARTH_M + alt;
    [r * la.cos() * lo.cos(), r * la.cos() * lo.sin(), r * la.sin()]
}

fn to_lla(p: V3) -> (f64, f64, f64) {
    let r = norm(p);
    ((p[2] / r).asin().to_degrees(), p[1].atan2(p[0]).to_degrees(), r - R_EARTH_M)
}

fn sub(a: V3, b: V3) -> V3 {
    [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
}

fn dot(a: V3, b: V3) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

fn norm(a: V3) -> f64 {
    dot(a, a).sqrt()
}

/// East-north-up basis at a latitude/longitude (unit vectors, Earth-centred).
#[derive(Clone, Copy)]
struct Enu {
    origin: V3,
    e: V3,
    n: V3,
    u: V3,
}

impl Enu {
    fn at(lat: f64, lon: f64) -> Self {
        let (la, lo) = (lat.to_radians(), lon.to_radians());
        Self {
            origin: ecef(lat, lon, 0.0),
            e: [-lo.sin(), lo.cos(), 0.0],
            n: [-la.sin() * lo.cos(), -la.sin() * lo.sin(), la.cos()],
            u: [la.cos() * lo.cos(), la.cos() * lo.sin(), la.sin()],
        }
    }

    fn local(&self, p: V3) -> V3 {
        let d = sub(p, self.origin);
        [dot(d, self.e), dot(d, self.n), dot(d, self.u)]
    }

    fn global(&self, l: V3) -> V3 {
        let o = self.origin;
        [
            o[0] + l[0] * self.e[0] + l[1] * self.n[0] + l[2] * self.u[0],
            o[1] + l[0] * self.e[1] + l[1] * self.n[1] + l[2] * self.u[1],
            o[2] + l[0] * self.e[2] + l[1] * self.n[2] + l[2] * self.u[2],
        ]
    }

    /// A covariance in this frame, rotated to Earth-centred axes.
    fn cov_global(&self, c: &[[f64; 3]; 3]) -> [[f64; 3]; 3] {
        let b = [[self.e[0], self.n[0], self.u[0]], [self.e[1], self.n[1], self.u[1]], [self.e[2], self.n[2], self.u[2]]];
        let mut out = [[0.0; 3]; 3];
        for i in 0..3 {
            for j in 0..3 {
                let mut s = 0.0;
                for k in 0..3 {
                    for l in 0..3 {
                        s += b[i][k] * c[k][l] * b[j][l];
                    }
                }
                out[i][j] = s;
            }
        }
        out
    }
}

/// Solve `a x = b` (n ≤ 6) by Gaussian elimination with partial pivoting.
fn solve<const N: usize>(mut a: [[f64; N]; N], mut b: [f64; N]) -> Option<[f64; N]> {
    for c in 0..N {
        let p = (c..N).max_by(|&i, &j| a[i][c].abs().total_cmp(&a[j][c].abs()))?;
        if a[p][c].abs() < 1e-12 {
            return None;
        }
        a.swap(c, p);
        b.swap(c, p);
        for r in c + 1..N {
            let f = a[r][c] / a[c][c];
            for k in c..N {
                a[r][k] -= f * a[c][k];
            }
            b[r] -= f * b[c];
        }
    }
    let mut x = [0.0; N];
    for r in (0..N).rev() {
        let mut s = b[r];
        for k in r + 1..N {
            s -= a[r][k] * x[k];
        }
        x[r] = s / a[r][r];
    }
    Some(x)
}

/// Inverse of a small matrix (columns solved one by one).
fn inverse<const N: usize>(a: [[f64; N]; N]) -> Option<[[f64; N]; N]> {
    let mut inv = [[0.0; N]; N];
    for c in 0..N {
        let mut e = [0.0; N];
        e[c] = 1.0;
        let col = solve(a, e)?;
        for r in 0..N {
            inv[r][c] = col[r];
        }
    }
    Some(inv)
}

// ─── Detections ───────────────────────────────────────────────────────────────

#[derive(Clone)]
struct Det {
    sensor: u64,
    sensor_id: Arc<str>,
    lat: f64,
    lon: f64,
    pos: V3,
    /// Arrival time, seconds on the shared clock.
    t: f64,
    slot: i64,
    snr: f64,
    level: f64,
    freq: f64,
    p_drone: f64,
    p_missile: f64,
    assigned: bool,
}

/// A located sound event.
struct FixCore {
    t0: f64,
    pos: V3,
    /// Covariance, Earth-centred axes, m².
    cov: [[f64; 3]; 3],
    sigma_h: f64,
    sigma_v: f64,
    residual_ms: f64,
    dims: u8,
    /// Enough sensors to check the solution (`min_sensors`): may start a track.
    verified: bool,
    /// Working sensors near the source that heard nothing then (negative evidence).
    missed: usize,
    members: Vec<usize>,
    /// Found by following this track (its number): it joins that track.
    track_hint: Option<u64>,
}

impl FixCore {
    /// Horizontal velocity from the members' Doppler shifts (Earth-centred, m/s):
    /// 1/f = 1/f0 − (v·u)/(c·f0), u the unit vector from the source to the sensor —
    /// linear in (1/f0, v/(c·f0)). Needs five members with a frequency and a good fit.
    fn doppler_velocity(&self, dets: &[Det], c: f64) -> Option<V3> {
        let (lat, lon, _) = to_lla(self.pos);
        let enu = Enu::at(lat, lon);
        let src = enu.local(self.pos);
        let mut rows: Vec<([f64; 3], f64)> = Vec::new();
        for &m in &self.members {
            let d = &dets[m];
            if d.freq <= 0.0 {
                continue;
            }
            let q = sub(enu.local(d.pos), src);
            let n = norm(q).max(1.0);
            rows.push(([1.0, -q[0] / n, -q[1] / n], 1.0 / d.freq));
        }
        if rows.len() < 4 {
            return None;
        }
        let mut ata = [[0.0; 3]; 3];
        let mut atb = [0.0; 3];
        for (a, b) in &rows {
            for i in 0..3 {
                for j in 0..3 {
                    ata[i][j] += a[i] * a[j];
                }
                atb[i] += a[i] * b;
            }
        }
        let [a0, be, bn] = solve(ata, atb)?;
        if a0 <= 0.0 {
            return None;
        }
        // Fit: relative residual of 1/f under 1 % (Doppler of a drone is ≈ 15 %) —
        // 0.5 % with only four frequencies (one equation to spare).
        let rms = (rows.iter().map(|(a, b)| (a[0] * a0 + a[1] * be + a[2] * bn - b).powi(2)).sum::<f64>() / rows.len() as f64).sqrt();
        if rms / a0 > if rows.len() == 4 { 0.005 } else { 0.01 } {
            return None;
        }
        let (ve, vn) = (be * c / a0, bn * c / a0);
        if ve.hypot(vn) > 400.0 {
            return None;
        }
        Some([
            ve * enu.e[0] + vn * enu.n[0],
            ve * enu.e[1] + vn * enu.n[1],
            ve * enu.e[2] + vn * enu.n[2],
        ])
    }
}

// ─── Tracks ───────────────────────────────────────────────────────────────────

type M6 = [[f64; 6]; 6];

struct Track {
    num: u64,
    x: [f64; 6],
    p: M6,
    t: f64,
    last_fix: f64,
    fixes: u32,
    confirmed: bool,
    p_missile: f64,
    f0: Vec<f64>,
    last_sensors: usize,
    hue: u32,
    /// Sum of the normalised innovations² of its fixes (a track that fits its fixes).
    nis: f64,
    /// Started with a Doppler velocity: followable from its first fix.
    vel_known: bool,
    /// Fixes with five sensors or more: a track started from a four-sensor fix
    /// confirms only once it has one.
    strong: u32,
}

impl Track {
    fn id(&self) -> String {
        format!("K{:05}", self.num)
    }

    /// State and covariance predicted to time `t` (white acceleration `q`).
    fn predicted(&self, t: f64, q: f64) -> ([f64; 6], M6) {
        let dt = t - self.t;
        let mut x = self.x;
        for i in 0..3 {
            x[i] += dt * x[i + 3];
        }
        // P' = F P Fᵀ + Q
        let mut fp = [[0.0; 6]; 6];
        for i in 0..6 {
            for j in 0..6 {
                fp[i][j] = self.p[i][j] + if i < 3 { dt * self.p[i + 3][j] } else { 0.0 };
            }
        }
        let mut p = [[0.0; 6]; 6];
        for i in 0..6 {
            for j in 0..6 {
                p[i][j] = fp[i][j] + if j < 3 { dt * fp[i][j + 3] } else { 0.0 };
            }
        }
        let q2 = q * q;
        for i in 0..3 {
            p[i][i] += q2 * dt.powi(4) / 4.0;
            p[i][i + 3] += q2 * dt.powi(3) / 2.0;
            p[i + 3][i] += q2 * dt.powi(3) / 2.0;
            p[i + 3][i + 3] += q2 * dt * dt;
        }
        (x, p)
    }

    fn speed(&self) -> f64 {
        norm([self.x[3], self.x[4], self.x[5]])
    }

    fn f0_median(&self) -> Option<f64> {
        if self.f0.len() < 3 {
            return None;
        }
        let mut v = self.f0.clone();
        v.sort_by(f64::total_cmp);
        Some(v[v.len() / 2])
    }
}

/// Mahalanobis distance² of a fix from a predicted track, and the innovation pieces.
fn innovation(x: &[f64; 6], p: &M6, z: V3, r: &[[f64; 3]; 3]) -> Option<(f64, V3, [[f64; 3]; 3])> {
    let y = [z[0] - x[0], z[1] - x[1], z[2] - x[2]];
    let mut s = [[0.0; 3]; 3];
    for i in 0..3 {
        for j in 0..3 {
            s[i][j] = p[i][j] + r[i][j];
        }
    }
    let si = inverse(s)?;
    let mut d2 = 0.0;
    for i in 0..3 {
        for j in 0..3 {
            d2 += y[i] * si[i][j] * y[j];
        }
    }
    Some((d2, y, si))
}

// ─── Stage internals ──────────────────────────────────────────────────────────

struct Params {
    slot_secs: i64,
    lateness_secs: i64,
    c: f64,
    max_baseline: f64,
    min_sensors: usize,
    doppler_min_sensors: usize,
    follow_min_sensors: usize,
    allow_3: bool,
    assumed_alt: f64,
    residual_s: f64,
    timing_s: f64,
    timing_snr_s: f64,
    max_alt: f64,
    sensor_height: f64,
    level_tol: f64,
    freq_tol: f64,
    absorption: f64,
    miss_radius: f64,
    miss_weight: f64,
    known_window: i64,
    track: TrackConfig,
    classify: ClassifyConfig,
    targets: Vec<(String, f64, f64)>,
    cone_deg: f64,
    emit_tentative: bool,
    hues: u32,
    max_open_slots: usize,
}

impl Params {
    fn from_config(cfg: &AcousticLocateConfig) -> Result<Self> {
        use crate::config::pipeline::parse_duration_secs;
        let slot_secs = parse_duration_secs(&cfg.slot) as i64;
        if slot_secs < 1 {
            bail!("acoustic_locate: slot must be at least 1s (got '{}')", cfg.slot);
        }
        if cfg.min_sensors < 5 {
            bail!("acoustic_locate: min_sensors must be at least 5 (four sensors fit any arrivals exactly)");
        }
        if !(cfg.sound_speed_ms > 0.0 && cfg.residual_ms > 0.0 && cfg.max_baseline_m > 0.0) {
            bail!("acoustic_locate: sound_speed_ms, residual_ms and max_baseline_m must be positive");
        }
        let targets = match &cfg.targets {
            None => Vec::new(),
            Some(TargetsConfig::List(list)) => list.iter().map(|t| (t.name.clone(), t.lat, t.lon)).collect(),
            Some(TargetsConfig::Path(path)) => load_targets(path)?,
        };
        Ok(Self {
            slot_secs,
            lateness_secs: parse_duration_secs(&cfg.lateness) as i64,
            c: cfg.sound_speed_ms,
            max_baseline: cfg.max_baseline_m,
            min_sensors: cfg.min_sensors,
            doppler_min_sensors: cfg.doppler_min_sensors.max(4),
            follow_min_sensors: cfg.follow_min_sensors.max(5),
            allow_3: cfg.allow_3_sensor,
            assumed_alt: cfg.assumed_alt_m,
            residual_s: cfg.residual_ms / 1000.0,
            timing_s: cfg.timing_ms / 1000.0,
            timing_snr_s: cfg.timing_snr_ms / 1000.0,
            max_alt: cfg.max_alt_m,
            sensor_height: cfg.sensor_height_m,
            level_tol: cfg.level_tol_db,
            freq_tol: cfg.freq_tol,
            absorption: cfg.absorption_db_per_km,
            miss_radius: cfg.miss_radius_m,
            miss_weight: cfg.miss_weight,
            known_window: cfg.known_window_s,
            track: cfg.track.clone(),
            classify: cfg.classify.clone(),
            targets,
            cone_deg: cfg.cone_deg,
            emit_tentative: cfg.emit_tentative,
            hues: cfg.hues.max(1),
            max_open_slots: cfg.max_open_slots.max(1),
        })
    }

    fn slot_of(&self, ts: i64) -> i64 {
        ts.div_euclid(self.slot_secs) * self.slot_secs
    }

    fn sigma_t(&self, snr: f64) -> f64 {
        self.timing_s + self.timing_snr_s * 10f64.powf(-snr / 20.0)
    }

    /// Closed-form solution from the seed (origin) and three others: (x, y, range to
    /// the seed) from the linearised TDOA equations, then z from the range.
    fn linear(&self, pts: &[V3; 3], dts: &[f64; 3]) -> Option<V3> {
        let c = self.c;
        let mut a = [[0.0; 3]; 3];
        let mut b = [0.0; 3];
        for k in 0..3 {
            let p = pts[k];
            a[k] = [2.0 * p[0], 2.0 * p[1], 2.0 * c * dts[k]];
            b[k] = dot(p, p) - (c * dts[k]).powi(2);
        }
        let [x, y, r] = solve(a, b)?;
        if r <= 0.0 {
            return None;
        }
        let z2 = r * r - x * x - y * y;
        if z2 < -(1500.0f64).powi(2) {
            return None;
        }
        let z = z2.max(0.0).sqrt();
        (z <= self.max_alt).then_some([x, y, z])
    }

    /// Weighted least squares for position (x, y, z — or x, y at a fixed height) and
    /// emission time; returns (position, t0, covariance of the position, rms residual s).
    fn refine(&self, pts: &[V3], ts: &[f64], ws: &[f64], guess: V3, fix_z: Option<f64>) -> Option<(V3, f64, [[f64; 3]; 3], f64)> {
        let c = self.c;
        let mut p = guess;
        if let Some(z) = fix_z {
            p[2] = z;
        }
        let mut t0 = ts.iter().zip(pts).map(|(t, q)| t - norm(sub(p, *q)) / c).sum::<f64>() / ts.len() as f64;
        let mut cov4 = [[0.0; 4]; 4];
        for _ in 0..8 {
            let mut ata = [[0.0; 4]; 4];
            let mut atb = [0.0; 4];
            for k in 0..pts.len() {
                let d = norm(sub(p, pts[k])).max(1.0);
                let r = ts[k] - t0 - d / c;
                let j = [
                    -(p[0] - pts[k][0]) / (c * d),
                    -(p[1] - pts[k][1]) / (c * d),
                    if fix_z.is_some() { 0.0 } else { -(p[2] - pts[k][2]) / (c * d) },
                    -1.0,
                ];
                for a in 0..4 {
                    for b in 0..4 {
                        ata[a][b] += ws[k] * j[a] * j[b];
                    }
                    atb[a] -= ws[k] * j[a] * r;
                }
            }
            if fix_z.is_some() {
                ata[2][2] = 1.0; // z is not a parameter: its row and column are zero
            }
            let step = solve(ata, atb)?;
            p = [p[0] + step[0], p[1] + step[1], p[2] + step[2]];
            if p[2] < 0.0 {
                p[2] = -p[2]; // the mirror image below the ground fits the same
            }
            t0 += step[3];
            cov4 = inverse(ata)?;
            if step[0].abs() + step[1].abs() + step[2].abs() < 0.05 {
                break;
            }
        }
        let n = pts.len() as f64;
        let mut sse = 0.0;
        for k in 0..pts.len() {
            let r = ts[k] - t0 - norm(sub(p, pts[k])) / c;
            sse += r * r;
        }
        let rms = (sse / n).sqrt();
        // Covariance scaled by how well the arrivals fit (at least the timing model).
        let dof = (n - if fix_z.is_some() { 3.0 } else { 4.0 }).max(1.0);
        let wsum: f64 = ws.iter().sum::<f64>() / n;
        let scale = ((sse * wsum / dof).max(1.0)).min(25.0);
        let mut cov = [[0.0; 3]; 3];
        for a in 0..3 {
            for b in 0..3 {
                cov[a][b] = cov4[a][b] * scale;
            }
        }
        if fix_z.is_some() {
            cov[2][2] = (self.assumed_alt * 0.6).powi(2);
        }
        // Errors the timing model does not see — wind along the paths, the speed of
        // sound, survey — at least 30 m horizontally and 100 m in height.
        cov[0][0] += 30.0 * 30.0;
        cov[1][1] += 30.0 * 30.0;
        cov[2][2] += 100.0 * 100.0;
        Some((p, t0, cov, rms))
    }
}

impl Params {
    /// `refine`, then leave-one-out: each member is checked against the solution
    /// without it, and the worst (by its timing σ) is dropped if it misses by more
    /// than 5 σ (at least 30 ms); twice at most, keeping five. Returns the solution
    /// and which members were kept.
    fn refine_robust(&self, pts: &[V3], ts: &[f64], ws: &[f64], guess: V3, fix_z: Option<f64>, pinned: Option<usize>) -> Option<(V3, f64, [[f64; 3]; 3], f64, Vec<bool>)> {
        let mut keep = vec![true; pts.len()];
        let mut sol = self.refine(pts, ts, ws, guess, fix_z)?;
        for _ in 0..2 {
            if keep.iter().filter(|&&k| k).count() <= 5 {
                break;
            }
            let mut worst: Option<(usize, f64, (V3, f64, [[f64; 3]; 3], f64))> = None;
            for k in 0..pts.len() {
                if !keep[k] || Some(k) == pinned {
                    continue;
                }
                let mut trial = keep.clone();
                trial[k] = false;
                let pick = |v: &[f64]| -> Vec<f64> { v.iter().zip(&trial).filter(|(_, &x)| x).map(|(x, _)| *x).collect() };
                let pts2: Vec<V3> = pts.iter().zip(&trial).filter(|(_, &x)| x).map(|(x, _)| *x).collect();
                let Some(alt) = self.refine(&pts2, &pick(ts), &pick(ws), sol.0, fix_z) else { continue };
                let miss = (ts[k] - alt.1 - norm(sub(alt.0, pts[k])) / self.c).abs();
                let score = miss * ws[k].sqrt();
                if miss > (5.0 / ws[k].sqrt()).max(0.030) && worst.as_ref().map_or(true, |w| score > w.1) {
                    worst = Some((k, score, alt));
                }
            }
            match worst {
                Some((k, _, alt)) => {
                    keep[k] = false;
                    sol = alt;
                }
                None => break,
            }
        }
        let (q, t0, cov, rms) = sol;
        Some((q, t0, cov, rms, keep))
    }
}

/// Working sensors within `miss_radius` of a source at `pos` (Earth-centred) that are
/// not `members` and heard nothing within 60 ms of when its sound reached them.
fn count_misses(p: &Params, state: &State, times: &HashMap<u64, Vec<f64>>, known_grid: &HashMap<(i32, i32), Vec<u64>>, pos: V3, t0: f64, members: &[usize]) -> usize {
    let (la, lo, alt) = to_lla(pos);
    let ground = ecef(la, lo, 0.0);
    let _ = alt;
    let (cla, clo) = ((la / CELL_DEG).floor() as i32, (lo / CELL_DEG).floor() as i32);
    let mut n = 0;
    for a in cla - 1..=cla + 1 {
        for b in clo - 1..=clo + 1 {
            for id in known_grid.get(&(a, b)).map(Vec::as_slice).unwrap_or(&[]) {
                if members.iter().any(|&m| state.dets[m].sensor == *id) {
                    continue;
                }
                let Some(k) = state.known.get(id) else { continue };
                if norm(sub(k.pos, ground)) > p.miss_radius {
                    continue;
                }
                let expect = t0 + norm(sub(k.pos, pos)) / p.c;
                let heard = times.get(id).is_some_and(|ts| {
                    let i = ts.partition_point(|&t| t < expect - 0.06);
                    i < ts.len() && ts[i] <= expect + 0.06
                });
                if !heard {
                    n += 1;
                }
            }
        }
    }
    n
}

fn load_targets(path: &str) -> Result<Vec<(String, f64, f64)>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("acoustic_locate: reading targets {path}"))?;
    let gj: serde_json::Value = serde_json::from_str(&text).with_context(|| format!("acoustic_locate: parsing targets {path}"))?;
    let mut out = Vec::new();
    for f in gj["features"].as_array().into_iter().flatten() {
        let (Some(name), Some(c)) = (f["properties"]["name"].as_str(), f["geometry"]["coordinates"].as_array()) else { continue };
        if f["geometry"]["type"] != "Point" || c.len() < 2 {
            continue;
        }
        if let (Some(lon), Some(lat)) = (c[0].as_f64(), c[1].as_f64()) {
            out.push((name.to_string(), lat, lon));
        }
    }
    if out.is_empty() {
        bail!("acoustic_locate: no named Point features in targets {path}");
    }
    Ok(out)
}

/// A sensor that has reported (its position, and the last slot it reported in).
struct KnownSensor {
    lat: f64,
    lon: f64,
    pos: V3,
    last_slot: i64,
}

#[derive(Default)]
struct State {
    dets: Vec<Det>,
    /// Sensors heard from recently: the negative evidence (who should have heard it).
    known: HashMap<u64, KnownSensor>,
    open: BTreeMap<i64, ()>,
    watermark: Option<i64>,
    closed_before: Option<i64>,
    tracks: Vec<Track>,
    next_track: u64,
    /// Time of the newest fix (arrival clock).
    now: f64,
    /// Newest arrival time received (arrival clock).
    max_arrival: f64,
    /// Sensors in contact last slot (to release), and tracks shown last slot (to drop).
    contacted: HashMap<u64, (Arc<str>, f64, f64)>,
    shown: HashMap<u64, ShownTrack>,
}

struct SlotOutput {
    fixes: Vec<(FixCore, Option<usize>)>,
    tracks: Vec<usize>,
    contacts: Vec<ContactRow>,
}

/// One `contacts` row: a sensor locating a shown track, or released (hue 0).
struct ContactRow {
    sensor_id: Arc<str>,
    lat: f64,
    lon: f64,
    track_id: String,
    hue: i32,
    class_id: i32,
    level: f64,
    snr: f64,
}

/// The last row a shown track had: repeated as `dropped` when it is no longer shown.
#[derive(Clone)]
struct ShownTrack {
    id: String,
    lat: f64,
    lon: f64,
    alt: f64,
    class: &'static str,
    class_id: i32,
    hue: i32,
}

/// Acoustic locate stage — see the module docs.
pub struct AcousticLocateStage {
    params: Params,
    outputs: Vec<LocateOutput>,
    state: Mutex<State>,
}

impl AcousticLocateStage {
    pub fn new(cfg: &AcousticLocateConfig) -> Result<Self> {
        let params = Params::from_config(cfg)?;
        let mut outputs = cfg.outputs.clone();
        outputs.dedup();
        Ok(Self { params, outputs, state: Mutex::new(State::default()) })
    }

    fn ingest(&self, state: &mut State, batch: &RecordBatch) -> Result<usize> {
        let cols = InputColumns::resolve(batch)?;
        let height = self.params.sensor_height;
        let mut late = 0;
        for row in 0..batch.num_rows() {
            let Some(mut d) = cols.det(row, height) else { continue };
            let raw = cols.ts.value(row);
            let ts = if raw > 100_000_000_000 { raw / 1000 } else { raw };
            let slot = self.params.slot_of(ts);
            if state.closed_before.is_some_and(|c| slot < c) {
                late += 1;
                continue;
            }
            d.slot = slot;
            state.known.insert(d.sensor, KnownSensor { lat: d.lat, lon: d.lon, pos: d.pos, last_slot: slot });
            state.watermark = Some(state.watermark.map_or(ts, |w| w.max(ts)));
            state.open.insert(slot, ());
            state.max_arrival = state.max_arrival.max(d.t);
            state.dets.push(d);
        }
        Ok(late)
    }

    /// Locate the sound events seeded in slot `start`.
    fn locate(&self, state: &mut State, start: i64) -> Vec<FixCore> {
        let p = &self.params;
        // Grid of unassigned detections, for candidates.
        let mut grid: HashMap<(i32, i32), Vec<usize>> = HashMap::new();
        for (i, d) in state.dets.iter().enumerate() {
            if !d.assigned {
                grid.entry(((d.lat / CELL_DEG).floor() as i32, (d.lon / CELL_DEG).floor() as i32)).or_default().push(i);
            }
        }
        // Every buffered arrival per sensor (assigned or not: a sensor that heard
        // something then is not a miss), sorted; and the working sensors on a grid.
        let mut times: HashMap<u64, Vec<f64>> = HashMap::new();
        for d in &state.dets {
            times.entry(d.sensor).or_default().push(d.t);
        }
        for v in times.values_mut() {
            v.sort_by(f64::total_cmp);
        }
        let mut known_grid: HashMap<(i32, i32), Vec<u64>> = HashMap::new();
        state.known.retain(|_, k| k.last_slot >= start - p.known_window);
        for (&id, k) in &state.known {
            known_grid.entry(((k.lat / CELL_DEG).floor() as i32, (k.lon / CELL_DEG).floor() as i32)).or_default().push(id);
        }
        let mut fixes = self.locate_tracked(state, &times, &known_grid);
        // The grid holds unassigned detections; following tracks assigned some.
        for v in grid.values_mut() {
            v.retain(|&i| !state.dets[i].assigned);
        }
        let mut seeds: Vec<usize> = (0..state.dets.len()).filter(|&i| state.dets[i].slot == start && !state.dets[i].assigned).collect();
        seeds.sort_by(|&a, &b| state.dets[a].t.total_cmp(&state.dets[b].t).then(a.cmp(&b)));
        let dl = (p.max_baseline / 11_100.0).ceil() as i32 + 1;
        // Two passes: verified fixes first, from every seed; then, from the seeds left,
        // smaller fixes that extend a confirmed track (else their detections stay free).
        for pass in 0..2 {
        for &s in &seeds {
            if state.dets[s].assigned {
                continue;
            }
            let seed = state.dets[s].clone();
            let enu = Enu::at(seed.lat, seed.lon);
            let dlo = (p.max_baseline / (11_100.0 * seed.lat.to_radians().cos().max(0.2))).ceil() as i32 + 1;
            let (cla, clo) = ((seed.lat / CELL_DEG).floor() as i32, (seed.lon / CELL_DEG).floor() as i32);
            // Candidates: (det index, local position, Δt).
            let mut cand: Vec<(usize, V3, f64)> = Vec::new();
            for a in cla - dl..=cla + dl {
                for b in clo - dlo..=clo + dlo {
                    for &j in grid.get(&(a, b)).map(Vec::as_slice).unwrap_or(&[]) {
                        let d = &state.dets[j];
                        if d.assigned || d.sensor == seed.sensor {
                            continue;
                        }
                        let q = enu.local(d.pos);
                        let base = (q[0] * q[0] + q[1] * q[1]).sqrt();
                        // The seed is the event's first hearing (seeds go earliest first), so
                        // the others heard it later — by at most their distance from the seed.
                        let dt = d.t - seed.t;
                        if base > p.max_baseline || dt < -0.1 || dt > base / p.c + 0.3 {
                            continue;
                        }
                        // Class compatibility: a confident jet and a confident drone differ.
                        if (seed.p_missile > 0.6 && d.p_drone > 0.6) || (seed.p_drone > 0.6 && d.p_missile > 0.6) {
                            continue;
                        }
                        cand.push((j, q, dt));
                    }
                }
            }
            if cand.len() + 1 < 3 {
                continue;
            }
            // A blind fix needs `doppler_min_sensors` at least: skip a seed whose
            // candidates come from too few sensors (unless small fixes may extend
            // tracks, pass 1).
            if pass == 0 || !p.allow_3 {
                let mut distinct: Vec<u64> = cand.iter().map(|(j, _, _)| state.dets[*j].sensor).collect();
                distinct.sort_unstable();
                distinct.dedup();
                if distinct.len() + 1 < p.doppler_min_sensors {
                    continue;
                }
            }
            // Minimal-set candidates: the six sensors nearest the seed, each with its
            // detections (earliest first, at most five) — the event's own detections
            // at its nearest hearers are among them.
            let mut per_sensor: Vec<(u64, f64, Vec<usize>)> = Vec::new();
            {
                let mut idx: HashMap<u64, usize> = HashMap::new();
                for (k, (j, q, _)) in cand.iter().enumerate() {
                    let sid = state.dets[*j].sensor;
                    let e = *idx.entry(sid).or_insert_with(|| {
                        per_sensor.push((sid, q[0].hypot(q[1]), Vec::new()));
                        per_sensor.len() - 1
                    });
                    per_sensor[e].2.push(k);
                }
            }
            per_sensor.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
            per_sensor.truncate(6);
            for ps in per_sensor.iter_mut() {
                ps.2.sort_by(|&a, &b| cand[a].2.total_cmp(&cand[b].2).then(a.cmp(&b)));
                ps.2.truncate(4);
            }
            let pool: Vec<usize> = per_sensor.iter().flat_map(|ps| ps.2.iter().copied()).collect();
            // Misses: working sensors near the source (not the seed or an inlier) with no
            // arrival near when the sound would have reached them.
            let misses = |pos: V3, t0: f64, inl: &[usize]| -> usize {
                let g = enu.global(pos);
                let (la, lo, _) = to_lla(g);
                let ground = enu.global([pos[0], pos[1], 0.0]);
                let (cla, clo) = ((la / CELL_DEG).floor() as i32, (lo / CELL_DEG).floor() as i32);
                let mut n = 0;
                for a in cla - 1..=cla + 1 {
                    for b in clo - 1..=clo + 1 {
                        for id in known_grid.get(&(a, b)).map(Vec::as_slice).unwrap_or(&[]) {
                            if *id == seed.sensor || inl.iter().any(|&k| state.dets[cand[k].0].sensor == *id) {
                                continue;
                            }
                            let k = &state.known[id];
                            if norm(sub(k.pos, ground)) > p.miss_radius {
                                continue;
                            }
                            let expect = t0 + norm(sub(k.pos, g)) / p.c;
                            let heard = times.get(id).is_some_and(|ts| {
                                let i = ts.partition_point(|&t| t < expect - 0.06);
                                i < ts.len() && ts[i] <= expect + 0.06
                            });
                            if !heard {
                                n += 1;
                            }
                        }
                    }
                }
                n
            };
            let seed_w = 1.0 / p.sigma_t(seed.snr).powi(2);
            // Inliers of a hypothesis: the best-fitting detection per sensor, within
            // hearing range of the source.
            let gather = |pos: V3, t0: f64| -> Vec<usize> {
                let mut best: HashMap<u64, (usize, f64)> = HashMap::new();
                for (k, (j, q, _)) in cand.iter().enumerate() {
                    let d = norm(sub(pos, *q));
                    let r = (state.dets[*j].t - t0 - d / p.c).abs();
                    if r <= p.residual_s && d <= p.max_baseline * 0.8 {
                        let e = best.entry(state.dets[*j].sensor).or_insert((k, r));
                        if r < e.1 {
                            *e = (k, r);
                        }
                    }
                }
                let mut v: Vec<usize> = best.into_values().map(|(k, _)| k).collect();
                v.sort_unstable();
                // One event: the inliers (and the seed) agree on source level and frequency.
                let level = |j: usize, d: f64| {
                    let det = &state.dets[j];
                    (if det.level.is_finite() { det.level } else { det.snr }) + 20.0 * d.max(1.0).log10() + p.absorption * d / 1000.0
                };
                let mut sl: Vec<f64> = v.iter().map(|&k| level(cand[k].0, norm(sub(pos, cand[k].1)))).collect();
                sl.push(level(s, norm(pos)));
                sl.sort_by(f64::total_cmp);
                let sl_med = sl[sl.len() / 2];
                let mut fr: Vec<f64> = v.iter().map(|&k| state.dets[cand[k].0].freq).chain([seed.freq]).filter(|&f| f > 0.0).collect();
                fr.sort_by(f64::total_cmp);
                let f_med = fr.get(fr.len() / 2).copied();
                let ftol = if seed.p_missile > 0.5 { p.freq_tol * 3.0 } else { p.freq_tol };
                v.retain(|&k| {
                    let det = &state.dets[cand[k].0];
                    (level(cand[k].0, norm(sub(pos, cand[k].1))) - sl_med).abs() <= p.level_tol
                        && f_med.map_or(true, |fm| det.freq <= 0.0 || (det.freq / fm).ln().abs() <= (1.0 + ftol).ln())
                });
                v
            };
            let mut best: Option<(Vec<usize>, V3, f64)> = None;
            let mut best_score = f64::MIN;
            let mut tried = 0usize;
            'search: for a in 0..per_sensor.len() {
                for b in a + 1..per_sensor.len() {
                    for c in b + 1..per_sensor.len() {
                        for &ka in &per_sensor[a].2 {
                            for &kb in &per_sensor[b].2 {
                                for &kc in &per_sensor[c].2 {
                                    tried += 1;
                                    if tried > 640 {
                                        break 'search;
                                    }
                                    let Some(pos) = p.linear(&[cand[ka].1, cand[kb].1, cand[kc].1], &[cand[ka].2, cand[kb].2, cand[kc].2]) else { continue };
                                    // The source is near its first hearer: within half the
                                    // baseline, and no inlier is much closer to it than the seed.
                                    if pos[0].hypot(pos[1]) > p.max_baseline / 2.0 {
                                        continue;
                                    }
                                    let t0 = seed.t - norm(pos) / p.c;
                                    let inl = gather(pos, t0);
                                    let d_seed = norm(pos);
                                    if inl.len() + 1 < 4 || inl.iter().any(|&k| norm(sub(pos, cand[k].1)) + 300.0 < d_seed) {
                                        continue;
                                    }
                                    let sse: f64 = inl.iter().map(|&k| (state.dets[cand[k].0].t - t0 - norm(sub(pos, cand[k].1)) / p.c).powi(2)).sum();
                                    let score = inl.len() as f64 - p.miss_weight * misses(pos, t0, &inl) as f64 - sse;
                                    if score > best_score {
                                        best_score = score;
                                        best = Some((inl, pos, t0));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let _ = &pool;
            let mut fix: Option<FixCore> = None;
            if let Some((mut inl, mut pos, _)) = best.filter(|(i, _, _)| i.len() + 1 >= 4) {
                let mut result = None;
                let mut seed_kept = true;
                for _ in 0..3 {
                    // The seed (the frame's origin) takes part until it is found out.
                    let (mut pts, mut ts, mut ws) = if seed_kept {
                        (vec![[0.0, 0.0, 0.0]], vec![seed.t], vec![seed_w])
                    } else {
                        (vec![], vec![], vec![])
                    };
                    let off = seed_kept as usize;
                    for &k in &inl {
                        pts.push(cand[k].1);
                        ts.push(state.dets[cand[k].0].t);
                        ws.push(1.0 / p.sigma_t(state.dets[cand[k].0].snr).powi(2));
                    }
                    if pts.len() < 4 {
                        result = None;
                        break;
                    }
                    // Outliers (a false alarm in the gate, a drifted clock — even the
                    // seed's) are dropped and the rest solved again.
                    let Some((q, t0, cov, rms, keep)) = p.refine_robust(&pts, &ts, &ws, pos, None, None) else {
                        result = None;
                        break;
                    };
                    if seed_kept {
                        seed_kept = keep[0];
                    }
                    if keep.iter().skip(off).any(|&k| !k) {
                        inl = inl.iter().zip(keep.iter().skip(off)).filter(|(_, &k)| k).map(|(&i, _)| i).collect();
                    }
                    if q[2] > p.max_alt || q[0].hypot(q[1]) > p.max_baseline {
                        result = None;
                        break;
                    }
                    result = Some((q, t0, cov, rms, inl.clone(), seed_kept));
                    // Re-gather with the refined solution, at the tighter of the gate
                    // and 4× the fit's rms (at least 40 ms).
                    let tight = (4.0 * rms).max(0.040).min(p.residual_s);
                    let regathered: Vec<usize> = gather(q, t0)
                        .into_iter()
                        .filter(|&k| (state.dets[cand[k].0].t - t0 - norm(sub(q, cand[k].1)) / p.c).abs() <= tight)
                        .collect();
                    if regathered == inl || regathered.len() + 1 < 4 {
                        break;
                    }
                    inl = regathered;
                    pos = q;
                }
                if let Some((q, t0, cov, rms, inl, seed_kept)) = result.filter(|r| r.3 <= 0.040) {
                    let missed = misses(q, t0, &inl);
                    let n_members = inl.len() + seed_kept as usize;
                    fix = Some(FixCore {
                        t0,
                        pos: enu.global(q),
                        cov: enu.cov_global(&cov),
                        sigma_h: (cov[0][0] + cov[1][1]).max(0.0).sqrt(),
                        sigma_v: cov[2][2].max(0.0).sqrt(),
                        residual_ms: rms * 1000.0,
                        dims: 3,
                        verified: n_members >= p.min_sensors && missed * 4 <= n_members,
                        missed,
                        members: seed_kept.then_some(s).into_iter().chain(inl.iter().map(|&k| cand[k].0)).collect(),
                        track_hint: None,
                    });
                }
            } else if pass == 1 && p.allow_3 && pool.len() >= 2 && state.tracks.iter().any(|t| t.confirmed) {
                // Three sensors: x, y and t0 at an assumed height (extends tracks only).
                'pairs: for a in 0..pool.len().min(6) {
                    for b in a + 1..pool.len().min(6) {
                        let (ka, kb) = (pool[a], pool[b]);
                        if state.dets[cand[ka].0].sensor == state.dets[cand[kb].0].sensor {
                            continue;
                        }
                        let pts = vec![[0.0, 0.0, 0.0], cand[ka].1, cand[kb].1];
                        let ts = vec![seed.t, state.dets[cand[ka].0].t, state.dets[cand[kb].0].t];
                        let ws: Vec<f64> = [seed.snr, state.dets[cand[ka].0].snr, state.dets[cand[kb].0].snr]
                            .iter()
                            .map(|&snr| 1.0 / p.sigma_t(snr).powi(2))
                            .collect();
                        let guess = [(cand[ka].1[0] + cand[kb].1[0]) / 3.0, (cand[ka].1[1] + cand[kb].1[1]) / 3.0, p.assumed_alt];
                        let Some((q, t0, cov, rms)) = p.refine(&pts, &ts, &ws, guess, Some(p.assumed_alt)) else { continue };
                        if rms > p.residual_s / 3.0 || norm([q[0], q[1], 0.0]) > p.max_baseline / 2.0 {
                            continue;
                        }
                        fix = Some(FixCore {
                            t0,
                            pos: enu.global(q),
                            cov: enu.cov_global(&cov),
                            sigma_h: (cov[0][0] + cov[1][1]).max(0.0).sqrt(),
                            sigma_v: cov[2][2].sqrt(),
                            residual_ms: rms * 1000.0,
                            dims: 2,
                            verified: false,
                            missed: 0,
                            members: vec![s, cand[ka].0, cand[kb].0],
                            track_hint: None,
                        });
                        break 'pairs;
                    }
                }
            }
            // Fewer sensors also verify a blind fix when their Doppler shifts fit
            // one moving source: a phantom's frequencies (several sources, false
            // alarms) do not.
            let fix = fix.map(|mut f| {
                if f.dims == 3 && f.members.len() >= p.doppler_min_sensors && f.members.len() < p.min_sensors {
                    f.verified = f.missed * 4 <= f.members.len()
                        && f.doppler_velocity(&state.dets, p.c).is_some_and(|v| norm(v) >= 15.0);
                }
                f
            });
            if let Some(f) = fix.filter(|f| f.verified || (pass == 1 && p.allow_3 && self.extends_track(&state.tracks, f))) {
                for &m in &f.members {
                    state.dets[m].assigned = true;
                }
                fixes.push(f);
            }
        }
        }
        fixes
    }

    /// Step 0: each followable track claims its own sound events among the
    /// unassigned detections (see the module docs).
    fn locate_tracked(&self, state: &mut State, times: &HashMap<u64, Vec<f64>>, known_grid: &HashMap<(i32, i32), Vec<u64>>) -> Vec<FixCore> {
        let p = &self.params;
        let tc = &p.track;
        let mut out = Vec::new();
        let mut order: Vec<usize> = (0..state.tracks.len())
            .filter(|&i| state.tracks[i].confirmed || state.tracks[i].fixes >= 2 || state.tracks[i].vel_known)
            .collect();
        order.sort_by_key(|&i| (!state.tracks[i].confirmed, state.tracks[i].num));
        if order.is_empty() {
            return out;
        }
        let mut grid: HashMap<(i32, i32), Vec<usize>> = HashMap::new();
        for (i, d) in state.dets.iter().enumerate() {
            if !d.assigned {
                grid.entry(((d.lat / CELL_DEG).floor() as i32, (d.lon / CELL_DEG).floor() as i32)).or_default().push(i);
            }
        }
        let reach = p.max_baseline / 2.0;
        for ti in order {
            let (num, last_fix) = (state.tracks[ti].num, state.tracks[ti].last_fix);
            // Where it is now, to pick nearby detections.
            let (x_now, p_now) = state.tracks[ti].predicted(state.now.max(last_fix), tc.accel_ms2);
            let sigma_p = (p_now[0][0] + p_now[1][1] + p_now[2][2]).max(0.0).sqrt();
            let width = (0.12 + 2.5 * sigma_p / p.c).min(0.4);
            let (lat, lon, _) = to_lla([x_now[0], x_now[1], x_now[2]]);
            let dl = (reach / 11_100.0).ceil() as i32 + 1;
            let dlo = (reach / (11_100.0 * lat.to_radians().cos().max(0.2))).ceil() as i32 + 1;
            let (cla, clo) = ((lat / CELL_DEG).floor() as i32, (lon / CELL_DEG).floor() as i32);
            // Implied emission times: t0 = t − |P(t0) − sensor| / c (P predicted).
            let mut implied: Vec<(f64, usize)> = Vec::new();
            for a in cla - dl..=cla + dl {
                for b in clo - dlo..=clo + dlo {
                    for &j in grid.get(&(a, b)).map(Vec::as_slice).unwrap_or(&[]) {
                        let d = &state.dets[j];
                        if d.assigned {
                            continue;
                        }
                        let mut t0 = d.t - norm(sub([x_now[0], x_now[1], x_now[2]], d.pos)) / p.c;
                        for _ in 0..3 {
                            let (x, _) = state.tracks[ti].predicted(t0, 0.0);
                            t0 = d.t - norm(sub([x[0], x[1], x[2]], d.pos)) / p.c;
                        }
                        let (x, _) = state.tracks[ti].predicted(t0, 0.0);
                        // Only events whose sound has reached every sensor in earshot:
                        // a partial event would leave its far detections to chance.
                        if norm(sub([x[0], x[1], x[2]], d.pos)) > reach
                            || t0 < last_fix + tc.min_interval_s
                            || t0 > last_fix + tc.drop_s
                            || t0 + reach / p.c > state.max_arrival
                        {
                            continue;
                        }
                        implied.push((t0, j));
                    }
                }
            }
            implied.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            let mut prev_t0 = last_fix;
            let mut k = 0;
            while k < implied.len() {
                // The densest window of `width` starting at k (distinct sensors).
                let end = implied[k..].iter().position(|v| v.0 > implied[k].0 + width).map_or(implied.len(), |e| k + e);
                let mut sensors: HashMap<u64, (usize, f64)> = HashMap::new();
                let mid = implied[k..end].iter().map(|v| v.0).sum::<f64>() / (end - k) as f64;
                for &(t0, j) in &implied[k..end] {
                    let e = sensors.entry(state.dets[j].sensor).or_insert((j, f64::MAX));
                    if (t0 - mid).abs() < e.1 {
                        *e = (j, (t0 - mid).abs());
                    }
                }
                if sensors.len() < 4 || mid < prev_t0 + tc.min_interval_s || state.dets[implied[k].1].assigned {
                    k += 1;
                    continue;
                }
                // Refine from the predicted position, in a frame at the first member.
                let mut members: Vec<usize> = sensors.into_values().map(|(j, _)| j).collect();
                members.sort_unstable();
                let d0 = &state.dets[members[0]];
                let enu = Enu::at(d0.lat, d0.lon);
                let (xp, _) = state.tracks[ti].predicted(mid, 0.0);
                let guess = enu.local([xp[0], xp[1], xp[2]]);
                let pts: Vec<V3> = members.iter().map(|&m| enu.local(state.dets[m].pos)).collect();
                let ts: Vec<f64> = members.iter().map(|&m| state.dets[m].t).collect();
                let ws: Vec<f64> = members.iter().map(|&m| 1.0 / p.sigma_t(state.dets[m].snr).powi(2)).collect();
                let Some((q, t0, cov, rms, keep)) = p.refine_robust(&pts, &ts, &ws, guess, if members.len() >= 5 { None } else { Some(guess[2].max(0.0)) }, None) else {
                    k = end;
                    continue;
                };
                // Keep the members that fit the refined solution.
                let tight = (4.0 * rms).max(0.040).min(p.residual_s);
                let fit: Vec<usize> = members
                    .iter()
                    .zip(&pts)
                    .zip(&keep)
                    .filter(|((&m, q2), &kp)| kp && (state.dets[m].t - t0 - norm(sub(q, **q2)) / p.c).abs() <= tight)
                    .map(|((&m, _), _)| m)
                    .collect();
                let missed = count_misses(p, state, times, known_grid, enu.global(q), t0, &fit);
                if rms > 0.040 {
                    k += 1;
                    continue;
                }
                let f = FixCore {
                    t0,
                    pos: enu.global(q),
                    cov: enu.cov_global(&cov),
                    sigma_h: (cov[0][0] + cov[1][1]).max(0.0).sqrt(),
                    sigma_v: cov[2][2].max(0.0).sqrt(),
                    residual_ms: rms * 1000.0,
                    dims: if members.len() >= 5 { 3 } else { 2 },
                    verified: true,
                    missed,
                    members: fit,
                    track_hint: Some(num),
                };
                let tr = &state.tracks[ti];
                let (x, pp) = tr.predicted(f.t0, tc.accel_ms2);
                // Enough sensors — or one fewer whose Doppler velocity agrees with the
                // track's (within 30 m/s).
                let doppler_agrees = || {
                    f.doppler_velocity(&state.dets, p.c).is_some_and(|v| norm(sub(v, [x[3], x[4], x[5]])) <= 30.0)
                };
                let fits = (f.members.len() >= p.follow_min_sensors
                    || (f.members.len() + 1 >= p.follow_min_sensors && doppler_agrees()))
                    && missed * 4 <= f.members.len()
                    && norm(sub(f.pos, [x[0], x[1], x[2]])) <= tc.gate_m
                    && innovation(&x, &pp, f.pos, &f.cov).is_some_and(|(d2, _, _)| d2 <= tc.gate_sigma * tc.gate_sigma);
                if fits {
                    for &m in &f.members {
                        state.dets[m].assigned = true;
                    }
                    prev_t0 = f.t0;
                    out.push(f);
                    k = end;
                } else {
                    k += 1;
                }
            }
        }
        out
    }

    /// Whether a fix fits a confirmed track (within its gate, at the fix's time).
    fn extends_track(&self, tracks: &[Track], f: &FixCore) -> bool {
        let tc = &self.params.track;
        tracks.iter().any(|tr| {
            if !tr.confirmed || f.t0 < tr.last_fix + tc.min_interval_s || f.t0 - tr.last_fix > tc.drop_s {
                return false;
            }
            let (x, pp) = tr.predicted(f.t0, tc.accel_ms2);
            norm(sub(f.pos, [x[0], x[1], x[2]])) <= tc.gate_m
                && innovation(&x, &pp, f.pos, &f.cov).is_some_and(|(d2, _, _)| d2 <= tc.gate_sigma * tc.gate_sigma)
        })
    }

    /// Feed a slot's fixes to the tracker; returns which track each joined.
    fn track(&self, state: &mut State, fixes: &[FixCore]) -> Vec<Option<usize>> {
        let p = &self.params;
        let tc = &p.track;
        let mut order: Vec<usize> = (0..fixes.len()).collect();
        order.sort_by(|&a, &b| fixes[a].t0.total_cmp(&fixes[b].t0).then(a.cmp(&b)));
        let mut joined = vec![None; fixes.len()];
        for i in order {
            let f = &fixes[i];
            let mut best: Option<(usize, f64)> = None;
            if let Some(num) = f.track_hint {
                if let Some(ti) = state.tracks.iter().position(|t| t.num == num) {
                    let tr = &state.tracks[ti];
                    if f.t0 >= tr.last_fix + tc.min_interval_s {
                        let (x, pp) = tr.predicted(f.t0, tc.accel_ms2);
                        best = innovation(&x, &pp, f.pos, &f.cov).map(|(d2, _, _)| (ti, d2));
                    }
                }
            }
            for (ti, tr) in state.tracks.iter().enumerate() {
                if best.is_some() && f.track_hint.is_some() {
                    break;
                }
                if f.t0 < tr.last_fix + tc.min_interval_s || f.t0 < tr.t - 1.0 {
                    continue;
                }
                if f.t0 - tr.last_fix > tc.drop_s || (!tr.confirmed && !f.verified) {
                    continue;
                }
                let (x, pp) = tr.predicted(f.t0, tc.accel_ms2);
                if norm(sub(f.pos, [x[0], x[1], x[2]])) > tc.gate_m {
                    continue;
                }
                let Some((d2, _, _)) = innovation(&x, &pp, f.pos, &f.cov) else { continue };
                if d2 <= tc.gate_sigma * tc.gate_sigma && best.map_or(true, |(_, b)| d2 < b) {
                    best = Some((ti, d2));
                }
            }
            let dets = &state.dets;
            let p_missile = f.members.iter().map(|&m| dets[m].p_missile).sum::<f64>() / f.members.len() as f64;
            if let Some((ti, d2)) = best {
                let tr = &mut state.tracks[ti];
                tr.nis += d2;
                tr.strong += (f.members.len() >= 5) as u32;
                let (x, pp) = tr.predicted(f.t0, tc.accel_ms2);
                let Some((_, y, si)) = innovation(&x, &pp, f.pos, &f.cov) else { continue };
                // K = P Hᵀ S⁻¹ (6×3); x += K y; P = (I − K H) P.
                let mut k = [[0.0; 3]; 6];
                for r in 0..6 {
                    for c in 0..3 {
                        k[r][c] = (0..3).map(|m| pp[r][m] * si[m][c]).sum();
                    }
                }
                let mut nx = x;
                for r in 0..6 {
                    nx[r] += (0..3).map(|c| k[r][c] * y[c]).sum::<f64>();
                }
                let mut np = pp;
                for r in 0..6 {
                    for c in 0..6 {
                        np[r][c] -= (0..3).map(|m| k[r][m] * pp[m][c]).sum::<f64>();
                    }
                }
                tr.x = nx;
                tr.p = np;
                tr.t = f.t0;
                tr.last_fix = f.t0;
                tr.fixes += 1;
                tr.last_sensors = f.members.len();
                tr.p_missile = 0.7 * tr.p_missile + 0.3 * p_missile;
                // Confirmed: enough fixes, a plausible speed, and fixes that fit a steady
                // motion (mean normalised innovation² ≤ 6 — three dimensions expect 3).
                if tr.fixes >= tc.confirm_fixes as u32
                    && tr.strong >= 1
                    && tr.speed() <= tc.max_speed_ms
                    && tr.nis / (tr.fixes - 1) as f64 <= 6.0
                {
                    tr.confirmed = true;
                }
                // Source frequency: the detections' frequency with the Doppler shift removed.
                if tr.fixes >= 2 {
                    let v = [tr.x[3], tr.x[4], tr.x[5]];
                    for &m in &f.members {
                        let d = &dets[m];
                        if d.freq > 0.0 {
                            let los = sub(d.pos, f.pos);
                            let v_rad = dot(v, los) / norm(los).max(1.0);
                            tr.f0.push(d.freq * (p.c - v_rad) / p.c);
                        }
                    }
                    let n = tr.f0.len();
                    if n > 64 {
                        tr.f0.drain(..n - 64);
                    }
                }
                joined[i] = Some(ti);
            } else if f.verified
                && !state.tracks.iter().any(|t| {
                    // Within 500 m of a confirmed track: the same source, fixed a little off.
                    t.confirmed && f.t0 - t.last_fix <= tc.coast_s && {
                        let (x, _) = t.predicted(f.t0, 0.0);
                        norm(sub(f.pos, [x[0], x[1], x[2]])) < 500.0
                    }
                })
            {
                let num = state.next_track;
                state.next_track += 1;
                // Velocity from the fix's Doppler shifts when they fit (15 m/s), else
                // unknown (up to a cruise missile's speed).
                let vel = f.doppler_velocity(&state.dets, p.c);
                let mut pm = [[0.0; 6]; 6];
                for r in 0..3 {
                    for c in 0..3 {
                        pm[r][c] = f.cov[r][c];
                    }
                    pm[r + 3][r + 3] = if vel.is_some() { 15.0f64.powi(2) } else { 100.0f64.powi(2) };
                }
                let v = vel.unwrap_or([0.0; 3]);
                state.tracks.push(Track {
                    num,
                    x: [f.pos[0], f.pos[1], f.pos[2], v[0], v[1], v[2]],
                    p: pm,
                    t: f.t0,
                    last_fix: f.t0,
                    fixes: 1,
                    confirmed: false,
                    p_missile,
                    f0: Vec::new(),
                    last_sensors: f.members.len(),
                    hue: 1 + (num % p.hues as u64) as u32,
                    nis: 0.0,
                    vel_known: vel.is_some(),
                    strong: (f.members.len() >= 5) as u32,
                });
                joined[i] = Some(state.tracks.len() - 1);
            }
        }
        joined
    }

    /// Close the slot starting at `start`.
    fn close_slot(&self, state: &mut State, start: i64) -> SlotOutput {
        let p = &self.params;
        // The tracker's clock: the closing slot's newest arrival less a typical delay
        // to the first hearer (10 s) — not the fixes' times, which span tens of
        // seconds (followed tracks claim events as soon as their sound is in) —
        // never going back.
        let slot_arrival = state.dets.iter().filter(|d| d.slot == start).map(|d| d.t).fold(f64::NEG_INFINITY, f64::max);
        if slot_arrival.is_finite() {
            state.now = state.now.max(slot_arrival - 10.0);
        }
        let fixes = self.locate(state, start);
        let joined = self.track(state, &fixes);
        // Drop stale tracks (keeping indices of this slot's joins valid: mark first).
        let now = state.now;
        let tc = &p.track;
        let mut keep: Vec<bool> = state
            .tracks
            .iter()
            .map(|t| {
                let age = now - t.last_fix;
                if t.confirmed { age <= tc.drop_s } else { age <= tc.tentative_drop_s }
            })
            .collect();
        // Duplicates: two tracks on one source (within 400 m and 25 m/s of each other
        // now) — the one with fewer fixes goes.
        let at_now: Vec<[f64; 6]> = state.tracks.iter().map(|t| t.predicted(now.max(t.t), 0.0).0).collect();
        for a in 0..state.tracks.len() {
            for b in a + 1..state.tracks.len() {
                if !keep[a] || !keep[b] {
                    continue;
                }
                let (xa, xb) = (&at_now[a], &at_now[b]);
                let dp = norm([xa[0] - xb[0], xa[1] - xb[1], xa[2] - xb[2]]);
                let dv = norm([xa[3] - xb[3], xa[4] - xb[4], xa[5] - xb[5]]);
                if dp < 400.0 && dv < 25.0 {
                    let (ta, tb) = (&state.tracks[a], &state.tracks[b]);
                    let drop_b = (ta.confirmed, ta.fixes, std::cmp::Reverse(ta.num)) >= (tb.confirmed, tb.fixes, std::cmp::Reverse(tb.num));
                    keep[if drop_b { b } else { a }] = false;
                }
            }
        }
        let mut remap = vec![None; state.tracks.len()];
        let mut kept = Vec::with_capacity(state.tracks.len());
        for (i, tr) in std::mem::take(&mut state.tracks).into_iter().enumerate() {
            if keep[i] {
                remap[i] = Some(kept.len());
                kept.push(tr);
            }
        }
        state.tracks = kept;
        let fixes: Vec<(FixCore, Option<usize>)> =
            fixes.into_iter().zip(joined).map(|(f, j)| (f, j.and_then(|t| remap[t]))).collect();
        let tracks: Vec<usize> = (0..state.tracks.len())
            .filter(|&i| {
                let t = &state.tracks[i];
                t.confirmed || (p.emit_tentative && (t.vel_known || t.fixes >= 2) && now - t.last_fix <= tc.extrapolate_s)
            })
            .collect();
        // Contacts: per sensor (its strongest detection) locating a shown track; and
        // a release (hue 0) for each sensor in contact last slot but not now — a
        // reader holds a sensor's last value, so the halo must be cleared.
        let mut current: HashMap<u64, ContactRow> = HashMap::new();
        let mut sensor_of: HashMap<u64, (Arc<str>, f64, f64)> = HashMap::new();
        for (f, j) in &fixes {
            let Some(t) = *j else { continue };
            if !tracks.contains(&t) {
                continue;
            }
            let tr = &state.tracks[t];
            let class_id = self.classify(tr).1;
            for &m in &f.members {
                let d = &state.dets[m];
                if current.get(&d.sensor).is_some_and(|c| c.snr >= d.snr) {
                    continue;
                }
                sensor_of.insert(d.sensor, (d.sensor_id.clone(), d.lat, d.lon));
                current.insert(d.sensor, ContactRow {
                    sensor_id: d.sensor_id.clone(),
                    lat: d.lat,
                    lon: d.lon,
                    track_id: tr.id(),
                    hue: tr.hue as i32,
                    class_id,
                    level: d.level,
                    snr: d.snr,
                });
            }
        }
        let mut contacts: Vec<ContactRow> = Vec::with_capacity(current.len() + state.contacted.len());
        for (sid, (id, lat, lon)) in &state.contacted {
            if !current.contains_key(sid) {
                contacts.push(ContactRow { sensor_id: id.clone(), lat: *lat, lon: *lon, track_id: String::new(), hue: 0, class_id: 0, level: f64::NAN, snr: 0.0 });
            }
        }
        let mut cur: Vec<(u64, ContactRow)> = current.into_iter().collect();
        cur.sort_by(|a, b| a.1.sensor_id.cmp(&b.1.sensor_id));
        contacts.sort_by(|a, b| a.sensor_id.cmp(&b.sensor_id));
        contacts.extend(cur.into_iter().map(|(_, c)| c));
        state.contacted = sensor_of;
        SlotOutput { fixes, tracks, contacts }
    }

    fn close_ready(&self, state: &mut State) -> Vec<StageBatch> {
        let p = &self.params;
        let mut out = Vec::new();
        while let Some((&start, _)) = state.open.first_key_value() {
            let ready = state.watermark.is_some_and(|w| w >= start + p.slot_secs + p.lateness_secs);
            if !ready && state.open.len() <= p.max_open_slots {
                break;
            }
            state.open.remove(&start);
            state.closed_before = Some(start + p.slot_secs);
            let so = self.close_slot(state, start);
            debug!(slot = start, fixes = so.fixes.len(), tracks = so.tracks.len(), "[AcousticLocate] slot closed");
            for &output in &self.outputs {
                let batch = match output {
                    LocateOutput::Tracks => self.tracks_batch(state, start, &so),
                    LocateOutput::Contacts => self.contacts_batch(state, start, &so),
                    LocateOutput::Fixes => fixes_batch(state, start, &so),
                };
                match batch {
                    Ok(b) if b.num_rows() > 0 => out.push(if self.outputs.len() == 1 {
                        StageBatch::new(b, start)
                    } else {
                        StageBatch::named(output.table_name(), b, start)
                    }),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, slot = start, "[AcousticLocate] failed to build output batch"),
                }
            }
            // Forget detections no later slot can use.
            let horizon = start - p.lateness_secs;
            state.dets.retain(|d| d.slot >= horizon);
            // `contacts` and `fixes` index detections: indices are only used above.
        }
        out
    }

    fn classify(&self, tr: &Track) -> (&'static str, i32) {
        let c = &self.params.classify;
        let speed_h = tr.speed();
        if speed_h > c.missile_speed_ms || tr.p_missile > 0.5 {
            ("missile", 3)
        } else if tr.f0_median().is_some_and(|f| f >= c.decoy_f0_hz) {
            ("decoy", 2)
        } else {
            ("drone", 1)
        }
    }

    fn tracks_batch(&self, state: &mut State, start: i64, so: &SlotOutput) -> Result<RecordBatch> {
        let p = &self.params;
        let now = state.now;
        let n = so.tracks.len();
        let mut cols: TracksCols = TracksCols::with_capacity(n);
        let mut shown_now: HashMap<u64, ShownTrack> = HashMap::new();
        for &ti in &so.tracks {
            let tr = &state.tracks[ti];
            // Every track at the slot's common time (`sim_ts`): forward (at most
            // `extrapolate_s` past its last fix), or back for a track a later fix of
            // this slot already moved on.
            let at_t = now.min(tr.last_fix + p.track.extrapolate_s);
            let (mut x, pp) = tr.predicted(at_t.max(tr.t), p.track.accel_ms2);
            if at_t < tr.t {
                let dt = at_t - tr.t;
                for i in 0..3 {
                    x[i] = tr.x[i] + dt * tr.x[i + 3];
                }
            }
            let pos = [x[0], x[1], x[2]];
            let (lat, lon, alt) = to_lla(pos);
            let enu = Enu::at(lat, lon);
            let v = [x[3], x[4], x[5]];
            let (ve, vn) = (dot(v, enu.e), dot(v, enu.n));
            let mut cov = [[0.0; 3]; 3];
            for r in 0..3 {
                for c in 0..3 {
                    cov[r][c] = pp[r][c];
                }
            }
            let sigma_h = {
                let e = enu.e;
                let nn = enu.n;
                let quad = |a: V3| -> f64 { (0..3).map(|r| (0..3).map(|c| a[r] * cov[r][c] * a[c]).sum::<f64>()).sum() };
                (quad(e) + quad(nn)).max(0.0).sqrt()
            };
            let speed = ve.hypot(vn);
            let heading = (ve.atan2(vn).to_degrees() + 360.0) % 360.0;
            let (class, class_id) = self.classify(tr);
            let age = now - tr.last_fix;
            let coasting = age > p.track.coast_s;
            // Predicted target: the named point closest to its heading, within the cone.
            let mut pred: Option<(&str, f64)> = None;
            if speed > 15.0 {
                let mut best = f64::MAX;
                for (name, tlat, tlon) in &p.targets {
                    let q = enu.local(ecef(*tlat, *tlon, 0.0));
                    let dist = q[0].hypot(q[1]);
                    let brg = q[0].atan2(q[1]).to_degrees();
                    let off = ((brg - heading + 540.0) % 360.0 - 180.0).abs();
                    if off <= p.cone_deg && off < best {
                        best = off;
                        pred = Some((name.as_str(), dist / speed));
                    }
                }
            }
            cols.event_ts.push(start);
            cols.sim_ts.push(now);
            cols.track_id.push(tr.id());
            cols.lat.push(lat);
            cols.lon.push(lon);
            cols.alt.push(alt.max(0.0));
            cols.sigma.push(sigma_h);
            cols.speed.push(speed * 3.6);
            cols.heading.push(heading);
            cols.class.push(class);
            cols.class_id.push(class_id);
            cols.state.push(if !tr.confirmed { "tentative" } else if coasting { "coasting" } else { "tracking" });
            cols.state_id.push(if !tr.confirmed { 5 } else if coasting { 4 } else { class_id });
            cols.sensors.push(tr.last_sensors as i32);
            cols.fixes.push(tr.fixes as i32);
            cols.age.push(age.max(0.0));
            cols.f0.push(tr.f0_median().unwrap_or(f64::NAN));
            cols.target.push(pred.map(|(n, _)| n.to_string()).unwrap_or_default());
            cols.eta.push(pred.map(|(_, e)| e).unwrap_or(f64::NAN));
            cols.hue.push(tr.hue as i32);
            shown_now.insert(tr.num, ShownTrack { id: tr.id(), lat, lon, alt: alt.max(0.0), class, class_id, hue: tr.hue as i32 });
        }
        // Tracks shown last slot but not now (dropped, or a tentative gone stale):
        // one last row, `dropped` — a reader holds a track's last value.
        let mut gone: Vec<&ShownTrack> = state.shown.iter().filter(|(n, _)| !shown_now.contains_key(n)).map(|(_, t)| t).collect();
        gone.sort_by(|a, b| a.id.cmp(&b.id));
        for g in gone {
            cols.event_ts.push(start);
            cols.sim_ts.push(now);
            cols.track_id.push(g.id.clone());
            cols.lat.push(g.lat);
            cols.lon.push(g.lon);
            cols.alt.push(g.alt);
            cols.sigma.push(f64::NAN);
            cols.speed.push(0.0);
            cols.heading.push(0.0);
            cols.class.push(g.class);
            cols.class_id.push(g.class_id);
            cols.state.push("dropped");
            cols.state_id.push(0);
            cols.sensors.push(0);
            cols.fixes.push(0);
            cols.age.push(f64::NAN);
            cols.f0.push(f64::NAN);
            cols.target.push(String::new());
            cols.eta.push(f64::NAN);
            cols.hue.push(g.hue);
        }
        state.shown = shown_now;
        cols.batch()
    }
}

#[async_trait]
impl Stage for AcousticLocateStage {
    async fn process(&self, input: StageBatch, ctx: &StageContext) -> Result<Vec<StageBatch>> {
        if input.num_rows() == 0 {
            return Ok(vec![]);
        }
        let mut state = self.state.lock().map_err(|_| anyhow::anyhow!("acoustic_locate state poisoned"))?;
        let late = self.ingest(&mut state, &input.batch)?;
        if late > 0 {
            ctx.metrics.warnings_total.with_label_values(&["acoustic_locate_late"]).inc_by(late as u64);
            debug!(late, "[AcousticLocate] detections for closed slots dropped");
        }
        Ok(self.close_ready(&mut state))
    }

    fn name(&self) -> &str {
        "acoustic_locate"
    }

    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        info!(
            slot_secs = self.params.slot_secs,
            lateness_secs = self.params.lateness_secs,
            sound_speed_ms = self.params.c,
            min_sensors = self.params.min_sensors,
            targets = self.params.targets.len(),
            outputs = ?self.outputs,
            "[AcousticLocate] ready"
        );
        Ok(())
    }
}

// ─── Arrow input ──────────────────────────────────────────────────────────────

struct InputColumns {
    sensor: StringArray,
    ts: Int64Array,
    arrival: Int64Array,
    lat: Float64Array,
    lon: Float64Array,
    snr: Option<Float64Array>,
    level: Option<Float64Array>,
    freq: Option<Float64Array>,
    p_drone: Option<Float64Array>,
    p_missile: Option<Float64Array>,
    hasher: ahash::RandomState,
}

impl InputColumns {
    fn resolve(batch: &RecordBatch) -> Result<Self> {
        let col = |name: &str| -> Result<&ArrayRef> {
            batch.column_by_name(name).with_context(|| format!(
                "[AcousticLocate] input column '{name}' not found. Available: {:?}",
                batch.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
            ))
        };
        let cast = |name: &str, to: &DataType| -> Result<ArrayRef> {
            arrow::compute::cast(col(name)?, to).with_context(|| format!("[AcousticLocate] column '{name}' cannot be read as {to:?}"))
        };
        let f64_col = |name: &str| -> Result<Float64Array> {
            Ok(cast(name, &DataType::Float64)?.as_any().downcast_ref::<Float64Array>().expect("Float64").clone())
        };
        let opt = |name: &str| -> Result<Option<Float64Array>> {
            if batch.column_by_name(name).is_some() { f64_col(name).map(Some) } else { Ok(None) }
        };
        Ok(Self {
            sensor: cast("sensor_id", &DataType::Utf8)?.as_any().downcast_ref::<StringArray>().expect("Utf8").clone(),
            ts: cast("event_ts", &DataType::Int64)?.as_any().downcast_ref::<Int64Array>().expect("Int64").clone(),
            arrival: cast("arrival_ms", &DataType::Int64)?.as_any().downcast_ref::<Int64Array>().expect("Int64").clone(),
            lat: f64_col("lat")?,
            lon: f64_col("lon")?,
            snr: opt("snr_db")?,
            level: opt("level_db")?,
            freq: opt("freq_hz")?,
            p_drone: opt("class_drone")?,
            p_missile: opt("class_missile")?,
            hasher: ahash::RandomState::with_seeds(0x6163_6f75, 0x7374_6963, 0x6c6f_6361, 0x7465_0000),
        })
    }

    fn det(&self, row: usize, height: f64) -> Option<Det> {
        if self.sensor.is_null(row) || self.ts.is_null(row) || self.arrival.is_null(row) || self.lat.is_null(row) || self.lon.is_null(row) {
            return None;
        }
        let get = |c: &Option<Float64Array>, default: f64| c.as_ref().filter(|a| !a.is_null(row)).map_or(default, |a| a.value(row));
        let (lat, lon) = (self.lat.value(row), self.lon.value(row));
        let id = self.sensor.value(row);
        Some(Det {
            sensor: self.hasher.hash_one(id),
            sensor_id: Arc::from(id),
            lat,
            lon,
            pos: ecef(lat, lon, height),
            t: self.arrival.value(row) as f64 / 1000.0,
            slot: 0,
            snr: get(&self.snr, 10.0),
            level: get(&self.level, f64::NAN),
            freq: get(&self.freq, 0.0),
            p_drone: get(&self.p_drone, 0.5),
            p_missile: get(&self.p_missile, 0.0),
            assigned: false,
        })
    }
}

// ─── Arrow output ─────────────────────────────────────────────────────────────

/// Schema of the `tracks` output.
pub fn tracks_schema() -> SchemaRef {
    let f = |name: &str| Field::new(name, DataType::Float64, false);
    Arc::new(Schema::new(vec![
        Field::new("event_ts", DataType::Int64, false),
        f("sim_ts"),
        Field::new("track_id", DataType::Utf8, false),
        f("lat"),
        f("lon"),
        f("alt_m"),
        f("sigma_m"),
        f("speed_kmh"),
        f("heading_deg"),
        Field::new("class", DataType::Utf8, false),
        Field::new("class_id", DataType::Int32, false),
        Field::new("state", DataType::Utf8, false),
        Field::new("state_id", DataType::Int32, false),
        Field::new("sensors", DataType::Int32, false),
        Field::new("fixes", DataType::Int32, false),
        f("age_s"),
        Field::new("f0_hz", DataType::Float64, false),
        Field::new("predicted_target", DataType::Utf8, false),
        Field::new("eta_s", DataType::Float64, false),
        Field::new("track_hue", DataType::Int32, false),
    ]))
}

/// Schema of the `contacts` output.
pub fn contacts_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("event_ts", DataType::Int64, false),
        Field::new("sensor_id", DataType::Utf8, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("track_id", DataType::Utf8, false),
        Field::new("track_hue", DataType::Int32, false),
        Field::new("class_id", DataType::Int32, false),
        Field::new("level_db", DataType::Float64, false),
        Field::new("snr_db", DataType::Float64, false),
    ]))
}

/// Schema of the `fixes` output.
pub fn fixes_schema() -> SchemaRef {
    let f = |name: &str| Field::new(name, DataType::Float64, false);
    Arc::new(Schema::new(vec![
        Field::new("event_ts", DataType::Int64, false),
        f("sim_ts"),
        f("lat"),
        f("lon"),
        f("alt_m"),
        f("sigma_m"),
        f("alt_sigma_m"),
        Field::new("sensors", DataType::Int32, false),
        f("residual_ms"),
        Field::new("dims", DataType::Int32, false),
        Field::new("track_id", DataType::Utf8, false),
        Field::new("followed", DataType::Boolean, false),
    ]))
}

struct TracksCols {
    event_ts: Vec<i64>,
    sim_ts: Vec<f64>,
    track_id: Vec<String>,
    lat: Vec<f64>,
    lon: Vec<f64>,
    alt: Vec<f64>,
    sigma: Vec<f64>,
    speed: Vec<f64>,
    heading: Vec<f64>,
    class: Vec<&'static str>,
    class_id: Vec<i32>,
    state: Vec<&'static str>,
    state_id: Vec<i32>,
    sensors: Vec<i32>,
    fixes: Vec<i32>,
    age: Vec<f64>,
    f0: Vec<f64>,
    target: Vec<String>,
    eta: Vec<f64>,
    hue: Vec<i32>,
}

impl TracksCols {
    fn with_capacity(n: usize) -> Self {
        Self {
            event_ts: Vec::with_capacity(n),
            sim_ts: Vec::with_capacity(n),
            track_id: Vec::with_capacity(n),
            lat: Vec::with_capacity(n),
            lon: Vec::with_capacity(n),
            alt: Vec::with_capacity(n),
            sigma: Vec::with_capacity(n),
            speed: Vec::with_capacity(n),
            heading: Vec::with_capacity(n),
            class: Vec::with_capacity(n),
            class_id: Vec::with_capacity(n),
            state: Vec::with_capacity(n),
            state_id: Vec::with_capacity(n),
            sensors: Vec::with_capacity(n),
            fixes: Vec::with_capacity(n),
            age: Vec::with_capacity(n),
            f0: Vec::with_capacity(n),
            target: Vec::with_capacity(n),
            eta: Vec::with_capacity(n),
            hue: Vec::with_capacity(n),
        }
    }

    fn batch(self) -> Result<RecordBatch> {
        let f = |v: Vec<f64>| -> ArrayRef { Arc::new(Float64Array::from(v)) };
        let i = |v: Vec<i32>| -> ArrayRef { Arc::new(Int32Array::from(v)) };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(self.event_ts)),
            f(self.sim_ts),
            Arc::new(StringArray::from(self.track_id)),
            f(self.lat),
            f(self.lon),
            f(self.alt),
            f(self.sigma),
            f(self.speed),
            f(self.heading),
            Arc::new(StringArray::from(self.class)),
            i(self.class_id),
            Arc::new(StringArray::from(self.state)),
            i(self.state_id),
            i(self.sensors),
            i(self.fixes),
            f(self.age),
            Arc::new(Float64Array::from(self.f0)),
            Arc::new(StringArray::from(self.target)),
            Arc::new(Float64Array::from(self.eta)),
            i(self.hue),
        ];
        RecordBatch::try_new(tracks_schema(), columns).context("[AcousticLocate] building tracks batch")
    }
}

impl AcousticLocateStage {
fn contacts_batch(&self, _state: &State, start: i64, so: &SlotOutput) -> Result<RecordBatch> {
    let c = &so.contacts;
    let n = c.len();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![start; n])),
        Arc::new(StringArray::from(c.iter().map(|r| r.sensor_id.as_ref()).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(c.iter().map(|r| r.lat).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(c.iter().map(|r| r.lon).collect::<Vec<_>>())),
        Arc::new(StringArray::from(c.iter().map(|r| r.track_id.as_str()).collect::<Vec<_>>())),
        Arc::new(Int32Array::from(c.iter().map(|r| r.hue).collect::<Vec<_>>())),
        Arc::new(Int32Array::from(c.iter().map(|r| r.class_id).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(c.iter().map(|r| r.level).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(c.iter().map(|r| r.snr).collect::<Vec<_>>())),
    ];
    RecordBatch::try_new(contacts_schema(), columns).context("[AcousticLocate] building contacts batch")
}
}

fn fixes_batch(state: &State, start: i64, so: &SlotOutput) -> Result<RecordBatch> {
    let n = so.fixes.len();
    let mut c: [Vec<f64>; 8] = Default::default();
    let (mut sensors, mut dims, mut track) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    let mut followed = Vec::with_capacity(n);
    for (f, j) in &so.fixes {
        let (lat, lon, alt) = to_lla(f.pos);
        for (k, v) in [f.t0, lat, lon, alt, f.sigma_h, f.sigma_v, f.residual_ms, 0.0].into_iter().enumerate() {
            c[k].push(v);
        }
        sensors.push(f.members.len() as i32);
        dims.push(f.dims as i32);
        track.push(j.map(|t| state.tracks[t].id()).unwrap_or_default());
        followed.push(f.track_hint.is_some());
    }
    let [t0, lat, lon, alt, sh, sv, res, _] = c;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![start; n])),
        Arc::new(Float64Array::from(t0)),
        Arc::new(Float64Array::from(lat)),
        Arc::new(Float64Array::from(lon)),
        Arc::new(Float64Array::from(alt)),
        Arc::new(Float64Array::from(sh)),
        Arc::new(Float64Array::from(sv)),
        Arc::new(Int32Array::from(sensors)),
        Arc::new(Float64Array::from(res)),
        Arc::new(Int32Array::from(dims)),
        Arc::new(StringArray::from(track)),
        Arc::new(arrow::array::BooleanArray::from(followed)),
    ];
    RecordBatch::try_new(fixes_schema(), columns).context("[AcousticLocate] building fixes batch")
}
