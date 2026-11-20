//! `thermal_triangulate` stage — fuses the heat peaks reported by many moving
//! thermal sensors into located heat sources ("fixes"), classifies and scores
//! them, and stamps them onto H3 cells.
//!
//! Each input row is one sensor reading: the platform's reported pose (with
//! navigation noise) and up to N heat peaks, each a line of sight in the sensor
//! frame plus an apparent contrast. A single reading cannot locate anything —
//! the range along each line of sight is unknown. Where the lines of sight of
//! several platforms meet, there is a heat source; where they do not (sensor
//! noise, clutter seen from one angle only), there is nothing.
//!
//! # Input columns (one row per reading)
//! | column | type | meaning |
//! |---|---|---|
//! | `drone_id` | string | platform id — rays from one platform never support the same fix twice |
//! | `event_ts` | int64 | epoch seconds (milliseconds are detected and divided) |
//! | `lat`, `lon` | float | reported position, degrees |
//! | `alt_m` | float | reported height above the ground datum, metres |
//! | `heading_deg`, `pitch_deg`, `roll_deg` | float | reported attitude (yaw clockwise from north, nose up +, right wing down +) |
//! | `sun_elev_deg` | float, optional | time of day: below `night_sun_elev_deg` is night |
//! | `peak_az_deg` | list<float> | azimuth of each peak's line of sight in the sensor plane, clockwise from the nose |
//! | `peak_off_nadir_deg` | list<float> | angle of the line of sight from straight down |
//! | `peak_intensity_c` | list<float> | apparent contrast, °C (negative = colder than the background) |
//! | `peak_width_px` | list<float>, optional | blob width, pixels |
//!
//! The four `peak_*` lists are parallel (Avro `array<float>` decodes to
//! `List<Float32>`; any float list type is accepted). The sensor looks straight
//! down, fixed to the airframe: a peak's line of sight in the body frame
//! (x nose, y starboard, z down) is `(sin n·cos a, sin n·sin a, cos n)`, rotated
//! to north-east-down by `Rz(heading)·Ry(pitch)·Rx(roll)`.
//!
//! # Per slot
//! Rows are bucketed by `event_ts` into slots of `slot` seconds. A slot closes
//! once a reading `lateness` seconds past its end has been seen (event time,
//! not wall clock); readings for a closed slot are dropped and counted
//! (`flexstream_warnings_total{category="thermal_triangulate_late"}`). At most
//! `max_open_slots` stay open; older ones are closed early. Closing a slot:
//!
//! 1. **Rays.** Every peak becomes a 3D ray from the reported platform position,
//!    in a local east-north-up frame (equirectangular around the slot's mean
//!    position — accurate to centimetres over tens of kilometres). Each ray
//!    carries a perpendicular error σ(range) from the sensor's centroid noise
//!    (`0.1 + 0.5/SNR` px), blob width, attitude noise (heading error scaled by
//!    the ray's tilt) and GNSS noise. This is the 3D form of a ground-point
//!    covariance: it stays correct for sources above the ground.
//! 2. **Association.** Rays are hashed into a ground grid by the horizontal
//!    segment they sweep between the ground and `max_height_m`. Strongest rays
//!    first, each unassigned ray seeds: its closest approaches to rays of *other*
//!    platforms (same contrast sign, within the gate — `gate_sigma` of the rays'
//!    combined σ, or `gate_m` whatever the σ — in front of both platforms,
//!    between the ground and `max_height_m`) give candidate
//!    points; each candidate gathers at most one ray per platform within the
//!    gate (and within `power_ratio_gate` of the seed's heat power). The best
//!    supported candidate is refined by least squares and re-gathered twice.
//!    Clusters supported by fewer than `min_views` distinct platforms are not
//!    fixes — clutter seen from one angle never converges.
//! 3. **Fix.** Weighted least-squares intersection of the cluster's rays (with a
//!    weak height prior so near-parallel views stay solvable): position, height
//!    above the ground, the horizontal 1σ error ellipse and height σ from the
//!    solution's covariance, views, residual, mean apparent contrast, and heat
//!    power — `|apparent| × (r·p)² / cos n × exp(r / L)` per ray (≈ ΔT × area,
//!    °C·m²), the median over the cluster.
//! 4. **Class** from heat power, contrast sign and height (classes below), and
//!    an estimated contrast `delta_t_c = ± heat power / class area`.
//! 5. **Anomaly** score in 0..1 (noisy-OR of the rules that fire) and reasons:
//!    inside an active zone (`zone:<name>`), a zone with `rule: stationary` and a
//!    fix that stays within `stationary_radius_m` for `stationary_s`
//!    (`stationary:<name>`), a fire-class source that has stayed at the same
//!    place for `fire_min_age_s` with heat power rising by `fire_growth` over
//!    its run (`fire`; `hot_spot` if it is not growing), a crowd
//!    of `crowd_min_people` within `crowd_radius_m` (`crowd`, at night by
//!    default; people in a crowd merge into blobs, so small person, vehicle and
//!    unknown fixes count heat power / `crowd_person_power` people each), and a size/contrast that fits no class
//!    (`unclassified`). Per-place state is a small list of recently seen spots,
//!    forgotten `spot_gap_s` after their last fix. A spot's dwell counts only a
//!    steady presence — fixed in at least `stationary_presence` of the slots
//!    since its run began — so a stream of passing vehicles, each fixed at the
//!    same place a second or two apart, never reads as one stationary source.
//! 6. **Cells.** Each fix is stamped onto the H3 cells its target covers
//!    (`h3_resolution`; a circle of the class area — one cell for most targets)
//!    and the slot's fixes are reduced to one row per cell.
//!
//! # Classes
//! Evaluated in order train, fire, rooftop, vehicle, person; the first match
//! wins, else `unknown`. Each bound is overridable per class in `classes:`.
//!
//! | class | heat power °C·m² | height m | contrast | area m² | other |
//! |---|---|---|---|---|---|
//! | train   | 400 – 20000 | −3 – 8 | positive | 60  | inside zone `rail_corridor` (`zone: "*"` = anywhere) |
//! | fire    | 250 – 1e7   | −3 – 4 | positive | 3   | stationary ≥ `min_dwell_s` 5 s |
//! | rooftop | 2 – 400     | 4 – 80 | any      | 1.5 | static clutter at roof height: height − σ must clear the minimum |
//! | vehicle | 25 – 2500   | −3 – 4 | positive | 3.5 | up to 2500: vehicles in adjacent lanes merge into one fix and sum their power |
//! | person  | 2 – 25      | −3 – 3 | any      | 0.6 | |
//!
//! A class with `min_dwell_s` matches only a fix whose spot has dwelt that long
//! (it falls through to the next class until then): a fire stays put, a few cars
//! merged into one hot fix do not.
//!
//! Height checks for every class except rooftop pass if the fix's `height ± σ`
//! overlaps the range; a class with a `zone` only matches inside a loaded zone
//! of that name.
//!
//! # Outputs
//! `outputs:` selects the tables emitted per closed slot. With one entry the
//! batch is unnamed (the pipeline's default table, as for every single-output
//! stage); with both, the batches are named `cells` and `fixes` so downstream
//! stages and sinks can route them (`target_table`, `loopback.table`).
//!
//! **cells** — one row per (slot, H3 cell): `h3_cell_id` (UInt64), `event_ts`
//! (slot start, Int64), `delta_t_c` (strongest signed contrast), `heat_power`
//! (sum), `signatures` (fixes), `views` (max), `class` / `class_id` and
//! `anomaly_reason` of the most anomalous (then strongest) fix, `anomaly` (max).
//!
//! **fixes** — one row per fix: `event_ts`, `lat`, `lon`, `height_m`,
//! `height_sigma_m`, `err_major_m`, `err_minor_m`, `err_angle_deg` (1σ ellipse,
//! major axis clockwise from north), `views`, `residual_m`, `intensity_c`,
//! `heat_power`, `delta_t_c`, `class`, `class_id`, `anomaly`, `anomaly_reason`,
//! `dwell_s`, `h3_cell_id`.
//!
//! `class_id`: 0 unknown, 1 person, 2 vehicle, 3 train, 4 fire, 5 rooftop.
//!
//! A windowed pipeline (`window_assign`) delivers only what flows through its
//! window, so one pipeline emits cells (into `window_assign` group by
//! `h3_cell_id` → H3F) and a second pipeline on the same topic emits fixes
//! (to a Kafka loopback). Both are deterministic: the same readings give the
//! same fixes.
//!
//! # Zones
//! `zones:` names a GeoJSON FeatureCollection of Polygon / MultiPolygon features
//! with properties `name`, optional `label`, `active` (`always` | `night` |
//! `day`), optional `rule` (`stationary`), and optional `classes` / `exempt`
//! (class-name lists). `zones.rules.<name>` overrides any of those per zone
//! name. By default a zone flags every class except `rooftop`.
//!
//! # YAML Configuration
//! ```yaml
//! - type: thermal_triangulate
//!   slot: 1s                      # triangulation pass per slot of event time
//!   lateness: 2s                  # wait this long after a slot ends before closing it
//!   outputs: [cells]              # cells | fixes | both ([cells, fixes])
//!   sensor:
//!     fov_deg: [90, 67.5]         # across, along the platform
//!     pixels: [32, 24]
//!     nedt_c: 0.01                # noise-equivalent contrast (SNR = |apparent| / nedt)
//!     centroid_px: 0.1            # centroid noise floor ...
//!     centroid_snr_px: 0.5        # ... plus this / SNR, pixels
//!   noise: { gnss_h_m: 1.5, gnss_v_m: 2.0, roll_pitch_deg: 0.3, heading_deg: 0.5 }
//!   attenuation_m: { day: 4000, night: 2500 }
//!   night_sun_elev_deg: -6
//!   terrain_height_m: 0           # flat ground plane, in alt_m's datum
//!   min_views: 2                  # distinct platforms per fix (3 = confirmed)
//!   gate_m: 6                     # association gate: within gate_m metres ...
//!   gate_sigma: 3                 # ... or gate_sigma ray σ, whichever is wider
//!   max_height_m: 50              # sources searched up to this height
//!   h3_resolution: 12
//!   classes:                      # partial overrides of the table above
//!     train: { zone: rail_corridor }
//!     person: { max_power: 30 }
//!   zones:
//!     path: /etc/flexstream/zones.geojson
//!     rules:
//!       rail_corridor: { exempt: [train, rooftop] }
//!       ocean: { classes: [person] }
//!   # or simply: zones: /etc/flexstream/zones.geojson
//!   anomaly:                      # defaults shown
//!     zone_score: 0.8
//!     stationary_s: 20
//!     stationary_radius_m: 8
//!     stationary_score: 0.8
//!     spot_gap_s: 5
//!     stationary_presence: 0.8
//!     fire_min_age_s: 5
//!     fire_growth: 0.15
//!     fire_score: 0.95
//!     hot_spot_score: 0.6
//!     crowd_min_people: 12
//!     crowd_radius_m: 40
//!     crowd_person_power: 9       # °C·m²; a small fix counts heat power / this people
//!     crowd_blob_max_power: 120   # ≈ 12 people merged; a vehicle at night is ≈ 150–220
//!     crowd_min_fixes: 4          # and at least this many small fixes
//!     crowd_night_only: true
//!     crowd_score: 0.7
//!     unclassified_score: 0.5
//! ```

use anyhow::{bail, Context, Result};
use arrow::array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, ListArray, StringArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use h3o::{LatLng, Resolution};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tracing::{debug, info, warn};

use crate::engine::stage::{Stage, StageBatch, StageContext};

// ─── Config ───────────────────────────────────────────────────────────────────

/// Table a `thermal_triangulate` stage emits per closed slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TriangulateOutput {
    /// One row per (slot, H3 cell).
    Cells,
    /// One row per triangulated fix.
    Fixes,
}

impl TriangulateOutput {
    fn table_name(self) -> &'static str {
        match self {
            Self::Cells => "cells",
            Self::Fixes => "fixes",
        }
    }
}

/// Sensor geometry and noise.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SensorConfig {
    /// Field of view, degrees: [across the platform, along it].
    #[serde(default = "default_fov")]
    pub fov_deg: [f64; 2],
    /// Pixel count: [across, along].
    #[serde(default = "default_pixels")]
    pub pixels: [u32; 2],
    /// Noise-equivalent temperature difference, °C (SNR = |apparent| / nedt_c).
    #[serde(default = "default_nedt")]
    pub nedt_c: f64,
    /// Peak-centroid noise floor, pixels (1σ per axis).
    #[serde(default = "default_centroid_px")]
    pub centroid_px: f64,
    /// Peak-centroid noise that scales with 1 / SNR, pixels.
    #[serde(default = "default_centroid_snr_px")]
    pub centroid_snr_px: f64,
}

impl Default for SensorConfig {
    fn default() -> Self {
        Self {
            fov_deg: default_fov(),
            pixels: default_pixels(),
            nedt_c: default_nedt(),
            centroid_px: default_centroid_px(),
            centroid_snr_px: default_centroid_snr_px(),
        }
    }
}

/// Reported-pose noise (1σ) of the platforms.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PoseNoiseConfig {
    #[serde(default = "default_gnss_h")]
    pub gnss_h_m: f64,
    #[serde(default = "default_gnss_v")]
    pub gnss_v_m: f64,
    #[serde(default = "default_roll_pitch")]
    pub roll_pitch_deg: f64,
    #[serde(default = "default_heading_noise")]
    pub heading_deg: f64,
}

impl Default for PoseNoiseConfig {
    fn default() -> Self {
        Self {
            gnss_h_m: default_gnss_h(),
            gnss_v_m: default_gnss_v(),
            roll_pitch_deg: default_roll_pitch(),
            heading_deg: default_heading_noise(),
        }
    }
}

/// Atmospheric attenuation length (apparent contrast × exp(−range / L)).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AttenuationConfig {
    #[serde(default = "default_atten_day")]
    pub day: f64,
    #[serde(default = "default_atten_night")]
    pub night: f64,
}

impl Default for AttenuationConfig {
    fn default() -> Self {
        Self { day: default_atten_day(), night: default_atten_night() }
    }
}

/// Per-class bounds; every field overrides the built-in default when set.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ClassSpec {
    /// Heat power bounds, °C·m² (absolute value).
    #[serde(default)]
    pub min_power: Option<f64>,
    #[serde(default)]
    pub max_power: Option<f64>,
    /// Height above the ground bounds, metres.
    #[serde(default)]
    pub min_height_m: Option<f64>,
    #[serde(default)]
    pub max_height_m: Option<f64>,
    /// Nominal target area, m²: `delta_t_c = heat power / area`, and the
    /// footprint stamped onto cells.
    #[serde(default)]
    pub area_m2: Option<f64>,
    /// `positive`, `negative` or `any`.
    #[serde(default)]
    pub contrast: Option<String>,
    /// Only match inside a zone of this name (`"*"` = anywhere).
    #[serde(default)]
    pub zone: Option<String>,
    /// Only match a fix whose spot has dwelt this long, seconds.
    #[serde(default)]
    pub min_dwell_s: Option<f64>,
}

/// Overrides for the built-in classes (see the module docs for defaults).
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ClassesConfig {
    #[serde(default)]
    pub person: ClassSpec,
    #[serde(default)]
    pub vehicle: ClassSpec,
    #[serde(default)]
    pub train: ClassSpec,
    #[serde(default)]
    pub fire: ClassSpec,
    #[serde(default)]
    pub rooftop: ClassSpec,
    /// Nominal area for `unknown` fixes, m² (default 1).
    #[serde(default)]
    pub unknown_area_m2: Option<f64>,
}

/// Per-zone-name overrides of the GeoJSON feature properties.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ZoneRuleConfig {
    /// `always` | `night` | `day`.
    #[serde(default)]
    pub active: Option<String>,
    /// `stationary`: only fixes that stay put for `stationary_s` are flagged.
    #[serde(default)]
    pub rule: Option<String>,
    /// Only these classes are flagged.
    #[serde(default)]
    pub classes: Option<Vec<String>>,
    /// These classes are never flagged.
    #[serde(default)]
    pub exempt: Option<Vec<String>>,
}

/// `zones:` — a GeoJSON path, or a path with per-zone rule overrides.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ZonesConfig {
    Path(String),
    Full {
        path: String,
        #[serde(default)]
        rules: HashMap<String, ZoneRuleConfig>,
    },
}

impl ZonesConfig {
    fn path(&self) -> &str {
        match self {
            Self::Path(p) => p,
            Self::Full { path, .. } => path,
        }
    }

    fn rules(&self) -> HashMap<String, ZoneRuleConfig> {
        match self {
            Self::Path(_) => HashMap::new(),
            Self::Full { rules, .. } => rules.clone(),
        }
    }
}

/// Anomaly rule weights and parameters.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AnomalyConfig {
    #[serde(default = "default_zone_score")]
    pub zone_score: f64,
    #[serde(default = "default_stationary_s")]
    pub stationary_s: f64,
    #[serde(default = "default_stationary_radius")]
    pub stationary_radius_m: f64,
    #[serde(default = "default_stationary_score")]
    pub stationary_score: f64,
    /// Seconds a spot is remembered after its last fix.
    #[serde(default = "default_spot_gap")]
    pub spot_gap_s: f64,
    /// Share of slots a spot must be fixed in for its dwell to keep counting.
    #[serde(default = "default_stationary_presence")]
    pub stationary_presence: f64,
    #[serde(default = "default_fire_min_age")]
    pub fire_min_age_s: f64,
    /// Relative rise of heat power (recent over first seen) that counts as growing.
    #[serde(default = "default_fire_growth")]
    pub fire_growth: f64,
    #[serde(default = "default_fire_score")]
    pub fire_score: f64,
    #[serde(default = "default_hot_spot_score")]
    pub hot_spot_score: f64,
    #[serde(default = "default_crowd_min")]
    pub crowd_min_people: usize,
    #[serde(default = "default_crowd_radius")]
    pub crowd_radius_m: f64,
    /// A person's heat power, °C·m²: a small fix counts as heat power / this people.
    #[serde(default = "default_crowd_person_power")]
    pub crowd_person_power: f64,
    /// Fixes above this heat power (vehicles, rooftop units excepted) are not people.
    #[serde(default = "default_crowd_blob_max_power")]
    pub crowd_blob_max_power: f64,
    /// Small fixes a crowd needs within its radius, however warm they are.
    #[serde(default = "default_crowd_min_fixes")]
    pub crowd_min_fixes: usize,
    #[serde(default = "default_true")]
    pub crowd_night_only: bool,
    #[serde(default = "default_crowd_score")]
    pub crowd_score: f64,
    #[serde(default = "default_unclassified_score")]
    pub unclassified_score: f64,
}

impl Default for AnomalyConfig {
    fn default() -> Self {
        Self {
            zone_score: default_zone_score(),
            stationary_s: default_stationary_s(),
            stationary_radius_m: default_stationary_radius(),
            stationary_score: default_stationary_score(),
            spot_gap_s: default_spot_gap(),
            stationary_presence: default_stationary_presence(),
            fire_min_age_s: default_fire_min_age(),
            fire_growth: default_fire_growth(),
            fire_score: default_fire_score(),
            hot_spot_score: default_hot_spot_score(),
            crowd_min_people: default_crowd_min(),
            crowd_radius_m: default_crowd_radius(),
            crowd_person_power: default_crowd_person_power(),
            crowd_blob_max_power: default_crowd_blob_max_power(),
            crowd_min_fixes: default_crowd_min_fixes(),
            crowd_night_only: true,
            crowd_score: default_crowd_score(),
            unclassified_score: default_unclassified_score(),
        }
    }
}

/// Config block for the `thermal_triangulate` stage (deserialized from YAML).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ThermalTriangulateConfig {
    /// Slot length (e.g. "1s").
    #[serde(default = "default_slot")]
    pub slot: String,
    /// How long after a slot ends late readings are still accepted (e.g. "2s").
    #[serde(default = "default_lateness")]
    pub lateness: String,
    #[serde(default)]
    pub sensor: SensorConfig,
    #[serde(default)]
    pub noise: PoseNoiseConfig,
    #[serde(default)]
    pub attenuation_m: AttenuationConfig,
    #[serde(default = "default_night_sun_elev")]
    pub night_sun_elev_deg: f64,
    /// Ground plane height in the datum of `alt_m`.
    #[serde(default)]
    pub terrain_height_m: f64,
    /// Distinct platforms needed for a fix.
    #[serde(default = "default_min_views")]
    pub min_views: usize,
    /// Association gate floor, metres: rays this close always associate.
    #[serde(default = "default_gate_m")]
    pub gate_m: f64,
    /// Association gate in units of the rays' combined σ (wider than `gate_m`
    /// at long range).
    #[serde(default = "default_gate_sigma")]
    pub gate_sigma: f64,
    /// Highest source searched for, metres above the ground.
    #[serde(default = "default_max_height")]
    pub max_height_m: f64,
    /// Rays further than this from straight down (world frame) are ignored.
    #[serde(default = "default_max_off_nadir")]
    pub max_off_nadir_deg: f64,
    /// Rays whose heat power differs from the seed's by more than this factor
    /// do not join its cluster.
    #[serde(default = "default_power_ratio_gate")]
    pub power_ratio_gate: f64,
    /// H3 resolution of the cells output.
    #[serde(default = "default_h3_resolution")]
    pub h3_resolution: u8,
    #[serde(default)]
    pub classes: ClassesConfig,
    #[serde(default)]
    pub zones: Option<ZonesConfig>,
    #[serde(default)]
    pub anomaly: AnomalyConfig,
    /// Tables emitted per closed slot.
    #[serde(default = "default_outputs")]
    pub outputs: Vec<TriangulateOutput>,
    /// Open slots kept at most; older ones are closed early.
    #[serde(default = "default_max_open_slots")]
    pub max_open_slots: usize,
}

impl Default for ThermalTriangulateConfig {
    fn default() -> Self {
        serde_yaml::from_str("{}").expect("all fields have defaults")
    }
}

fn default_slot() -> String { "1s".to_string() }
fn default_lateness() -> String { "2s".to_string() }
fn default_fov() -> [f64; 2] { [90.0, 67.5] }
fn default_pixels() -> [u32; 2] { [32, 24] }
fn default_nedt() -> f64 { 0.01 }
fn default_centroid_px() -> f64 { 0.1 }
fn default_centroid_snr_px() -> f64 { 0.5 }
fn default_gnss_h() -> f64 { 1.5 }
fn default_gnss_v() -> f64 { 2.0 }
fn default_roll_pitch() -> f64 { 0.3 }
fn default_heading_noise() -> f64 { 0.5 }
fn default_atten_day() -> f64 { 4000.0 }
fn default_atten_night() -> f64 { 2500.0 }
fn default_night_sun_elev() -> f64 { -6.0 }
fn default_min_views() -> usize { 2 }
fn default_gate_m() -> f64 { 6.0 }
fn default_gate_sigma() -> f64 { 3.0 }
fn default_max_height() -> f64 { 50.0 }
fn default_max_off_nadir() -> f64 { 75.0 }
fn default_power_ratio_gate() -> f64 { 10.0 }
fn default_h3_resolution() -> u8 { 12 }
fn default_outputs() -> Vec<TriangulateOutput> { vec![TriangulateOutput::Cells] }
fn default_max_open_slots() -> usize { 8 }
fn default_zone_score() -> f64 { 0.8 }
fn default_stationary_s() -> f64 { 20.0 }
fn default_stationary_radius() -> f64 { 8.0 }
fn default_stationary_score() -> f64 { 0.8 }
fn default_spot_gap() -> f64 { 5.0 }
fn default_stationary_presence() -> f64 { 0.8 }
fn default_fire_min_age() -> f64 { 5.0 }
fn default_fire_growth() -> f64 { 0.15 }
fn default_fire_score() -> f64 { 0.95 }
fn default_hot_spot_score() -> f64 { 0.6 }
fn default_crowd_min() -> usize { 12 }
fn default_crowd_radius() -> f64 { 40.0 }
fn default_crowd_person_power() -> f64 { 9.0 }
fn default_crowd_blob_max_power() -> f64 { 120.0 }
fn default_crowd_min_fixes() -> usize { 4 }
fn default_crowd_score() -> f64 { 0.7 }
fn default_unclassified_score() -> f64 { 0.5 }
fn default_true() -> bool { true }

// ─── Classes ──────────────────────────────────────────────────────────────────

/// What a fix is taken to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TargetClass {
    Unknown = 0,
    Person = 1,
    Vehicle = 2,
    Train = 3,
    Fire = 4,
    Rooftop = 5,
}

impl TargetClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Person => "person",
            Self::Vehicle => "vehicle",
            Self::Train => "train",
            Self::Fire => "fire",
            Self::Rooftop => "rooftop",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "unknown" => Self::Unknown,
            "person" => Self::Person,
            "vehicle" => Self::Vehicle,
            "train" => Self::Train,
            "fire" => Self::Fire,
            "rooftop" => Self::Rooftop,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Contrast {
    Positive,
    Negative,
    Any,
}

impl Contrast {
    fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "positive" => Self::Positive,
            "negative" => Self::Negative,
            "any" => Self::Any,
            other => bail!("thermal_triangulate: class contrast '{other}' (expected positive, negative or any)"),
        })
    }

    fn admits(self, sign: f64) -> bool {
        match self {
            Self::Positive => sign > 0.0,
            Self::Negative => sign < 0.0,
            Self::Any => true,
        }
    }
}

/// One class's resolved bounds.
#[derive(Debug, Clone)]
struct ClassRule {
    class: TargetClass,
    min_power: f64,
    max_power: f64,
    min_height: f64,
    max_height: f64,
    area_m2: f64,
    contrast: Contrast,
    zone: Option<String>,
    min_dwell: f64,
}

impl ClassRule {
    #[allow(clippy::too_many_arguments)]
    fn resolve(
        class: TargetClass,
        spec: &ClassSpec,
        power: (f64, f64),
        height: (f64, f64),
        area_m2: f64,
        contrast: Contrast,
        zone: Option<&str>,
        min_dwell: f64,
    ) -> Result<Self> {
        let contrast = match spec.contrast.as_deref() {
            Some(s) => Contrast::parse(s)?,
            None => contrast,
        };
        let zone = match spec.zone.as_deref().or(zone) {
            None | Some("*") | Some("") => None,
            Some(z) => Some(z.to_string()),
        };
        let rule = Self {
            class,
            min_power: spec.min_power.unwrap_or(power.0),
            max_power: spec.max_power.unwrap_or(power.1),
            min_height: spec.min_height_m.unwrap_or(height.0),
            max_height: spec.max_height_m.unwrap_or(height.1),
            area_m2: spec.area_m2.unwrap_or(area_m2),
            contrast,
            zone,
            min_dwell: spec.min_dwell_s.unwrap_or(min_dwell),
        };
        if rule.min_power > rule.max_power || rule.min_height > rule.max_height || rule.area_m2 <= 0.0 {
            bail!("thermal_triangulate: class '{}' has empty bounds or a non-positive area", class.as_str());
        }
        Ok(rule)
    }

    /// Whether a fix fits this class. `in_zone` answers zone-name membership.
    fn matches(&self, fix: &FixCore, in_zone: &dyn Fn(&str) -> bool) -> bool {
        if fix.heat_power < self.min_power || fix.heat_power > self.max_power || !self.contrast.admits(fix.sign) {
            return false;
        }
        let height_ok = if self.class == TargetClass::Rooftop {
            // Clutter at roof height: the whole 1σ interval must clear the minimum,
            // so a poorly-determined street-level height is not taken for a roof.
            fix.height - fix.height_sigma >= self.min_height && fix.height <= self.max_height
        } else {
            fix.height + fix.height_sigma >= self.min_height && fix.height - fix.height_sigma <= self.max_height
        };
        height_ok && self.zone.as_deref().is_none_or(in_zone)
    }
}

// ─── Geometry ─────────────────────────────────────────────────────────────────

const EARTH_RADIUS_M: f64 = 6_371_008.8;

/// Equirectangular projection around a reference point: x east, y north, metres.
#[derive(Debug, Clone, Copy)]
struct Projection {
    lat0: f64,
    lon0: f64,
    m_per_deg_lat: f64,
    m_per_deg_lon: f64,
}

impl Projection {
    fn new(lat0: f64, lon0: f64) -> Self {
        let m_per_deg_lat = EARTH_RADIUS_M * std::f64::consts::PI / 180.0;
        Self { lat0, lon0, m_per_deg_lat, m_per_deg_lon: m_per_deg_lat * lat0.to_radians().cos() }
    }

    fn forward(&self, lat: f64, lon: f64) -> (f64, f64) {
        ((lon - self.lon0) * self.m_per_deg_lon, (lat - self.lat0) * self.m_per_deg_lat)
    }

    fn inverse(&self, x: f64, y: f64) -> (f64, f64) {
        (self.lat0 + y / self.m_per_deg_lat, self.lon0 + x / self.m_per_deg_lon)
    }
}

/// Body-frame line of sight (x nose, y starboard, z down) rotated to
/// north-east-down by `Rz(heading)·Ry(pitch)·Rx(roll)`.
pub fn body_to_ned(az_deg: f64, off_nadir_deg: f64, heading_deg: f64, pitch_deg: f64, roll_deg: f64) -> [f64; 3] {
    let (sa, ca) = az_deg.to_radians().sin_cos();
    let (sn, cn) = off_nadir_deg.to_radians().sin_cos();
    let b = [sn * ca, sn * sa, cn];
    let (sy, cy) = heading_deg.to_radians().sin_cos();
    let (sp, cp) = pitch_deg.to_radians().sin_cos();
    let (sr, cr) = roll_deg.to_radians().sin_cos();
    [
        cp * cy * b[0] + (sr * sp * cy - cr * sy) * b[1] + (cr * sp * cy + sr * sy) * b[2],
        cp * sy * b[0] + (sr * sp * sy + cr * cy) * b[1] + (cr * sp * sy - sr * cy) * b[2],
        -sp * b[0] + sr * cp * b[1] + cr * cp * b[2],
    ]
}

fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

fn sub(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
}

fn inv3(m: &[[f64; 3]; 3]) -> Option<[[f64; 3]; 3]> {
    let c00 = m[1][1] * m[2][2] - m[1][2] * m[2][1];
    let c01 = m[1][2] * m[2][0] - m[1][0] * m[2][2];
    let c02 = m[1][0] * m[2][1] - m[1][1] * m[2][0];
    let det = m[0][0] * c00 + m[0][1] * c01 + m[0][2] * c02;
    if !det.is_finite() || det.abs() < 1e-18 {
        return None;
    }
    let k = 1.0 / det;
    Some([
        [c00 * k, (m[0][2] * m[2][1] - m[0][1] * m[2][2]) * k, (m[0][1] * m[1][2] - m[0][2] * m[1][1]) * k],
        [c01 * k, (m[0][0] * m[2][2] - m[0][2] * m[2][0]) * k, (m[0][2] * m[1][0] - m[0][0] * m[1][2]) * k],
        [c02 * k, (m[0][1] * m[2][0] - m[0][0] * m[2][1]) * k, (m[0][0] * m[1][1] - m[0][1] * m[1][0]) * k],
    ])
}

/// One peak's line of sight, in the slot's local frame.
#[derive(Debug, Clone)]
struct Ray {
    /// Platform identity (hash of `drone_id`).
    drone: u64,
    /// Origin (reported platform position), east-north-up metres above the ground.
    origin: [f64; 3],
    /// Unit direction, east-north-up.
    dir: [f64; 3],
    /// Angular σ of the line of sight, radians (centroid, blob, attitude).
    sigma_ang: f64,
    /// Origin σ perpendicular to the ray, metres (GNSS).
    sigma_pos: f64,
    intensity: f64,
    snr: f64,
    /// Body-frame off-nadir angle, radians (for the heat-power estimate).
    cos_body_n: f64,
    /// Attenuation length for this ray, metres.
    atten_m: f64,
}

impl Ray {
    /// Perpendicular position σ² at `range` metres along the ray.
    fn var_at(&self, range: f64) -> f64 {
        let a = range * self.sigma_ang;
        a * a + self.sigma_pos * self.sigma_pos
    }

    fn sign(&self) -> f64 {
        if self.intensity < 0.0 { -1.0 } else { 1.0 }
    }

    /// Point at height `z` (east-north-up).
    fn at_height(&self, z: f64) -> [f64; 3] {
        let t = (self.origin[2] - z) / -self.dir[2];
        [self.origin[0] + t * self.dir[0], self.origin[1] + t * self.dir[1], z]
    }
}

// ─── Readings & slots ─────────────────────────────────────────────────────────

/// One sensor reading's reported pose.
#[derive(Debug, Clone)]
pub struct Reading {
    pub drone: u64,
    pub lat: f64,
    pub lon: f64,
    pub alt_m: f64,
    pub heading_deg: f64,
    pub pitch_deg: f64,
    pub roll_deg: f64,
    /// NaN when the input has no `sun_elev_deg`.
    pub sun_elev_deg: f64,
}

/// One heat peak of a reading.
#[derive(Debug, Clone, Copy)]
pub struct Peak {
    pub az_deg: f64,
    pub off_nadir_deg: f64,
    pub intensity_c: f64,
    pub width_px: f64,
}

/// Readings and peaks collected for one slot.
#[derive(Debug, Default, Clone)]
pub struct SlotBuffer {
    readings: Vec<Reading>,
    /// (reading index, peak)
    peaks: Vec<(u32, Peak)>,
}

impl SlotBuffer {
    pub fn push(&mut self, reading: Reading, peaks: impl IntoIterator<Item = Peak>) {
        let idx = self.readings.len() as u32;
        self.readings.push(reading);
        self.peaks.extend(peaks.into_iter().map(|p| (idx, p)));
    }

    pub fn num_readings(&self) -> usize {
        self.readings.len()
    }
}

// ─── Fixes ────────────────────────────────────────────────────────────────────

/// Geometry and photometry of one triangulated cluster.
#[derive(Debug, Clone)]
struct FixCore {
    pos: [f64; 3],
    height: f64,
    height_sigma: f64,
    err_major: f64,
    err_minor: f64,
    err_angle_deg: f64,
    views: usize,
    residual: f64,
    intensity: f64,
    heat_power: f64,
    sign: f64,
}

/// A located, classified and scored heat source.
#[derive(Debug, Clone)]
pub struct Fix {
    pub lat: f64,
    pub lon: f64,
    pub height_m: f64,
    pub height_sigma_m: f64,
    pub err_major_m: f64,
    pub err_minor_m: f64,
    pub err_angle_deg: f64,
    pub views: usize,
    pub residual_m: f64,
    pub intensity_c: f64,
    pub heat_power: f64,
    pub delta_t_c: f64,
    pub class: TargetClass,
    pub anomaly: f64,
    pub reasons: Vec<String>,
    pub dwell_s: f64,
    /// Cells the target covers at `h3_resolution` (first = the fix's own cell).
    pub cells: Vec<u64>,
}

impl Fix {
    pub fn reason_str(&self) -> String {
        self.reasons.join(",")
    }
}

// ─── Zones ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Active {
    Always,
    Night,
    Day,
}

#[derive(Debug, Clone)]
struct Zone {
    name: String,
    active: Active,
    stationary: bool,
    classes: Option<Vec<TargetClass>>,
    exempt: Vec<TargetClass>,
}

impl Zone {
    fn active(&self, night: bool) -> bool {
        match self.active {
            Active::Always => true,
            Active::Night => night,
            Active::Day => !night,
        }
    }

    fn flags(&self, class: TargetClass) -> bool {
        if self.exempt.contains(&class) {
            return false;
        }
        match &self.classes {
            Some(list) => list.contains(&class),
            None => class != TargetClass::Rooftop,
        }
    }
}

#[derive(Debug, Clone)]
struct ZonePolygon {
    zone: u32,
    /// Rings as (lon, lat); even-odd rule, so holes need no special case.
    rings: Vec<Vec<[f64; 2]>>,
    bbox: [f64; 4],
}

/// Anomaly zones from GeoJSON, with a coarse grid index over polygon bounds.
#[derive(Debug, Clone)]
pub struct ZoneIndex {
    zones: Vec<Zone>,
    polygons: Vec<ZonePolygon>,
    grid: HashMap<(i32, i32), Vec<u32>>,
}

const ZONE_GRID_DEG: f64 = 0.005;

impl ZoneIndex {
    /// Load a GeoJSON FeatureCollection; `rules` override feature properties by zone name.
    pub fn load(path: &str, rules: &HashMap<String, ZoneRuleConfig>) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("thermal_triangulate: reading zones file '{path}'"))?;
        Self::from_geojson(&text, rules).with_context(|| format!("thermal_triangulate: zones file '{path}'"))
    }

    pub fn from_geojson(text: &str, rules: &HashMap<String, ZoneRuleConfig>) -> Result<Self> {
        let doc: serde_json::Value = serde_json::from_str(text).context("not valid JSON")?;
        let features = doc.get("features").and_then(|f| f.as_array())
            .context("not a GeoJSON FeatureCollection (no 'features' array)")?;
        let mut index = Self { zones: Vec::new(), polygons: Vec::new(), grid: HashMap::new() };
        for (fi, feature) in features.iter().enumerate() {
            let props = feature.get("properties").cloned().unwrap_or(serde_json::Value::Null);
            let name = props.get("name").and_then(|v| v.as_str())
                .with_context(|| format!("feature {fi} has no 'name' property"))?.to_string();
            let rule = rules.get(&name).cloned().unwrap_or_default();
            let prop_str = |k: &str| props.get(k).and_then(|v| v.as_str()).map(str::to_string);
            let prop_list = |k: &str| props.get(k).and_then(|v| v.as_array()).map(|a| {
                a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect::<Vec<_>>()
            });
            let active = match rule.active.or_else(|| prop_str("active")).as_deref() {
                None | Some("always") => Active::Always,
                Some("night") => Active::Night,
                Some("day") => Active::Day,
                Some(other) => bail!("zone '{name}': active '{other}' (expected always, night or day)"),
            };
            let stationary = match rule.rule.or_else(|| prop_str("rule")).as_deref() {
                None | Some("") => false,
                Some("stationary") => true,
                Some(other) => bail!("zone '{name}': rule '{other}' (expected stationary)"),
            };
            let parse_classes = |list: Vec<String>| -> Result<Vec<TargetClass>> {
                list.iter().map(|c| TargetClass::parse(c)
                    .with_context(|| format!("zone '{name}': unknown class '{c}'"))).collect()
            };
            let classes = rule.classes.or_else(|| prop_list("classes")).map(parse_classes).transpose()?;
            let exempt = parse_classes(rule.exempt.or_else(|| prop_list("exempt")).unwrap_or_default())?;
            let zone_idx = index.zones.len() as u32;
            index.zones.push(Zone { name: name.clone(), active, stationary, classes, exempt });

            let geom = feature.get("geometry").with_context(|| format!("zone '{name}' has no geometry"))?;
            let coords = geom.get("coordinates").with_context(|| format!("zone '{name}' has no coordinates"))?;
            let polys: Vec<&serde_json::Value> = match geom.get("type").and_then(|t| t.as_str()) {
                Some("Polygon") => vec![coords],
                Some("MultiPolygon") => coords.as_array().map(|a| a.iter().collect()).unwrap_or_default(),
                other => bail!("zone '{name}': geometry {other:?} (expected Polygon or MultiPolygon)"),
            };
            for poly in polys {
                let rings: Vec<Vec<[f64; 2]>> = poly.as_array().map(|rings| rings.iter().map(|ring| {
                    ring.as_array().map(|pts| pts.iter().filter_map(|p| {
                        let p = p.as_array()?;
                        Some([p.first()?.as_f64()?, p.get(1)?.as_f64()?])
                    }).collect()).unwrap_or_default()
                }).filter(|r: &Vec<[f64; 2]>| r.len() >= 3).collect()).unwrap_or_default();
                if rings.is_empty() {
                    continue;
                }
                let mut bbox = [f64::MAX, f64::MAX, f64::MIN, f64::MIN];
                for p in rings.iter().flatten() {
                    bbox = [bbox[0].min(p[0]), bbox[1].min(p[1]), bbox[2].max(p[0]), bbox[3].max(p[1])];
                }
                let pi = index.polygons.len() as u32;
                let (gx0, gy0) = zone_grid_key(bbox[0], bbox[1]);
                let (gx1, gy1) = zone_grid_key(bbox[2], bbox[3]);
                for gx in gx0..=gx1 {
                    for gy in gy0..=gy1 {
                        index.grid.entry((gx, gy)).or_default().push(pi);
                    }
                }
                index.polygons.push(ZonePolygon { zone: zone_idx, rings, bbox });
            }
        }
        Ok(index)
    }

    /// Indices of the zones containing (lat, lon).
    fn containing(&self, lat: f64, lon: f64) -> Vec<u32> {
        let mut out: Vec<u32> = Vec::new();
        let Some(candidates) = self.grid.get(&zone_grid_key(lon, lat)) else { return out };
        for &pi in candidates {
            let poly = &self.polygons[pi as usize];
            if out.contains(&poly.zone)
                || lon < poly.bbox[0] || lon > poly.bbox[2] || lat < poly.bbox[1] || lat > poly.bbox[3]
            {
                continue;
            }
            let mut inside = false;
            for ring in &poly.rings {
                let mut j = ring.len() - 1;
                for i in 0..ring.len() {
                    let (xi, yi, xj, yj) = (ring[i][0], ring[i][1], ring[j][0], ring[j][1]);
                    if (yi > lat) != (yj > lat) && lon < (xj - xi) * (lat - yi) / (yj - yi) + xi {
                        inside = !inside;
                    }
                    j = i;
                }
            }
            if inside {
                out.push(poly.zone);
            }
        }
        out
    }

    pub fn len(&self) -> usize {
        self.zones.len()
    }

    pub fn is_empty(&self) -> bool {
        self.zones.is_empty()
    }
}

fn zone_grid_key(lon: f64, lat: f64) -> (i32, i32) {
    ((lon / ZONE_GRID_DEG).floor() as i32, (lat / ZONE_GRID_DEG).floor() as i32)
}

// ─── Per-place state ──────────────────────────────────────────────────────────

/// A place where fixes keep appearing (stationary targets, fires).
#[derive(Debug, Clone)]
struct Spot {
    lat: f64,
    lon: f64,
    hits: u32,
    first_ts: i64,
    last_ts: i64,
    /// Start of the current run of fire-class fixes here, if any.
    hot_since: Option<i64>,
    /// Mean heat power of the run's first three fixes.
    hot_first_power: f64,
    hot_first_hits: u32,
    /// Recent heat power of the run (exponential average).
    hot_recent_power: f64,
}

impl Spot {
    /// Track the run of fire-class fixes: a run starts with the first hot fix and
    /// ends with the first fix that is not (missed slots within `spot_gap_s` do not end it).
    fn update_hot(&mut self, slot_start: i64, hot: bool, power: f64) {
        if !hot {
            self.hot_since = None;
        } else if self.hot_since.is_none() {
            self.hot_since = Some(slot_start);
            (self.hot_first_power, self.hot_first_hits, self.hot_recent_power) = (power, 1, power);
        } else {
            if self.hot_first_hits < 3 {
                let n = self.hot_first_hits as f64;
                self.hot_first_power = (self.hot_first_power * n + power) / (n + 1.0);
                self.hot_first_hits += 1;
            }
            self.hot_recent_power = 0.7 * self.hot_recent_power + 0.3 * power;
        }
    }
}

/// What a fix's spot says about it.
#[derive(Debug, Clone, Copy, Default)]
struct SpotInfo {
    /// Seconds the spot has been seen (first fix to this slot).
    dwell_s: f64,
    /// Seconds of the current run of fire-class fixes (0 if not hot).
    hot_s: f64,
    /// The run's heat power has risen by `fire_growth` since it started.
    growing: bool,
}

/// Spots seen within the last `spot_gap_s`; matched to each slot's fixes.
#[derive(Debug, Default, Clone)]
pub struct SpotTracker {
    spots: Vec<Spot>,
}

impl SpotTracker {
    pub fn len(&self) -> usize {
        self.spots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.spots.is_empty()
    }

    /// Match fixes (strongest first) to the nearest unmatched spot within
    /// `stationary_radius_m`, or start a new spot. `hot[i]`: fix `i` is fire-class.
    fn update(&mut self, slot_start: i64, slot_secs: i64, fixes: &[FixCore], hot: &[bool], proj: &Projection, cfg: &AnomalyConfig) -> Vec<SpotInfo> {
        let gap = cfg.spot_gap_s.ceil() as i64;
        self.spots.retain(|s| s.last_ts >= slot_start - gap);
        let radius = cfg.stationary_radius_m.max(0.5);
        let cell = |x: f64, y: f64| ((x / radius).floor() as i64, (y / radius).floor() as i64);
        let mut grid: HashMap<(i64, i64), Vec<usize>> = HashMap::new();
        let spot_xy: Vec<(f64, f64)> = self.spots.iter().map(|s| proj.forward(s.lat, s.lon)).collect();
        for (i, &(x, y)) in spot_xy.iter().enumerate() {
            grid.entry(cell(x, y)).or_default().push(i);
        }
        let mut matched = vec![false; self.spots.len()];
        let mut order: Vec<usize> = (0..fixes.len()).collect();
        order.sort_by(|&a, &b| fixes[b].heat_power.total_cmp(&fixes[a].heat_power).then(a.cmp(&b)));
        let mut out = vec![SpotInfo::default(); fixes.len()];
        for fi in order {
            let f = &fixes[fi];
            let (cx, cy) = cell(f.pos[0], f.pos[1]);
            let mut best: Option<(usize, f64)> = None;
            for dx in -1..=1 {
                for dy in -1..=1 {
                    for &si in grid.get(&(cx + dx, cy + dy)).map(Vec::as_slice).unwrap_or(&[]) {
                        if matched[si] || self.spots[si].last_ts >= slot_start {
                            continue;
                        }
                        let d = (spot_xy[si].0 - f.pos[0]).hypot(spot_xy[si].1 - f.pos[1]);
                        if d <= radius && best.is_none_or(|(_, bd)| d < bd) {
                            best = Some((si, d));
                        }
                    }
                }
            }
            let (lat, lon) = proj.inverse(f.pos[0], f.pos[1]);
            let si = match best {
                Some((si, _)) => {
                    matched[si] = true;
                    let s = &mut self.spots[si];
                    let n = s.hits as f64;
                    s.lat = (s.lat * n + lat) / (n + 1.0);
                    s.lon = (s.lon * n + lon) / (n + 1.0);
                    s.hits += 1;
                    s.last_ts = slot_start;
                    // Dwell counts a steady presence only: an intermittent run
                    // (passing traffic) starts again from this slot.
                    let expected = ((slot_start - s.first_ts) / slot_secs.max(1) + 1) as f64;
                    if (s.hits as f64) < cfg.stationary_presence * expected {
                        s.first_ts = slot_start;
                        s.hits = 1;
                    }
                    si
                }
                None => {
                    self.spots.push(Spot {
                        lat, lon, hits: 1, first_ts: slot_start, last_ts: slot_start,
                        hot_since: None, hot_first_power: 0.0, hot_first_hits: 0, hot_recent_power: 0.0,
                    });
                    matched.push(true);
                    self.spots.len() - 1
                }
            };
            let s = &mut self.spots[si];
            s.update_hot(slot_start, hot[fi], f.heat_power);
            out[fi] = SpotInfo {
                dwell_s: (slot_start - s.first_ts) as f64,
                hot_s: s.hot_since.map_or(0.0, |t| (slot_start - t) as f64),
                growing: s.hot_first_hits >= 3 && s.hot_recent_power >= s.hot_first_power * (1.0 + cfg.fire_growth),
            };
        }
        out
    }
}

// ─── Resolved parameters ──────────────────────────────────────────────────────

#[derive(Debug, Clone)]
struct Params {
    slot_secs: i64,
    lateness_secs: i64,
    pixel_rad: f64,
    nedt_c: f64,
    centroid_px: f64,
    centroid_snr_px: f64,
    gnss_h: f64,
    gnss_v: f64,
    roll_pitch_rad: f64,
    heading_rad: f64,
    atten_day: f64,
    atten_night: f64,
    night_sun_elev: f64,
    ground_m: f64,
    min_views: usize,
    gate_m: f64,
    gate_chi2: f64,
    max_height: f64,
    min_cos_off_nadir: f64,
    power_ratio_gate: f64,
    resolution: Resolution,
    classes: Vec<ClassRule>,
    unknown_area_m2: f64,
    anomaly: AnomalyConfig,
    max_open_slots: usize,
}

/// Height prior (mean, σ) of the least-squares fix: weak enough that any
/// usable view geometry dominates, strong enough to keep near-parallel views solvable.
const HEIGHT_PRIOR: (f64, f64) = (1.0, 30.0);
/// Candidate pairs evaluated per seed (smallest closest-approach first).
const MAX_SEED_PARTNERS: usize = 8;
/// Sources are accepted down to this far below the ground plane (height noise).
const BELOW_GROUND_TOLERANCE_M: f64 = 3.0;

impl Params {
    fn from_config(cfg: &ThermalTriangulateConfig) -> Result<Self> {
        use crate::config::pipeline::parse_duration_secs;
        let slot_secs = parse_duration_secs(&cfg.slot) as i64;
        let lateness_secs = parse_duration_secs(&cfg.lateness) as i64;
        if slot_secs < 1 {
            bail!("thermal_triangulate: slot must be at least 1s (got '{}')", cfg.slot);
        }
        let s = &cfg.sensor;
        if s.pixels[0] == 0 || s.pixels[1] == 0 || s.fov_deg[0] <= 0.0 || s.fov_deg[1] <= 0.0 || s.nedt_c <= 0.0 {
            bail!("thermal_triangulate: sensor fov_deg, pixels and nedt_c must be positive");
        }
        // Equiangular pixels; the mean pitch of the two axes (equal for the default sensor).
        let pixel_rad = 0.5 * (s.fov_deg[0] / s.pixels[0] as f64 + s.fov_deg[1] / s.pixels[1] as f64).to_radians();
        if cfg.min_views < 2 {
            bail!("thermal_triangulate: min_views must be at least 2 (got {})", cfg.min_views);
        }
        if cfg.gate_m <= 0.0 || cfg.gate_sigma <= 0.0 || cfg.max_height_m <= 0.0 || cfg.power_ratio_gate < 1.0 {
            bail!("thermal_triangulate: gate_m, gate_sigma and max_height_m must be positive, power_ratio_gate >= 1");
        }
        if cfg.outputs.is_empty() {
            bail!("thermal_triangulate: outputs must name at least one of cells, fixes");
        }
        let resolution = Resolution::try_from(cfg.h3_resolution)
            .with_context(|| format!("thermal_triangulate: invalid h3_resolution {} (0-15)", cfg.h3_resolution))?;
        let c = &cfg.classes;
        use TargetClass::*;
        let classes = vec![
            ClassRule::resolve(Train, &c.train, (400.0, 20_000.0), (-3.0, 8.0), 60.0, Contrast::Positive, Some("rail_corridor"), 0.0)?,
            ClassRule::resolve(Fire, &c.fire, (250.0, 1e7), (-3.0, 4.0), 3.0, Contrast::Positive, None, 5.0)?,
            ClassRule::resolve(Rooftop, &c.rooftop, (2.0, 400.0), (4.0, 80.0), 1.5, Contrast::Any, None, 0.0)?,
            ClassRule::resolve(Vehicle, &c.vehicle, (25.0, 2500.0), (-3.0, 4.0), 3.5, Contrast::Positive, None, 0.0)?,
            ClassRule::resolve(Person, &c.person, (2.0, 25.0), (-3.0, 3.0), 0.6, Contrast::Any, None, 0.0)?,
        ];
        Ok(Self {
            slot_secs,
            lateness_secs,
            pixel_rad,
            nedt_c: s.nedt_c,
            centroid_px: s.centroid_px,
            centroid_snr_px: s.centroid_snr_px,
            gnss_h: cfg.noise.gnss_h_m,
            gnss_v: cfg.noise.gnss_v_m,
            roll_pitch_rad: cfg.noise.roll_pitch_deg.to_radians(),
            heading_rad: cfg.noise.heading_deg.to_radians(),
            atten_day: cfg.attenuation_m.day,
            atten_night: cfg.attenuation_m.night,
            night_sun_elev: cfg.night_sun_elev_deg,
            ground_m: cfg.terrain_height_m,
            min_views: cfg.min_views,
            gate_m: cfg.gate_m,
            gate_chi2: cfg.gate_sigma * cfg.gate_sigma,
            max_height: cfg.max_height_m,
            min_cos_off_nadir: cfg.max_off_nadir_deg.clamp(1.0, 89.0).to_radians().cos(),
            power_ratio_gate: cfg.power_ratio_gate,
            resolution,
            classes,
            unknown_area_m2: c.unknown_area_m2.unwrap_or(1.0),
            anomaly: cfg.anomaly.clone(),
            max_open_slots: cfg.max_open_slots.max(1),
        })
    }

    fn slot_of(&self, event_ts: i64) -> i64 {
        event_ts.div_euclid(self.slot_secs) * self.slot_secs
    }

    fn area_of(&self, class: TargetClass) -> f64 {
        self.classes.iter().find(|r| r.class == class).map_or(self.unknown_area_m2, |r| r.area_m2)
    }
}

// ─── Triangulation ────────────────────────────────────────────────────────────

/// Rays of one slot with their ground-grid index.
struct SlotRays {
    rays: Vec<Ray>,
    grid: HashMap<(i32, i32), Vec<u32>>,
    cell_m: f64,
}

impl SlotRays {
    fn key(&self, x: f64, y: f64) -> (i32, i32) {
        ((x / self.cell_m).floor() as i32, (y / self.cell_m).floor() as i32)
    }
}

/// A candidate cluster: (ray index, normalised distance²) per platform.
type Support = Vec<(usize, f64)>;

impl Params {
    /// Peaks → rays in the slot frame, hashed by the ground segment they sweep.
    fn build_rays(&self, buf: &SlotBuffer, proj: &Projection, night: bool) -> SlotRays {
        let atten = if night { self.atten_night } else { self.atten_day };
        let mut rays = Vec::with_capacity(buf.peaks.len());
        for (ri, peak) in &buf.peaks {
            let r = &buf.readings[*ri as usize];
            let height = r.alt_m - self.ground_m;
            if height.is_nan() || height <= 1.0 || !peak.intensity_c.is_finite() || peak.intensity_c == 0.0 {
                continue;
            }
            let ned = body_to_ned(peak.az_deg, peak.off_nadir_deg, r.heading_deg, r.pitch_deg, r.roll_deg);
            let cos_w = ned[2];
            if cos_w.is_nan() || cos_w < self.min_cos_off_nadir {
                continue;
            }
            let sin_w = (1.0 - cos_w * cos_w).max(0.0).sqrt();
            let (x, y) = proj.forward(r.lat, r.lon);
            let snr = peak.intensity_c.abs() / self.nedt_c;
            let centroid = (self.centroid_px + self.centroid_snr_px / snr.max(1.0)) * self.pixel_rad;
            let blob = 0.3 * (peak.width_px - 1.0).max(0.0) * self.pixel_rad;
            let heading = self.heading_rad * sin_w;
            let sigma_ang = (centroid * centroid + blob * blob + self.roll_pitch_rad * self.roll_pitch_rad + heading * heading).sqrt();
            let sigma_pos = (self.gnss_h * self.gnss_h * (1.0 + cos_w * cos_w) / 2.0
                + self.gnss_v * self.gnss_v * sin_w * sin_w / 2.0).sqrt();
            rays.push(Ray {
                drone: r.drone,
                origin: [x, y, height],
                dir: [ned[1], ned[0], -ned[2]],
                sigma_ang,
                sigma_pos,
                intensity: peak.intensity_c,
                snr,
                cos_body_n: peak.off_nadir_deg.to_radians().cos().max(0.05),
                atten_m: atten,
            });
        }
        let cell_m = 2.0 * self.gate_m;
        let mut slot = SlotRays { rays, grid: HashMap::new(), cell_m };
        for (i, ray) in slot.rays.iter().enumerate() {
            let top = self.max_height.min(ray.origin[2] - 1.0);
            let a = ray.at_height(-BELOW_GROUND_TOLERANCE_M);
            let b = ray.at_height(top);
            // Grow the swept segment by the ray's reach, so that every point it can
            // support finds it in the point's own cell.
            let reach = self.reach(ray, (ray.origin[2] + BELOW_GROUND_TOLERANCE_M) / -ray.dir[2]);
            let (k0, k1) = (
                slot.key(a[0].min(b[0]) - reach, a[1].min(b[1]) - reach),
                slot.key(a[0].max(b[0]) + reach, a[1].max(b[1]) + reach),
            );
            for kx in k0.0..=k1.0 {
                for ky in k0.1..=k1.1 {
                    slot.grid.entry((kx, ky)).or_default().push(i as u32);
                }
            }
        }
        slot
    }

    /// Association gate on a squared distance and its σ-normalised square:
    /// within `gate_sigma`, or within `gate_m` whatever the σ (a floor that
    /// keeps an optimistic noise model from splitting a source in two).
    fn within_gate(&self, dist2: f64, chi2: f64) -> bool {
        chi2 <= self.gate_chi2 || dist2 <= self.gate_m * self.gate_m
    }

    /// Furthest a ray can be from a point it supports: the gate at its longest range.
    fn reach(&self, ray: &Ray, max_range: f64) -> f64 {
        self.gate_m.max(self.gate_chi2.sqrt() * ray.var_at(max_range).sqrt())
    }

    /// Heat power of a ray at `range` metres, °C·m².
    fn ray_power(&self, ray: &Ray, range: f64) -> f64 {
        let foot = range * self.pixel_rad;
        ray.intensity.abs() * foot * foot / ray.cos_body_n * (range / ray.atten_m).exp()
    }

    /// Rays (one per platform, best first) supporting a source at `p`.
    fn gather(&self, slot: &SlotRays, p: [f64; 3], seed: usize, assigned: &[bool]) -> Support {
        let Some(cell) = slot.grid.get(&slot.key(p[0], p[1])) else { return Vec::new() };
        let s = &slot.rays[seed];
        let seed_range = dot(sub(p, s.origin), s.dir);
        if seed_range <= 0.0 {
            return Vec::new();
        }
        let seed_power = self.ray_power(s, seed_range);
        let mut found: Vec<(u64, usize, f64)> = Vec::new();
        for &k in cell {
            let k = k as usize;
            let ray = &slot.rays[k];
            if assigned[k] || ray.sign() != s.sign() {
                continue;
            }
            let v = sub(p, ray.origin);
            let range = dot(v, ray.dir);
            if range <= 0.0 {
                continue;
            }
            let perp2 = (dot(v, v) - range * range).max(0.0);
            let chi2 = perp2 / ray.var_at(range);
            if !self.within_gate(perp2, chi2) {
                continue;
            }
            let ratio = self.ray_power(ray, range) / seed_power;
            if ratio > self.power_ratio_gate || ratio * self.power_ratio_gate < 1.0 {
                continue;
            }
            found.push((ray.drone, k, chi2));
        }
        found.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.total_cmp(&b.2)).then(a.1.cmp(&b.1)));
        found.dedup_by_key(|f| f.0);
        found.into_iter().map(|(_, k, chi2)| (k, chi2)).collect()
    }

    /// Weighted least-squares intersection; `guess` sets each ray's range for its weight.
    fn solve(&self, slot: &SlotRays, support: &Support, guess: [f64; 3]) -> Option<([f64; 3], [[f64; 3]; 3])> {
        let (z0, zs) = HEIGHT_PRIOR;
        let wz = 1.0 / (zs * zs);
        let mut a = [[0.0; 3]; 3];
        let mut b = [0.0, 0.0, z0 * wz];
        a[2][2] = wz;
        for &(k, _) in support {
            let ray = &slot.rays[k];
            let range = dot(sub(guess, ray.origin), ray.dir).max(1.0);
            let w = 1.0 / ray.var_at(range);
            let d = ray.dir;
            for i in 0..3 {
                for j in 0..3 {
                    let m = if i == j { 1.0 } else { 0.0 } - d[i] * d[j];
                    a[i][j] += w * m;
                    b[i] += w * m * ray.origin[j];
                }
            }
        }
        let cov = inv3(&a)?;
        let p = [
            dot(cov[0], b),
            dot(cov[1], b),
            dot(cov[2], b),
        ];
        p.iter().all(|v| v.is_finite()).then_some((p, cov))
    }

    /// Associate the slot's rays into fixes (geometry and photometry only).
    fn triangulate(&self, slot: &SlotRays) -> Vec<FixCore> {
        let n = slot.rays.len();
        let mut assigned = vec![false; n];
        let mut stamp = vec![usize::MAX; n];
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by(|&a, &b| slot.rays[b].snr.total_cmp(&slot.rays[a].snr).then(a.cmp(&b)));
        let z_range = -BELOW_GROUND_TOLERANCE_M..=self.max_height;
        let mut fixes = Vec::new();

        for &seed in &order {
            if assigned[seed] {
                continue;
            }
            let r = &slot.rays[seed];
            // Candidate points: closest approaches to rays of other platforms.
            let mut partners: Vec<(f64, [f64; 3])> = Vec::new();
            let top = self.max_height.min(r.origin[2] - 1.0);
            let (a, b) = (r.at_height(-BELOW_GROUND_TOLERANCE_M), r.at_height(top));
            let (k0, k1) = (slot.key(a[0].min(b[0]), a[1].min(b[1])), slot.key(a[0].max(b[0]), a[1].max(b[1])));
            for kx in k0.0..=k1.0 {
                for ky in k0.1..=k1.1 {
                    for &q in slot.grid.get(&(kx, ky)).map(Vec::as_slice).unwrap_or(&[]) {
                        let q = q as usize;
                        if stamp[q] == seed || assigned[q] {
                            continue;
                        }
                        stamp[q] = seed;
                        let o = &slot.rays[q];
                        if o.drone == r.drone || o.sign() != r.sign() {
                            continue;
                        }
                        let w0 = sub(r.origin, o.origin);
                        let bb = dot(r.dir, o.dir);
                        let denom = 1.0 - bb * bb;
                        if denom < 1e-9 {
                            continue;
                        }
                        let (d, e) = (dot(r.dir, w0), dot(o.dir, w0));
                        let s = (bb * e - d) / denom;
                        let t = (e - bb * d) / denom;
                        if s <= 0.0 || t <= 0.0 {
                            continue;
                        }
                        let p1 = [r.origin[0] + s * r.dir[0], r.origin[1] + s * r.dir[1], r.origin[2] + s * r.dir[2]];
                        let p2 = [o.origin[0] + t * o.dir[0], o.origin[1] + t * o.dir[1], o.origin[2] + t * o.dir[2]];
                        let mid = [(p1[0] + p2[0]) / 2.0, (p1[1] + p2[1]) / 2.0, (p1[2] + p2[2]) / 2.0];
                        if !z_range.contains(&mid[2]) {
                            continue;
                        }
                        let gap = sub(p1, p2);
                        let miss2 = dot(gap, gap);
                        let chi2 = miss2 / (r.var_at(s) + o.var_at(t));
                        if !self.within_gate(miss2, chi2) {
                            continue;
                        }
                        partners.push((chi2, mid));
                    }
                }
            }
            if partners.is_empty() {
                continue;
            }
            partners.sort_by(|a, b| a.0.total_cmp(&b.0));
            partners.truncate(MAX_SEED_PARTNERS);

            // Best-supported candidate point.
            let score = |s: &Support| (s.len(), -s.iter().map(|x| x.1).sum::<f64>());
            let mut best: Option<(Support, [f64; 3])> = None;
            for (_, mid) in &partners {
                let support = self.gather(slot, *mid, seed, &assigned);
                if support.len() >= 2 && best.as_ref().is_none_or(|(b, _)| score(&support) > score(b)) {
                    best = Some((support, *mid));
                }
            }
            let Some((mut support, mut p)) = best else { continue };
            if support.len() < self.min_views {
                continue;
            }
            // Refine: solve, then re-gather around the solution (three rounds).
            let mut converged = true;
            for _ in 0..3 {
                let next = match self.solve(slot, &support, p) {
                    Some((solved, _)) => {
                        p = solved;
                        self.gather(slot, p, seed, &assigned)
                    }
                    None => Vec::new(),
                };
                if next.len() < self.min_views {
                    converged = false;
                    break;
                }
                support = next;
            }
            if !converged {
                continue;
            }
            let Some((p, cov)) = self.solve(slot, &support, p) else { continue };
            if !z_range.contains(&p[2]) {
                continue;
            }
            fixes.push(self.fix_core(slot, &support, p, cov));
            for &(k, _) in &support {
                assigned[k] = true;
            }
        }
        fixes
    }

    fn fix_core(&self, slot: &SlotRays, support: &Support, p: [f64; 3], cov: [[f64; 3]; 3]) -> FixCore {
        let mut powers = Vec::with_capacity(support.len());
        let (mut perp_sum, mut intensity_sum) = (0.0, 0.0);
        for &(k, _) in support {
            let ray = &slot.rays[k];
            let v = sub(p, ray.origin);
            let range = dot(v, ray.dir).max(1.0);
            perp_sum += (dot(v, v) - range * range).max(0.0);
            intensity_sum += ray.intensity;
            powers.push(self.ray_power(ray, range));
        }
        powers.sort_by(f64::total_cmp);
        let m = powers.len();
        let heat_power = if m % 2 == 1 { powers[m / 2] } else { 0.5 * (powers[m / 2 - 1] + powers[m / 2]) };
        // Horizontal 1σ ellipse from the east/north covariance block.
        let (a, b, c) = (cov[0][0], cov[0][1], cov[1][1]);
        let half_tr = 0.5 * (a + c);
        let disc = (0.25 * (a - c) * (a - c) + b * b).sqrt();
        let phi_from_east = 0.5 * (2.0 * b).atan2(a - c);
        let bearing = (90.0 - phi_from_east.to_degrees()).rem_euclid(180.0);
        let intensity = intensity_sum / m as f64;
        FixCore {
            pos: p,
            height: p[2],
            height_sigma: cov[2][2].max(0.0).sqrt(),
            err_major: (half_tr + disc).max(0.0).sqrt(),
            err_minor: (half_tr - disc).max(0.0).sqrt(),
            err_angle_deg: bearing,
            views: m,
            residual: (perp_sum / m as f64).sqrt(),
            intensity,
            heat_power,
            sign: if intensity < 0.0 { -1.0 } else { 1.0 },
        }
    }
}

// ─── Stage ────────────────────────────────────────────────────────────────────

#[derive(Default)]
struct State {
    slots: BTreeMap<i64, SlotBuffer>,
    /// Highest event time seen (seconds).
    watermark: Option<i64>,
    /// Slots starting before this are closed.
    closed_before: Option<i64>,
    spots: SpotTracker,
}

/// Thermal triangulation stage — see the module docs.
pub struct ThermalTriangulateStage {
    params: Params,
    zones: Option<ZoneIndex>,
    outputs: Vec<TriangulateOutput>,
    state: Mutex<State>,
}

impl ThermalTriangulateStage {
    /// Build from config, loading the zones file if one is named.
    pub fn new(cfg: &ThermalTriangulateConfig) -> Result<Self> {
        let zones = cfg.zones.as_ref().map(|z| ZoneIndex::load(z.path(), &z.rules())).transpose()?;
        Self::with_zones(cfg, zones)
    }

    /// Build from config with an already-loaded zone index (`cfg.zones` is ignored).
    pub fn with_zones(cfg: &ThermalTriangulateConfig, zones: Option<ZoneIndex>) -> Result<Self> {
        let params = Params::from_config(cfg)?;
        let mut outputs = cfg.outputs.clone();
        outputs.dedup();
        Ok(Self { params, zones, outputs, state: Mutex::new(State::default()) })
    }

    /// Triangulate, classify and score one slot. `spots` carries per-place
    /// state from slot to slot (call with slots in order).
    pub fn solve_slot(&self, slot_start: i64, buf: &SlotBuffer, spots: &mut SpotTracker) -> Vec<Fix> {
        let p = &self.params;
        if buf.readings.is_empty() {
            return Vec::new();
        }
        let n = buf.readings.len() as f64;
        let lat0 = buf.readings.iter().map(|r| r.lat).sum::<f64>() / n;
        let lon0 = buf.readings.iter().map(|r| r.lon).sum::<f64>() / n;
        let proj = Projection::new(lat0, lon0);
        let mut sun: Vec<f64> = buf.readings.iter().map(|r| r.sun_elev_deg).filter(|v| v.is_finite()).collect();
        sun.sort_by(f64::total_cmp);
        let night = sun.get(sun.len() / 2).is_some_and(|&s| s < p.night_sun_elev);

        let slot_rays = p.build_rays(buf, &proj, night);
        let cores = p.triangulate(&slot_rays);

        // Zones and class first: the spot pass needs to know which fixes are fires.
        let mut zone_hits: Vec<Vec<u32>> = Vec::with_capacity(cores.len());
        let mut classes: Vec<TargetClass> = Vec::with_capacity(cores.len());
        for core in &cores {
            let (lat, lon) = proj.inverse(core.pos[0], core.pos[1]);
            let hits = self.zones.as_ref().map(|z| z.containing(lat, lon)).unwrap_or_default();
            let in_zone = |name: &str| {
                self.zones.as_ref().is_some_and(|z| hits.iter().any(|&h| z.zones[h as usize].name == name))
            };
            classes.push(p.classes.iter().find(|r| r.matches(core, &in_zone)).map_or(TargetClass::Unknown, |r| r.class));
            zone_hits.push(hits);
        }
        let hot: Vec<bool> = classes.iter().map(|&c| c == TargetClass::Fire).collect();
        let spot_info = spots.update(slot_start, p.slot_secs, &cores, &hot, &proj, &p.anomaly);
        // Classes that need a dwell: until the spot has dwelt long enough, the
        // fix falls through to the next class that matches.
        for (i, core) in cores.iter().enumerate() {
            let dwell = spot_info[i].dwell_s;
            if p.classes.iter().find(|r| r.class == classes[i]).is_some_and(|r| r.min_dwell > dwell) {
                let hits = &zone_hits[i];
                let in_zone = |name: &str| {
                    self.zones.as_ref().is_some_and(|z| hits.iter().any(|&h| z.zones[h as usize].name == name))
                };
                classes[i] = p
                    .classes
                    .iter()
                    .find(|r| r.min_dwell <= dwell && r.matches(core, &in_zone))
                    .map_or(TargetClass::Unknown, |r| r.class);
            }
        }

        let mut fixes: Vec<Fix> = Vec::with_capacity(cores.len());
        for (i, core) in cores.iter().enumerate() {
            let (class, info) = (classes[i], spot_info[i]);
            let (lat, lon) = proj.inverse(core.pos[0], core.pos[1]);
            let area = p.area_of(class);
            let mut reasons: Vec<(String, f64)> = Vec::new();
            if let Some(zones) = &self.zones {
                for &h in &zone_hits[i] {
                    let z = &zones.zones[h as usize];
                    if !z.active(night) || !z.flags(class) {
                        continue;
                    }
                    if !z.stationary {
                        reasons.push((format!("zone:{}", z.name), p.anomaly.zone_score));
                    } else if info.dwell_s >= p.anomaly.stationary_s {
                        reasons.push((format!("stationary:{}", z.name), p.anomaly.stationary_score));
                    }
                }
            }
            if class == TargetClass::Fire && info.hot_s >= p.anomaly.fire_min_age_s {
                if info.growing {
                    reasons.push(("fire".to_string(), p.anomaly.fire_score));
                } else {
                    reasons.push(("hot_spot".to_string(), p.anomaly.hot_spot_score));
                }
            }
            if class == TargetClass::Unknown {
                reasons.push(("unclassified".to_string(), p.anomaly.unclassified_score));
            }
            fixes.push(Fix {
                lat,
                lon,
                height_m: core.height,
                height_sigma_m: core.height_sigma,
                err_major_m: core.err_major,
                err_minor_m: core.err_minor,
                err_angle_deg: core.err_angle_deg,
                views: core.views,
                residual_m: core.residual,
                intensity_c: core.intensity,
                heat_power: core.heat_power,
                delta_t_c: core.sign * core.heat_power / area,
                class,
                anomaly: noisy_or(reasons.iter().map(|r| r.1)),
                reasons: reasons.into_iter().map(|r| r.0).collect(),
                dwell_s: info.dwell_s,
                cells: stamp_cells(lat, lon, (area / std::f64::consts::PI).sqrt(), &proj, p.resolution),
            });
        }

        // Crowd: many people close together (at night by default). People in a
        // crowd stand closer than a pixel's footprint, so neighbours merge into
        // blobs of several people that class as vehicle or unknown: count
        // person-equivalents — heat power over a person's — among small fixes.
        let a = &p.anomaly;
        if a.crowd_min_people > 0 && (night || !a.crowd_night_only) {
            let equiv: Vec<f64> = fixes
                .iter()
                .map(|f| match f.class {
                    TargetClass::Person | TargetClass::Vehicle | TargetClass::Unknown
                        if f.heat_power <= a.crowd_blob_max_power =>
                    {
                        (f.heat_power / a.crowd_person_power).round().max(1.0)
                    }
                    _ => 0.0,
                })
                .collect();
            let people: Vec<usize> = (0..fixes.len()).filter(|&i| equiv[i] > 0.0).collect();
            if equiv.iter().sum::<f64>() >= a.crowd_min_people as f64 {
                let r = a.crowd_radius_m.max(1.0);
                let key = |x: f64, y: f64| ((x / r).floor() as i64, (y / r).floor() as i64);
                let mut grid: HashMap<(i64, i64), Vec<usize>> = HashMap::new();
                for &i in &people {
                    grid.entry(key(cores[i].pos[0], cores[i].pos[1])).or_default().push(i);
                }
                for &i in &people {
                    let (cx, cy) = key(cores[i].pos[0], cores[i].pos[1]);
                    let (mut count, mut members) = (0.0, 0usize);
                    for dx in -1..=1 {
                        for dy in -1..=1 {
                            for &j in grid.get(&(cx + dx, cy + dy)).map(Vec::as_slice).unwrap_or(&[]) {
                                let d = (cores[i].pos[0] - cores[j].pos[0]).hypot(cores[i].pos[1] - cores[j].pos[1]);
                                if d <= r {
                                    count += equiv[j];
                                    members += 1;
                                }
                            }
                        }
                    }
                    // Many small fixes as well as enough people: one warm parked car
                    // has a crowd's worth of heat power on its own.
                    if count >= a.crowd_min_people as f64 && members >= a.crowd_min_fixes {
                        let f = &mut fixes[i];
                        f.reasons.push("crowd".to_string());
                        f.anomaly = 1.0 - (1.0 - f.anomaly) * (1.0 - a.crowd_score);
                    }
                }
            }
        }
        debug!(
            slot_start,
            readings = buf.readings.len(),
            rays = slot_rays.rays.len(),
            fixes = fixes.len(),
            night,
            "[ThermalTriangulate] slot solved"
        );
        fixes
    }

    /// Add input rows to their slots; returns the number of late rows dropped.
    fn ingest(&self, state: &mut State, batch: &RecordBatch) -> Result<usize> {
        let p = &self.params;
        let cols = InputColumns::resolve(batch)?;
        let mut late = 0usize;
        for row in 0..batch.num_rows() {
            let Some((ts, reading)) = cols.reading(row) else { continue };
            let slot = p.slot_of(ts);
            if state.closed_before.is_some_and(|c| slot < c) {
                late += 1;
                continue;
            }
            state.watermark = Some(state.watermark.map_or(ts, |w| w.max(ts)));
            state.slots.entry(slot).or_default().push(reading, cols.peaks(row));
        }
        Ok(late)
    }

    /// Close every slot the watermark has passed (plus any beyond `max_open_slots`).
    fn close_ready(&self, state: &mut State) -> Vec<StageBatch> {
        let p = &self.params;
        let mut out = Vec::new();
        while let Some((&start, _)) = state.slots.first_key_value() {
            let ready = state.watermark.is_some_and(|w| w >= start + p.slot_secs + p.lateness_secs);
            if !ready && state.slots.len() <= p.max_open_slots {
                break;
            }
            let buf = state.slots.remove(&start).expect("first key exists");
            state.closed_before = Some(start + p.slot_secs);
            let fixes = self.solve_slot(start, &buf, &mut state.spots);
            for &output in &self.outputs {
                let batch = match output {
                    TriangulateOutput::Cells => cells_batch(start, &fixes),
                    TriangulateOutput::Fixes => fixes_batch(start, &fixes),
                };
                match batch {
                    Ok(b) if b.num_rows() > 0 => out.push(if self.outputs.len() == 1 {
                        StageBatch::new(b, start)
                    } else {
                        StageBatch::named(output.table_name(), b, start)
                    }),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, slot = start, "[ThermalTriangulate] failed to build output batch"),
                }
            }
        }
        out
    }
}

#[async_trait]
impl Stage for ThermalTriangulateStage {
    async fn process(&self, input: StageBatch, ctx: &StageContext) -> Result<Vec<StageBatch>> {
        if input.num_rows() == 0 {
            return Ok(vec![]);
        }
        let mut state = self.state.lock().map_err(|_| anyhow::anyhow!("thermal_triangulate state poisoned"))?;
        let late = self.ingest(&mut state, &input.batch)?;
        if late > 0 {
            ctx.metrics.warnings_total.with_label_values(&["thermal_triangulate_late"]).inc_by(late as u64);
            debug!(late, closed_before = ?state.closed_before, "[ThermalTriangulate] readings for closed slots dropped");
        }
        Ok(self.close_ready(&mut state))
    }

    fn name(&self) -> &str {
        "thermal_triangulate"
    }

    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        info!(
            slot_secs = self.params.slot_secs,
            lateness_secs = self.params.lateness_secs,
            min_views = self.params.min_views,
            zones = self.zones.as_ref().map_or(0, ZoneIndex::len),
            outputs = ?self.outputs,
            "[ThermalTriangulate] ready"
        );
        Ok(())
    }
}

fn noisy_or(scores: impl Iterator<Item = f64>) -> f64 {
    1.0 - scores.fold(1.0, |acc, s| acc * (1.0 - s.clamp(0.0, 1.0)))
}

/// Cells covered by a circle of `radius_m` around (lat, lon): the centre's cell
/// plus the cells of six points on the circle. The centre's cell comes first.
fn stamp_cells(lat: f64, lon: f64, radius_m: f64, proj: &Projection, res: Resolution) -> Vec<u64> {
    let cell_of = |lat: f64, lon: f64| LatLng::new(lat, lon).ok().map(|ll| u64::from(ll.to_cell(res)));
    let Some(centre) = cell_of(lat, lon) else { return Vec::new() };
    let mut cells = vec![centre];
    if radius_m >= 0.5 {
        let (x, y) = proj.forward(lat, lon);
        for k in 0..6 {
            let a = k as f64 * std::f64::consts::FRAC_PI_3;
            let (la, lo) = proj.inverse(x + radius_m * a.cos(), y + radius_m * a.sin());
            if let Some(c) = cell_of(la, lo) {
                if !cells.contains(&c) {
                    cells.push(c);
                }
            }
        }
    }
    cells
}

// ─── Arrow input ──────────────────────────────────────────────────────────────

/// Input columns, cast once per batch to Float64 / Int64 / Utf8.
struct InputColumns {
    drone: StringArray,
    ts: Int64Array,
    lat: Float64Array,
    lon: Float64Array,
    alt: Float64Array,
    heading: Float64Array,
    pitch: Float64Array,
    roll: Float64Array,
    sun: Option<Float64Array>,
    az: ListArray,
    off_nadir: ListArray,
    intensity: ListArray,
    width: Option<ListArray>,
    hasher: ahash::RandomState,
}

impl InputColumns {
    fn resolve(batch: &RecordBatch) -> Result<Self> {
        let col = |name: &str| -> Result<&ArrayRef> {
            batch.column_by_name(name).with_context(|| format!(
                "[ThermalTriangulate] input column '{name}' not found. Available: {:?}",
                batch.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
            ))
        };
        let cast = |name: &str, to: &DataType| -> Result<ArrayRef> {
            arrow::compute::cast(col(name)?, to)
                .with_context(|| format!("[ThermalTriangulate] column '{name}' cannot be read as {to:?}"))
        };
        let f64_col = |name: &str| -> Result<Float64Array> {
            Ok(cast(name, &DataType::Float64)?.as_any().downcast_ref::<Float64Array>().expect("cast to Float64").clone())
        };
        let list_type = DataType::List(Arc::new(Field::new("item", DataType::Float64, true)));
        let list_col = |name: &str| -> Result<ListArray> {
            Ok(cast(name, &list_type)?.as_any().downcast_ref::<ListArray>().expect("cast to List").clone())
        };
        let has = |name: &str| batch.column_by_name(name).is_some();
        Ok(Self {
            drone: cast("drone_id", &DataType::Utf8)?.as_any().downcast_ref::<StringArray>().expect("cast to Utf8").clone(),
            ts: cast("event_ts", &DataType::Int64)?.as_any().downcast_ref::<Int64Array>().expect("cast to Int64").clone(),
            lat: f64_col("lat")?,
            lon: f64_col("lon")?,
            alt: f64_col("alt_m")?,
            heading: f64_col("heading_deg")?,
            pitch: f64_col("pitch_deg")?,
            roll: f64_col("roll_deg")?,
            sun: if has("sun_elev_deg") { Some(f64_col("sun_elev_deg")?) } else { None },
            az: list_col("peak_az_deg")?,
            off_nadir: list_col("peak_off_nadir_deg")?,
            intensity: list_col("peak_intensity_c")?,
            width: if has("peak_width_px") { Some(list_col("peak_width_px")?) } else { None },
            hasher: ahash::RandomState::with_seeds(0x7468_6572, 0x6d61_6c74, 0x7269_616e, 0x6775_6c61),
        })
    }

    /// The row's event time (seconds) and reported pose; `None` if any is null.
    fn reading(&self, row: usize) -> Option<(i64, Reading)> {
        let pose = [&self.lat, &self.lon, &self.alt, &self.heading, &self.pitch, &self.roll];
        if self.drone.is_null(row) || self.ts.is_null(row) || pose.iter().any(|c| c.is_null(row)) {
            return None;
        }
        let raw_ts = self.ts.value(row);
        let ts = if raw_ts > 100_000_000_000 { raw_ts / 1000 } else { raw_ts };
        Some((ts, Reading {
            drone: self.hasher.hash_one(self.drone.value(row)),
            lat: self.lat.value(row),
            lon: self.lon.value(row),
            alt_m: self.alt.value(row),
            heading_deg: self.heading.value(row),
            pitch_deg: self.pitch.value(row),
            roll_deg: self.roll.value(row),
            sun_elev_deg: self.sun.as_ref().filter(|s| !s.is_null(row)).map_or(f64::NAN, |s| s.value(row)),
        }))
    }

    /// The row's peaks (the shortest of the parallel lists; null elements skipped).
    fn peaks(&self, row: usize) -> Vec<Peak> {
        let list = |l: &ListArray| -> Option<Float64Array> {
            (!l.is_null(row)).then(|| l.value(row).as_any().downcast_ref::<Float64Array>().expect("List<Float64>").clone())
        };
        let (Some(az), Some(nadir), Some(inten)) = (list(&self.az), list(&self.off_nadir), list(&self.intensity)) else {
            return Vec::new();
        };
        let width = self.width.as_ref().and_then(list);
        let n = az.len().min(nadir.len()).min(inten.len());
        (0..n)
            .filter(|&i| !az.is_null(i) && !nadir.is_null(i) && !inten.is_null(i))
            .map(|i| Peak {
                az_deg: az.value(i),
                off_nadir_deg: nadir.value(i),
                intensity_c: inten.value(i),
                width_px: width.as_ref().filter(|w| i < w.len() && !w.is_null(i)).map_or(1.0, |w| w.value(i)),
            })
            .collect()
    }
}

// ─── Arrow output ─────────────────────────────────────────────────────────────

/// Schema of the `cells` output.
pub fn cells_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("h3_cell_id", DataType::UInt64, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("delta_t_c", DataType::Float64, false),
        Field::new("heat_power", DataType::Float64, false),
        Field::new("signatures", DataType::Int32, false),
        Field::new("views", DataType::Int32, false),
        Field::new("class", DataType::Utf8, false),
        Field::new("class_id", DataType::Int32, false),
        Field::new("anomaly", DataType::Float64, false),
        Field::new("anomaly_reason", DataType::Utf8, false),
    ]))
}

/// Schema of the `fixes` output.
pub fn fixes_schema() -> SchemaRef {
    let f = |name: &str| Field::new(name, DataType::Float64, false);
    Arc::new(Schema::new(vec![
        Field::new("event_ts", DataType::Int64, false),
        f("lat"),
        f("lon"),
        f("height_m"),
        f("height_sigma_m"),
        f("err_major_m"),
        f("err_minor_m"),
        f("err_angle_deg"),
        Field::new("views", DataType::Int32, false),
        f("residual_m"),
        f("intensity_c"),
        f("heat_power"),
        f("delta_t_c"),
        Field::new("class", DataType::Utf8, false),
        Field::new("class_id", DataType::Int32, false),
        f("anomaly"),
        Field::new("anomaly_reason", DataType::Utf8, false),
        f("dwell_s"),
        Field::new("h3_cell_id", DataType::UInt64, false),
    ]))
}

/// One row per cell: the slot's fixes reduced per H3 cell, ordered by cell id.
fn cells_batch(slot_start: i64, fixes: &[Fix]) -> Result<RecordBatch> {
    // Per cell: strongest signed contrast, summed power, fix count, max views,
    // and the representative (most anomalous, then strongest) fix.
    struct Acc { delta_t: f64, power: f64, signatures: i32, views: i32, rep: usize }
    let mut cells: BTreeMap<u64, Acc> = BTreeMap::new();
    for (i, f) in fixes.iter().enumerate() {
        for &cell in &f.cells {
            let acc = cells.entry(cell).or_insert(Acc { delta_t: f.delta_t_c, power: 0.0, signatures: 0, views: 0, rep: i });
            if f.delta_t_c.abs() > acc.delta_t.abs() {
                acc.delta_t = f.delta_t_c;
            }
            acc.power += f.heat_power;
            acc.signatures += 1;
            acc.views = acc.views.max(f.views as i32);
            let r = &fixes[acc.rep];
            if (f.anomaly, f.heat_power) > (r.anomaly, r.heat_power) {
                acc.rep = i;
            }
        }
    }
    let n = cells.len();
    let (mut ids, mut dt, mut pw, mut sg, mut vw) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    let (mut cls, mut cid, mut an, mut rs) = (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    for (cell, acc) in &cells {
        let rep = &fixes[acc.rep];
        ids.push(*cell);
        dt.push(acc.delta_t);
        pw.push(acc.power);
        sg.push(acc.signatures);
        vw.push(acc.views);
        cls.push(rep.class.as_str());
        cid.push(rep.class as i32);
        an.push(rep.anomaly);
        rs.push(rep.reason_str());
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(ids)),
        Arc::new(Int64Array::from(vec![slot_start; n])),
        Arc::new(Float64Array::from(dt)),
        Arc::new(Float64Array::from(pw)),
        Arc::new(Int32Array::from(sg)),
        Arc::new(Int32Array::from(vw)),
        Arc::new(StringArray::from(cls)),
        Arc::new(Int32Array::from(cid)),
        Arc::new(Float64Array::from(an)),
        Arc::new(StringArray::from(rs)),
    ];
    RecordBatch::try_new(cells_schema(), columns).context("[ThermalTriangulate] building cells batch")
}

/// One row per fix.
fn fixes_batch(slot_start: i64, fixes: &[Fix]) -> Result<RecordBatch> {
    let n = fixes.len();
    let f64s = |get: fn(&Fix) -> f64| -> ArrayRef { Arc::new(Float64Array::from(fixes.iter().map(get).collect::<Vec<_>>())) };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![slot_start; n])),
        f64s(|f| f.lat),
        f64s(|f| f.lon),
        f64s(|f| f.height_m),
        f64s(|f| f.height_sigma_m),
        f64s(|f| f.err_major_m),
        f64s(|f| f.err_minor_m),
        f64s(|f| f.err_angle_deg),
        Arc::new(Int32Array::from(fixes.iter().map(|f| f.views as i32).collect::<Vec<_>>())),
        f64s(|f| f.residual_m),
        f64s(|f| f.intensity_c),
        f64s(|f| f.heat_power),
        f64s(|f| f.delta_t_c),
        Arc::new(StringArray::from(fixes.iter().map(|f| f.class.as_str()).collect::<Vec<_>>())),
        Arc::new(Int32Array::from(fixes.iter().map(|f| f.class as i32).collect::<Vec<_>>())),
        f64s(|f| f.anomaly),
        Arc::new(StringArray::from(fixes.iter().map(Fix::reason_str).collect::<Vec<_>>())),
        f64s(|f| f.dwell_s),
        Arc::new(UInt64Array::from(fixes.iter().map(|f| f.cells.first().copied().unwrap_or(0)).collect::<Vec<_>>())),
    ];
    RecordBatch::try_new(fixes_schema(), columns).context("[ThermalTriangulate] building fixes batch")
}
