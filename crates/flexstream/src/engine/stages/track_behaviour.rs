//! `track_behaviour` stage — behaviour rules over moving entities (vessels,
//! vehicles, aircraft): position reports in, alerts out.
//!
//! Each input row is one report of one entity: its id, event time, position and
//! optionally speed (knots), navigational status and type. Every rule is optional;
//! a rule whose columns a batch lacks is skipped for it (so the same stage on a
//! stream of identity reports runs only `identity`).
//!
//! # Rules
//! - **gap** → `dark_period`: an entity silent for at least `min_gap`, scored by how
//!   well its last position is normally covered — learned from the stream as the
//!   rate of long silences per report in each H3 cell (`cell_resolution`): where
//!   reports rarely go missing a silence is suspicious, where satellite coverage
//!   drops out every few hours it is not; `coverage_zones` (the receiver network)
//!   raise it inside and lower it outside. Score = coverage × a ramp from ½ at
//!   `min_gap` to 1 at `full_gap`. Raised while the entity is silent; ends when it
//!   reports again.
//! - **loiter** → `loiter`: speed at most `max_speed_kn` within `radius_km` of where
//!   it slowed for at least `min_duration`, outside `exclude_zones` (anchorages,
//!   ports) and the `exclude_nav` statuses.
//! - **encounter** → `encounter`: two entities within `distance_km` of each other,
//!   both slow (`max_speed_kn`), for at least `min_duration`, outside
//!   `exclude_zones`; raised on both, each naming the other. A spatial hash of the
//!   slow entities finds the pairs.
//! - **zone_rules** → `zone_<kind>` (or `alert:`): inside a zone of `kind` for at
//!   least `min_duration`, optionally only for some `types` / `nav` statuses.
//! - **lane** → `lane_departure`: under way through cells that almost nobody uses,
//!   by the traffic learned from the stream (entity transits per H3 cell, decaying
//!   with `half_life`). With a `reference` (charted lanes, GeoJSON lines): off the
//!   reference cells and fewer than `max_density` transits by others. Without: at
//!   most `max_ratio` of the density along the entity's own recent track — so a
//!   vessel on a quiet lane is never flagged for the lane's quietness.
//! - **kinematics** → `position_jump`: a report implying more than `max_speed_kn`
//!   from the last good fix. One report that jumps away and straight back is a
//!   glitch (counted, not raised); a jump followed by a consistent track away from
//!   the true one is raised (spoofing) until the reports come back. The other rules
//!   only see good fixes.
//! - **identity** → `identity_change`: one of the `fields` (name, IMO number, call
//!   sign…) of an entity changes from one non-empty value to another.
//!
//! # Alerts
//! One row per alert per phase: `start` when a rule first fires (and its score
//! reaches the rule's `min_score`), `active` every `repeat` (event time) while it
//! holds — restated by a periodic sweep if its rule has not re-evaluated, so every
//! open alert appears at least once per `repeat` — `end` when it clears
//! (`identity_change` is a single `start`). Columns:
//! `alert_id`, `entity`, `entity_type`, `kind`, `phase`, `score` (0..1), `reason`,
//! `lat`, `lon`, `time` (the rule's event time), `event_ts` (`event_time_column`,
//! else `time`), `other_entity`, `zone`, `duration_s`.
//!
//! # Zones
//! `zones:` lists GeoJSON files: polygons (and multipolygons) or points with a
//! radius (`radius_km` property, else the source's `radius_km`). A feature's kind
//! comes from its `kind_property` (default `kind`), or the source's `kind`
//! overrides it (e.g. `kind: port` for a file of ports).
//!
//! ```yaml
//! - type: track_behaviour
//!   entity: mmsi
//!   time_column: sim_ts
//!   event_time_column: event_ts
//!   speed: sog_kn
//!   nav_status: nav_status
//!   entity_type: ship_type
//!   zones:
//!     - { path: /data/zones/areas.geojson }
//!     - { path: /data/zones/ports.geojson, kind: port, radius_km: 30 }
//!   gap: { min_gap: 2h }
//!   loiter: { exclude_zones: [port, anchorage, sts], exclude_nav: [moored, fishing] }
//!   encounter: { exclude_zones: [port, anchorage, sts], include_types: [tanker, bulk, lng, container] }
//!   zone_rules: [{ kind: protected, types: [fishing], min_duration: 1h, alert: protected_area_loiter }]
//!   lane: { include_types: [tanker, bulk, lng, container] }
//!   kinematics: { max_speed_kn: 50 }
//! ```

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};
use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use super::anomaly_score::epoch_secs;
use crate::config::pipeline::parse_duration_secs;
use crate::engine::stage::{Stage, StageBatch, StageContext};

const EARTH_KM: f64 = 6371.0088;
const KM_PER_NM: f64 = 1.852;

// ─── config ───

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ZoneSource {
    pub path: String,
    /// Overrides every feature's kind.
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default = "default_kind_property")]
    pub kind_property: String,
    #[serde(default = "default_name_property")]
    pub name_property: String,
    /// Radius of point features without a `radius_km` property.
    #[serde(default = "default_point_radius")]
    pub radius_km: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GapRule {
    #[serde(default = "default_min_gap")]
    pub min_gap: String,
    #[serde(default = "default_full_gap")]
    pub full_gap: String,
    /// A silence this long counts against a cell's coverage.
    #[serde(default = "default_long_gap")]
    pub long_gap: String,
    #[serde(default = "default_gap_resolution")]
    pub cell_resolution: u8,
    /// Long silences per report assumed where nothing has been learned (no coverage).
    #[serde(default = "default_prior_rate")]
    pub prior_rate: f64,
    #[serde(default = "default_coverage_half_life")]
    pub coverage_half_life: String,
    /// Zone kinds the receiver network covers (e.g. a port file loaded again with a
    /// 150 km radius as kind `coverage`): inside, coverage is at least
    /// `zone_coverage`; outside, the learned coverage counts `outside_factor`.
    #[serde(default)]
    pub coverage_zones: Vec<String>,
    #[serde(default = "default_zone_coverage")]
    pub zone_coverage: f64,
    #[serde(default = "default_outside_factor")]
    pub outside_factor: f64,
    #[serde(default = "default_min_score")]
    pub min_score: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LoiterRule {
    #[serde(default = "default_loiter_speed")]
    pub max_speed_kn: f64,
    #[serde(default = "default_loiter_radius")]
    pub radius_km: f64,
    #[serde(default = "default_loiter_duration")]
    pub min_duration: String,
    #[serde(default)]
    pub exclude_zones: Vec<String>,
    #[serde(default)]
    pub exclude_nav: Vec<String>,
    #[serde(default)]
    pub include_types: Vec<String>,
    #[serde(default = "default_min_score")]
    pub min_score: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EncounterRule {
    #[serde(default = "default_encounter_distance")]
    pub distance_km: f64,
    #[serde(default = "default_encounter_speed")]
    pub max_speed_kn: f64,
    #[serde(default = "default_encounter_duration")]
    pub min_duration: String,
    /// Two fixes this far apart in time still meet.
    #[serde(default = "default_encounter_skew")]
    pub max_time_skew: String,
    /// A pair not seen together for this long has parted.
    #[serde(default = "default_encounter_timeout")]
    pub pair_timeout: String,
    #[serde(default)]
    pub exclude_zones: Vec<String>,
    #[serde(default)]
    pub exclude_nav: Vec<String>,
    #[serde(default)]
    pub include_types: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ZoneRule {
    pub kind: String,
    /// Alert kind (default `zone_<kind>`).
    #[serde(default)]
    pub alert: Option<String>,
    #[serde(default)]
    pub types: Vec<String>,
    #[serde(default)]
    pub nav: Vec<String>,
    #[serde(default)]
    pub min_duration: Option<String>,
    #[serde(default = "default_zone_score")]
    pub score: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LaneRule {
    #[serde(default = "default_lane_resolution")]
    pub cell_resolution: u8,
    #[serde(default = "default_lane_half_life")]
    pub half_life: String,
    #[serde(default = "default_lane_speed")]
    pub min_speed_kn: f64,
    /// The recent track's median density must be at least this (transits).
    #[serde(default = "default_lane_min_density")]
    pub min_density: f64,
    #[serde(default = "default_lane_ratio")]
    pub max_ratio: f64,
    /// Cells of recent track remembered.
    #[serde(default = "default_lane_history")]
    pub history: usize,
    /// Consecutive quiet cells before raising.
    #[serde(default = "default_lane_min_cells")]
    pub min_cells: usize,
    /// Charted lanes (GeoJSON lines): their cells (and `reference_buffer` rings
    /// round them) are lane whatever the learned traffic. With a reference, a cell is
    /// quiet when it is off the reference and has fewer than `max_density` transits
    /// by others; without one, when its transits are at most `max_ratio` of the
    /// entity's recent track.
    #[serde(default)]
    pub reference: Option<String>,
    #[serde(default = "default_lane_buffer")]
    pub reference_buffer: u32,
    #[serde(default = "default_lane_max_density")]
    pub max_density: f64,
    #[serde(default)]
    pub exclude_zones: Vec<String>,
    #[serde(default)]
    pub include_types: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct KinematicsRule {
    #[serde(default = "default_max_speed")]
    pub max_speed_kn: f64,
    /// Reports needed on the displaced track before raising.
    #[serde(default = "default_jump_confirm")]
    pub confirm: u32,
    /// A report confirms the displaced track only this soon after the last one (a
    /// glitch followed by a long silence is not a track).
    #[serde(default = "default_confirm_within")]
    pub confirm_within: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IdentityRule {
    pub fields: Vec<String>,
    #[serde(default = "default_identity_score")]
    pub score: f64,
}

/// Config block for the `track_behaviour` stage (deserialized from YAML).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TrackBehaviourConfig {
    pub entity: String,
    /// Event time of a report, epoch seconds (milliseconds are detected).
    pub time_column: String,
    #[serde(default)]
    pub event_time_column: Option<String>,
    #[serde(default = "default_lat")]
    pub lat: String,
    #[serde(default = "default_lon")]
    pub lon: String,
    /// Speed over ground, knots (computed from the fixes without it).
    #[serde(default)]
    pub speed: Option<String>,
    #[serde(default)]
    pub nav_status: Option<String>,
    #[serde(default)]
    pub entity_type: Option<String>,
    #[serde(default)]
    pub zones: Vec<ZoneSource>,
    /// Heartbeat of an open alert.
    #[serde(default = "default_repeat")]
    pub repeat: String,
    /// Entities silent this long are forgotten (their alerts end).
    #[serde(default = "default_ttl")]
    pub state_ttl: String,
    #[serde(default)]
    pub gap: Option<GapRule>,
    #[serde(default)]
    pub loiter: Option<LoiterRule>,
    #[serde(default)]
    pub encounter: Option<EncounterRule>,
    #[serde(default)]
    pub zone_rules: Vec<ZoneRule>,
    #[serde(default)]
    pub lane: Option<LaneRule>,
    #[serde(default)]
    pub kinematics: Option<KinematicsRule>,
    #[serde(default)]
    pub identity: Option<IdentityRule>,
}

fn default_kind_property() -> String { "kind".into() }
fn default_name_property() -> String { "name".into() }
fn default_point_radius() -> f64 { 10.0 }
fn default_min_gap() -> String { "2h".into() }
fn default_full_gap() -> String { "6h".into() }
fn default_long_gap() -> String { "1h".into() }
fn default_gap_resolution() -> u8 { 3 }
fn default_prior_rate() -> f64 { 0.002 }
fn default_coverage_half_life() -> String { "48h".into() }
fn default_zone_coverage() -> f64 { 0.9 }
fn default_outside_factor() -> f64 { 0.5 }
fn default_min_score() -> f64 { 0.5 }
fn default_loiter_speed() -> f64 { 2.0 }
fn default_loiter_radius() -> f64 { 5.0 }
fn default_loiter_duration() -> String { "6h".into() }
fn default_encounter_distance() -> f64 { 2.0 }
fn default_encounter_speed() -> f64 { 3.0 }
fn default_encounter_duration() -> String { "2h".into() }
fn default_encounter_skew() -> String { "30m".into() }
fn default_encounter_timeout() -> String { "1h".into() }
fn default_zone_score() -> f64 { 0.9 }
fn default_lane_resolution() -> u8 { 4 }
fn default_lane_half_life() -> String { "48h".into() }
fn default_lane_speed() -> f64 { 5.0 }
fn default_lane_min_density() -> f64 { 10.0 }
fn default_lane_ratio() -> f64 { 0.1 }
fn default_lane_history() -> usize { 12 }
fn default_lane_min_cells() -> usize { 2 }
fn default_lane_buffer() -> u32 { 1 }
fn default_lane_max_density() -> f64 { 1.0 }
fn default_max_speed() -> f64 { 50.0 }
fn default_jump_confirm() -> u32 { 2 }
fn default_confirm_within() -> String { "1h".into() }
fn default_identity_score() -> f64 { 0.9 }
fn default_lat() -> String { "lat".into() }
fn default_lon() -> String { "lon".into() }
fn default_repeat() -> String { "10m".into() }
fn default_ttl() -> String { "48h".into() }

fn secs(s: &str) -> i64 {
    parse_duration_secs(s) as i64
}

// ─── geometry ───

pub fn dist_km(a: (f64, f64), b: (f64, f64)) -> f64 {
    let (la1, la2) = (a.0.to_radians(), b.0.to_radians());
    let dla = la2 - la1;
    let dlo = (b.1 - a.1).to_radians();
    let h = (dla / 2.0).sin().powi(2) + la1.cos() * la2.cos() * (dlo / 2.0).sin().powi(2);
    2.0 * EARTH_KM * h.sqrt().min(1.0).asin()
}

fn cell(lat: f64, lon: f64, res: u8) -> u64 {
    let res = h3o::Resolution::try_from(res.min(15)).unwrap_or(h3o::Resolution::Four);
    h3o::LatLng::new(lat, lon).map(|ll| u64::from(ll.to_cell(res))).unwrap_or(0)
}

#[derive(Debug, Clone)]
enum Shape {
    Polygons(Vec<Vec<(f64, f64)>>), // rings of (lon, lat); even-odd rule
    Circle { lat: f64, lon: f64, radius_km: f64 },
}

#[derive(Debug, Clone)]
pub struct Zone {
    pub kind: String,
    pub name: String,
    shape: Shape,
    bbox: (f64, f64, f64, f64), // lon0, lat0, lon1, lat1
}

impl Zone {
    fn contains(&self, lat: f64, lon: f64) -> bool {
        if lon < self.bbox.0 || lon > self.bbox.2 || lat < self.bbox.1 || lat > self.bbox.3 {
            return false;
        }
        match &self.shape {
            Shape::Circle { lat: clat, lon: clon, radius_km } => dist_km((lat, lon), (*clat, *clon)) <= *radius_km,
            Shape::Polygons(rings) => {
                let mut inside = false;
                for ring in rings {
                    let n = ring.len();
                    let mut j = n.wrapping_sub(1);
                    for i in 0..n {
                        let (xi, yi) = ring[i];
                        let (xj, yj) = ring[j];
                        if (yi > lat) != (yj > lat) && lon < (xj - xi) * (lat - yi) / (yj - yi) + xi {
                            inside = !inside;
                        }
                        j = i;
                    }
                }
                inside
            }
        }
    }
}

/// Zones with a 1° grid index.
#[derive(Debug, Default)]
pub struct ZoneIndex {
    pub zones: Vec<Zone>,
    grid: HashMap<(i32, i32), Vec<u32>>,
}

impl ZoneIndex {
    pub fn load(sources: &[ZoneSource]) -> Result<Self> {
        let mut idx = ZoneIndex::default();
        for src in sources {
            let text = std::fs::read_to_string(&src.path).with_context(|| format!("track_behaviour: reading zones file '{}'", src.path))?;
            idx.add_geojson(&text, src).with_context(|| format!("track_behaviour: zones file '{}'", src.path))?;
        }
        Ok(idx)
    }

    pub fn add_geojson(&mut self, text: &str, src: &ZoneSource) -> Result<()> {
        let doc: serde_json::Value = serde_json::from_str(text).context("not valid JSON")?;
        let features = doc.get("features").and_then(|f| f.as_array()).context("not a GeoJSON FeatureCollection")?;
        for f in features {
            let props = f.get("properties").cloned().unwrap_or(serde_json::Value::Null);
            let prop = |k: &str| props.get(k).and_then(|v| v.as_str().map(str::to_string).or_else(|| v.as_f64().map(|x| x.to_string())));
            let kind = src.kind.clone().or_else(|| prop(&src.kind_property)).unwrap_or_default();
            let name = prop(&src.name_property).unwrap_or_default();
            let Some(geom) = f.get("geometry") else { continue };
            let coords = |v: &serde_json::Value| -> Vec<(f64, f64)> {
                v.as_array()
                    .map(|pts| pts.iter().filter_map(|p| Some((p.get(0)?.as_f64()?, p.get(1)?.as_f64()?))).collect())
                    .unwrap_or_default()
            };
            let shape = match geom.get("type").and_then(|t| t.as_str()) {
                Some("Polygon") => Shape::Polygons(geom["coordinates"].as_array().map(|r| r.iter().map(coords).collect()).unwrap_or_default()),
                Some("MultiPolygon") => Shape::Polygons(
                    geom["coordinates"]
                        .as_array()
                        .map(|ps| ps.iter().flat_map(|p| p.as_array().cloned().unwrap_or_default()).map(|r| coords(&r)).collect())
                        .unwrap_or_default(),
                ),
                Some("Point") => {
                    let c = &geom["coordinates"];
                    let (Some(lon), Some(lat)) = (c.get(0).and_then(|v| v.as_f64()), c.get(1).and_then(|v| v.as_f64())) else { continue };
                    let radius_km = props.get("radius_km").and_then(|v| v.as_f64()).unwrap_or(src.radius_km);
                    Shape::Circle { lat, lon, radius_km }
                }
                _ => continue,
            };
            let bbox = match &shape {
                Shape::Circle { lat, lon, radius_km } => {
                    let dlat = radius_km / 111.2;
                    let dlon = radius_km / (111.2 * lat.to_radians().cos().max(0.05));
                    (lon - dlon, lat - dlat, lon + dlon, lat + dlat)
                }
                Shape::Polygons(rings) => rings.iter().flatten().fold(
                    (f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY),
                    |b, &(x, y)| (b.0.min(x), b.1.min(y), b.2.max(x), b.3.max(y)),
                ),
            };
            if !bbox.0.is_finite() {
                continue;
            }
            let id = self.zones.len() as u32;
            for gx in bbox.0.floor() as i32..=bbox.2.floor() as i32 {
                for gy in bbox.1.floor() as i32..=bbox.3.floor() as i32 {
                    self.grid.entry((gx, gy)).or_default().push(id);
                }
            }
            self.zones.push(Zone { kind, name, shape, bbox });
        }
        Ok(())
    }

    /// Zones containing a point.
    pub fn at(&self, lat: f64, lon: f64) -> Vec<u32> {
        self.grid
            .get(&(lon.floor() as i32, lat.floor() as i32))
            .map(|ids| ids.iter().copied().filter(|&i| self.zones[i as usize].contains(lat, lon)).collect())
            .unwrap_or_default()
    }

    fn any_of(&self, ids: &[u32], kinds: &[String]) -> bool {
        !kinds.is_empty() && ids.iter().any(|&i| kinds.iter().any(|k| *k == self.zones[i as usize].kind))
    }
}

// ─── state ───

#[derive(Debug, Clone)]
struct Fix {
    t: i64,
    lat: f64,
    lon: f64,
    sog: f64,
}

#[derive(Debug, Clone)]
struct Alert {
    id: String,
    kind: String,
    started: i64,
    last_emit: i64,
    score: f64,
    reason: String,
    other: String,
    zone: String,
    lat: f64,
    lon: f64,
}

#[derive(Debug, Default)]
struct Track {
    entity: String,
    etype: String,
    nav: String,
    last_t: i64,
    last_event_ts: i64,
    good: Option<Fix>,
    /// The good fix before `good` (to tell a glitch accepted after a silence).
    good_prev: Option<Fix>,
    suspect: Option<(Fix, u32)>,
    loiter_anchor: Option<Fix>,
    slow_key: Option<(i64, i64)>,
    lane_cell: u64,
    lane_recent: VecDeque<f64>,
    lane_quiet: usize,
    zone_since: HashMap<u32, i64>,
    ident: Vec<String>,
    /// Open alerts by key (kind, or kind:other / kind:zone).
    alerts: HashMap<String, Alert>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Decayed {
    v: f64,
    t: i64,
}

impl Decayed {
    fn at(&self, t: i64, half_life: f64) -> f64 {
        self.v * (-((t - self.t).max(0) as f64) / half_life).exp2()
    }
    fn add(&mut self, t: i64, x: f64, half_life: f64) {
        self.v = self.at(t, half_life) + x;
        self.t = self.t.max(t);
    }
}

#[derive(Default)]
struct State {
    ids: HashMap<String, u32>,
    tracks: Vec<Option<Track>>,
    free: Vec<u32>,
    /// gap: H3 cell → (reports, long silences), decayed.
    coverage: HashMap<u64, (Decayed, Decayed)>,
    /// lane: H3 cell → transits, decayed.
    density: HashMap<u64, Decayed>,
    /// encounter: grid key → slow entities.
    slow: HashMap<(i64, i64), HashSet<u32>>,
    pairs: HashMap<(u32, u32), (i64, i64)>, // first, last seen together
    now: i64,
    now_event_ts: i64,
    last_sweep: i64,
    glitches: u64,
}

/// One alert row.
#[derive(Debug, Clone)]
pub struct AlertRow {
    pub alert_id: String,
    pub entity: String,
    pub entity_type: String,
    pub kind: String,
    pub phase: &'static str,
    pub score: f64,
    pub reason: String,
    pub lat: f64,
    pub lon: f64,
    pub time: i64,
    pub event_ts: i64,
    pub other_entity: String,
    pub zone: String,
    pub duration_s: f64,
}

struct Params {
    repeat: i64,
    ttl: i64,
    gap: Option<(GapRule, i64, f64, i64, f64)>, // rule, min_gap, full_gap, long_gap, half-life
    loiter: Option<(LoiterRule, i64)>,
    encounter: Option<(EncounterRule, i64, i64, i64)>, // min_duration, skew, timeout
    zone_rules: Vec<(ZoneRule, i64, String)>,
    lane: Option<(LaneRule, f64)>,
    lane_reference: HashSet<u64>,
    kinematics: Option<KinematicsRule>,
    identity: Option<IdentityRule>,
}

pub struct TrackBehaviourStage {
    cfg: TrackBehaviourConfig,
    p: Params,
    zones: ZoneIndex,
    state: Mutex<State>,
}

fn included(list: &[String], v: &str) -> bool {
    list.is_empty() || list.iter().any(|x| x == v)
}

fn excluded(list: &[String], v: &str) -> bool {
    list.iter().any(|x| x == v)
}

/// Columns of a batch, as present.
struct Columns {
    entity: StringArray,
    time: Int64Array,
    event_ts: Option<Int64Array>,
    lat: Option<Float64Array>,
    lon: Option<Float64Array>,
    speed: Option<Float64Array>,
    nav: Option<StringArray>,
    etype: Option<StringArray>,
    ident: Option<Vec<StringArray>>,
}

impl Columns {
    fn resolve(batch: &RecordBatch, cfg: &TrackBehaviourConfig) -> Result<Self> {
        let get = |name: &str| batch.column_by_name(name);
        let cast = |name: &str, to: &DataType| -> Result<Option<ArrayRef>> {
            get(name)
                .map(|c| arrow::compute::cast(c, to).with_context(|| format!("[TrackBehaviour] column '{name}' cannot be read as {to:?}")))
                .transpose()
        };
        let s = |name: &str| -> Result<Option<StringArray>> {
            Ok(cast(name, &DataType::Utf8)?.map(|a| a.as_any().downcast_ref::<StringArray>().expect("Utf8").clone()))
        };
        let f = |name: &str| -> Result<Option<Float64Array>> {
            Ok(cast(name, &DataType::Float64)?.map(|a| a.as_any().downcast_ref::<Float64Array>().expect("Float64").clone()))
        };
        let i = |name: &str| -> Result<Option<Int64Array>> {
            Ok(cast(name, &DataType::Int64)?.map(|a| a.as_any().downcast_ref::<Int64Array>().expect("Int64").clone()))
        };
        let missing = |name: &str| {
            anyhow::anyhow!(
                "[TrackBehaviour] input column '{name}' not found. Available: {:?}",
                batch.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()
            )
        };
        let (lat, lon) = (f(&cfg.lat)?, f(&cfg.lon)?);
        let (lat, lon) = if lat.is_some() && lon.is_some() { (lat, lon) } else { (None, None) };
        let ident = match &cfg.identity {
            Some(r) => r.fields.iter().map(|c| s(c)).collect::<Result<Option<Vec<_>>>>()?,
            None => None,
        };
        Ok(Self {
            entity: s(&cfg.entity)?.ok_or_else(|| missing(&cfg.entity))?,
            time: i(&cfg.time_column)?.ok_or_else(|| missing(&cfg.time_column))?,
            event_ts: cfg.event_time_column.as_deref().map(i).transpose()?.flatten(),
            lat,
            lon,
            speed: cfg.speed.as_deref().map(f).transpose()?.flatten(),
            nav: cfg.nav_status.as_deref().map(s).transpose()?.flatten(),
            etype: cfg.entity_type.as_deref().map(s).transpose()?.flatten(),
            ident,
        })
    }
}

impl TrackBehaviourStage {
    pub fn new(cfg: &TrackBehaviourConfig) -> Result<Self> {
        let zones = ZoneIndex::load(&cfg.zones)?;
        Self::with_zones(cfg, zones)
    }

    /// Build with an already-loaded zone index (`cfg.zones` is ignored).
    pub fn with_zones(cfg: &TrackBehaviourConfig, zones: ZoneIndex) -> Result<Self> {
        if let Some(r) = &cfg.identity {
            if r.fields.is_empty() {
                bail!("track_behaviour: identity.fields is empty");
            }
        }
        let p = Params {
            repeat: secs(&cfg.repeat).max(1),
            ttl: secs(&cfg.state_ttl),
            gap: cfg.gap.clone().map(|g| {
                let (min, full, long, hl) = (secs(&g.min_gap), secs(&g.full_gap) as f64, secs(&g.long_gap), secs(&g.coverage_half_life) as f64);
                (g, min, full.max(1.0), long, hl.max(1.0))
            }),
            loiter: cfg.loiter.clone().map(|l| {
                let d = secs(&l.min_duration).max(1);
                (l, d)
            }),
            encounter: cfg.encounter.clone().map(|e| {
                let (d, skew, to) = (secs(&e.min_duration), secs(&e.max_time_skew), secs(&e.pair_timeout));
                (e, d, skew, to)
            }),
            zone_rules: cfg
                .zone_rules
                .iter()
                .map(|z| (z.clone(), z.min_duration.as_deref().map(secs).unwrap_or(0), z.alert.clone().unwrap_or_else(|| format!("zone_{}", z.kind))))
                .collect(),
            lane: cfg.lane.clone().map(|l| {
                let hl = secs(&l.half_life).max(1) as f64;
                (l, hl)
            }),
            lane_reference: match cfg.lane.as_ref().and_then(|l| l.reference.as_ref().map(|r| (l, r))) {
                Some((l, path)) => {
                    let text = std::fs::read_to_string(path).with_context(|| format!("track_behaviour: reading lane reference '{path}'"))?;
                    lane_cells(&text, l.cell_resolution, l.reference_buffer).with_context(|| format!("track_behaviour: lane reference '{path}'"))?
                }
                None => HashSet::new(),
            },
            kinematics: cfg.kinematics.clone(),
            identity: cfg.identity.clone(),
        };
        Ok(Self { cfg: cfg.clone(), p, zones, state: Mutex::new(State::default()) })
    }

    pub fn zones(&self) -> &ZoneIndex {
        &self.zones
    }

    /// Glitches dropped so far (single reports that jumped away and back).
    pub fn glitches(&self) -> u64 {
        self.state.lock().map(|s| s.glitches).unwrap_or(0)
    }

    /// Run a batch of reports through the rules; returns the alert rows.
    pub fn run(&self, batch: &RecordBatch) -> Result<Vec<AlertRow>> {
        let cols = Columns::resolve(batch, &self.cfg)?;
        let n = batch.num_rows();
        let mut order: Vec<usize> = (0..n).filter(|&r| cols.entity.is_valid(r) && cols.time.is_valid(r)).collect();
        order.sort_by_key(|&r| epoch_secs(cols.time.value(r)));
        let mut out = Vec::new();
        let mut st = self.state.lock().map_err(|_| anyhow::anyhow!("track_behaviour state poisoned"))?;
        let st = &mut *st;
        for r in order {
            self.report(st, &cols, r, &mut out);
        }
        if st.now - st.last_sweep >= 300.min(self.p.repeat) {
            self.sweep(st, &mut out);
            st.last_sweep = st.now;
        }
        Ok(out)
    }

    fn track_id(st: &mut State, entity: &str) -> u32 {
        if let Some(&id) = st.ids.get(entity) {
            return id;
        }
        let track = Track { entity: entity.to_string(), ..Default::default() };
        let id = match st.free.pop() {
            Some(id) => {
                st.tracks[id as usize] = Some(track);
                id
            }
            None => {
                st.tracks.push(Some(track));
                (st.tracks.len() - 1) as u32
            }
        };
        st.ids.insert(entity.to_string(), id);
        id
    }

    fn report(&self, st: &mut State, c: &Columns, r: usize, out: &mut Vec<AlertRow>) {
        let t = epoch_secs(c.time.value(r));
        let ev = c.event_ts.as_ref().filter(|a| a.is_valid(r)).map(|a| epoch_secs(a.value(r))).unwrap_or(t);
        st.now = st.now.max(t);
        st.now_event_ts = st.now_event_ts.max(ev);
        let id = Self::track_id(st, c.entity.value(r));
        let p = &self.p;
        let repeat = p.repeat;

        // Identity.
        if let (Some(rule), Some(ident)) = (&p.identity, &c.ident) {
            let now: Vec<String> = ident.iter().map(|a| if a.is_valid(r) { a.value(r).trim().to_string() } else { String::new() }).collect();
            let tr = st.tracks[id as usize].as_mut().expect("live track");
            if tr.ident.len() == now.len() {
                let changes: Vec<String> = rule
                    .fields
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !tr.ident[*i].is_empty() && !now[*i].is_empty() && tr.ident[*i] != now[*i])
                    .map(|(i, f)| format!("{f} {} → {}", tr.ident[i], now[i]))
                    .collect();
                if !changes.is_empty() {
                    let (lat, lon) = tr.good.as_ref().map(|g| (g.lat, g.lon)).unwrap_or((f64::NAN, f64::NAN));
                    out.push(AlertRow {
                        alert_id: format!("identity_change-{}-{t}", tr.entity),
                        entity: tr.entity.clone(),
                        entity_type: tr.etype.clone(),
                        kind: "identity_change".into(),
                        phase: "start",
                        score: rule.score,
                        reason: changes.join("; "),
                        lat,
                        lon,
                        time: t,
                        event_ts: ev,
                        other_entity: String::new(),
                        zone: String::new(),
                        duration_s: 0.0,
                    });
                }
            }
            for (i, v) in now.into_iter().enumerate() {
                if tr.ident.len() <= i {
                    tr.ident.push(v);
                } else if !v.is_empty() {
                    tr.ident[i] = v;
                }
            }
        }

        let (Some(lat_a), Some(lon_a)) = (&c.lat, &c.lon) else {
            let tr = st.tracks[id as usize].as_mut().expect("live track");
            tr.last_t = tr.last_t.max(t);
            tr.last_event_ts = ev;
            return;
        };
        if !lat_a.is_valid(r) || !lon_a.is_valid(r) {
            return;
        }
        let (lat, lon) = (lat_a.value(r), lon_a.value(r));
        if !lat.is_finite() || !lon.is_finite() || lat.abs() > 90.0 {
            return;
        }
        let etype = c.etype.as_ref().filter(|a| a.is_valid(r)).map(|a| a.value(r).to_string());
        let nav = c.nav.as_ref().filter(|a| a.is_valid(r)).map(|a| a.value(r).to_string());

        // Previous report (any) and fix (good), and the silence that just ended.
        let (prev_t, prev_good) = {
            let tr = st.tracks[id as usize].as_mut().expect("live track");
            if let Some(e) = etype {
                tr.etype = e;
            }
            if let Some(nv) = nav {
                tr.nav = nv;
            }
            let prev = (tr.last_t, tr.good.clone());
            if t < tr.last_t {
                return; // out of order
            }
            tr.last_t = t;
            tr.last_event_ts = ev;
            prev
        };
        let sog_col = c.speed.as_ref().filter(|a| a.is_valid(r)).map(|a| a.value(r));
        let sog = sog_col.unwrap_or_else(|| match &prev_good {
            Some(g) if t > g.t => dist_km((g.lat, g.lon), (lat, lon)) / ((t - g.t) as f64 / 3600.0) / KM_PER_NM,
            _ => 0.0,
        });
        let fix = Fix { t, lat, lon, sog };

        // Gap: learn coverage where the silence was; close an open dark period.
        if let (Some((g, min_gap, full, long, hl)), Some(pg)) = (&p.gap, &prev_good) {
            let silence = t - prev_t;
            let c0 = cell(pg.lat, pg.lon, g.cell_resolution);
            let cov = st.coverage.entry(c0).or_default();
            cov.0.add(t, 1.0, *hl);
            if silence >= *long {
                cov.1.add(t, 1.0, *hl);
            }
            if silence >= *min_gap {
                // Score with the coverage as it was before this silence counted.
                let coverage = self.zone_coverage(g, pg, coverage_of(st.coverage.get(&c0), t, g.prior_rate, *hl, silence >= *long));
                let score = gap_score(coverage, silence, *min_gap, *full);
                let tr = st.tracks[id as usize].as_mut().expect("live track");
                let jump = dist_km((pg.lat, pg.lon), (lat, lon));
                let reason = format!(
                    "silent {:.1} h where coverage is {:.2}; reappeared {:.0} km away",
                    silence as f64 / 3600.0,
                    coverage,
                    jump
                );
                if score >= g.min_score || tr.alerts.contains_key("dark_period") {
                    raise(tr, out, "dark_period", "dark_period", pg.t, t, ev, score, reason, String::new(), String::new(), (pg.lat, pg.lon), repeat);
                }
                clear(tr, out, "dark_period", t, ev);
            }
        }

        // Kinematics: is this a good fix? A report consistent with a displaced
        // track stays on it (however reachable the last good fix has become with
        // time); one consistent with the last good fix only is good again.
        let good = match (&p.kinematics, &prev_good) {
            (Some(k), Some(g)) if t > g.t => {
                let tr = st.tracks[id as usize].as_mut().expect("live track");
                let kn = |a: &Fix| dist_km((a.lat, a.lon), (lat, lon)) / ((t - a.t).max(1) as f64 / 3600.0) / KM_PER_NM;
                let v_good = kn(g);
                let within = secs(&k.confirm_within).max(1);
                let on_suspect = tr.suspect.as_ref().is_some_and(|(s, _)| t > s.t && t - s.t <= within && kn(s) <= k.max_speed_kn);
                // A displaced track that carries on from the fix before the last good
                // one: the last "good" fix was the glitch (taken after a silence, when
                // the jump spread over the silence looked possible, or the first fix).
                // Checked only as the displaced track would be confirmed.
                let confirming = tr.suspect.as_ref().is_some_and(|s| s.1 + 1 == k.confirm.max(2));
                // (With no fix before it, the entity's first fix was the glitch.)
                let resumes = on_suspect && confirming && tr.good_prev.as_ref().is_none_or(|gp| t > gp.t && kn(gp) <= k.max_speed_kn);
                if resumes {
                    tr.suspect = None;
                    st.glitches += 1;
                    true
                } else if on_suspect {
                    let count = tr.suspect.as_ref().map_or(1, |s| s.1 + 1);
                    tr.suspect = Some((fix.clone(), count));
                    if count >= k.confirm {
                        let off = dist_km((g.lat, g.lon), (lat, lon));
                        let reason = format!("reports {off:.0} km from its last good fix, on a consistent displaced track");
                        raise(tr, out, "position_jump", "position_jump", g.t, t, ev, 0.9, reason, String::new(), String::new(), (lat, lon), repeat);
                    }
                    false
                } else if v_good <= k.max_speed_kn {
                    if let Some((_, count)) = tr.suspect.take() {
                        if count < k.confirm {
                            st.glitches += 1;
                        }
                    }
                    clear(tr, out, "position_jump", t, ev);
                    true
                } else {
                    tr.suspect = Some((fix.clone(), 1));
                    if k.confirm <= 1 {
                        let reason = format!("reports {:.0} km from its last good fix ({v_good:.0} kn implied)", dist_km((g.lat, g.lon), (lat, lon)));
                        raise(tr, out, "position_jump", "position_jump", g.t, t, ev, 0.9, reason, String::new(), String::new(), (lat, lon), repeat);
                    }
                    false
                }
            }
            _ => true,
        };
        if !good {
            return;
        }
        let zones_here = if self.zones.zones.is_empty() { Vec::new() } else { self.zones.at(lat, lon) };

        // Loiter.
        if let Some((l, min_d)) = &p.loiter {
            let tr = st.tracks[id as usize].as_mut().expect("live track");
            let eligible = included(&l.include_types, &tr.etype) && !excluded(&l.exclude_nav, &tr.nav) && fix.sog <= l.max_speed_kn;
            if !eligible {
                tr.loiter_anchor = None;
                clear(tr, out, "loiter", t, ev);
            } else {
                match &tr.loiter_anchor {
                    Some(a) if dist_km((a.lat, a.lon), (lat, lon)) <= l.radius_km => {
                        let dwell = t - a.t;
                        let (alat, alon) = (a.lat, a.lon);
                        let in_excluded = self.zones.any_of(&self.zones.at(alat, alon), &l.exclude_zones);
                        if dwell >= *min_d && !in_excluded {
                            let score = 0.5 + 0.5 * ((dwell - min_d) as f64 / *min_d as f64).min(1.0);
                            if score >= l.min_score {
                                let reason = format!("{} at {:.1} kn within {:.0} km for {:.1} h, outside any excluded zone", tr.nav, fix.sog, l.radius_km, dwell as f64 / 3600.0);
                                let start = tr.loiter_anchor.as_ref().map_or(t, |a| a.t);
                                raise(tr, out, "loiter", "loiter", start, t, ev, score, reason, String::new(), String::new(), (alat, alon), repeat);
                            }
                        }
                    }
                    _ => {
                        tr.loiter_anchor = Some(fix.clone());
                        clear(tr, out, "loiter", t, ev);
                    }
                }
            }
        }

        // Zone rules.
        if !p.zone_rules.is_empty() {
            let tr = st.tracks[id as usize].as_mut().expect("live track");
            tr.zone_since.retain(|z, _| zones_here.contains(z));
            for &z in &zones_here {
                tr.zone_since.entry(z).or_insert(t);
            }
            for (rule, min_d, alert) in &p.zone_rules {
                for &z in &zones_here {
                    let zone = &self.zones.zones[z as usize];
                    if zone.kind != rule.kind || !included(&rule.types, &tr.etype) || !included(&rule.nav, &tr.nav) {
                        continue;
                    }
                    let since = tr.zone_since[&z];
                    if t - since >= *min_d {
                        let key = format!("{alert}:{z}");
                        let reason = format!("{} ({}) inside {} for {:.1} h", tr.etype, tr.nav, zone.name, (t - since) as f64 / 3600.0);
                        raise(tr, out, &key, alert, since, t, ev, rule.score, reason, String::new(), zone.name.clone(), (lat, lon), repeat);
                    }
                }
            }
            let open: Vec<String> = tr
                .alerts
                .keys()
                .filter(|k| {
                    p.zone_rules.iter().any(|(_, _, a)| k.starts_with(&format!("{a}:")))
                        && k.rsplit(':').next().and_then(|z| z.parse::<u32>().ok()).is_some_and(|z| !zones_here.contains(&z) || !matches_rule(&self.zones, &p.zone_rules, k, z, tr))
                })
                .cloned()
                .collect();
            for k in open {
                clear(tr, out, &k, t, ev);
            }
        }

        // Lane departure.
        if let Some((l, hl)) = &p.lane {
            let c1 = cell(lat, lon, l.cell_resolution);
            let entered = {
                let tr = st.tracks[id as usize].as_ref().expect("live track");
                tr.lane_cell != c1
            };
            if entered {
                let d = st.density.entry(c1).or_default();
                let others = d.at(t, *hl);
                d.add(t, 1.0, *hl);
                let tr = st.tracks[id as usize].as_mut().expect("live track");
                tr.lane_cell = c1;
                let eligible = included(&l.include_types, &tr.etype) && fix.sog >= l.min_speed_kn && !self.zones.any_of(&zones_here, &l.exclude_zones);
                let mut quiet = false;
                if eligible && !p.lane_reference.is_empty() {
                    if !p.lane_reference.contains(&c1) && others < l.max_density {
                        quiet = true;
                        tr.lane_quiet += 1;
                        if tr.lane_quiet >= l.min_cells {
                            let reason = format!("under way at {:.1} kn off the charted lanes, through cells with {:.1} transits", fix.sog, others);
                            raise(tr, out, "lane_departure", "lane_departure", t, t, ev, 0.8, reason, String::new(), String::new(), (lat, lon), repeat);
                        }
                    }
                } else if eligible && tr.lane_recent.len() >= (l.history / 2).max(1) {
                    let mut v: Vec<f64> = tr.lane_recent.iter().copied().collect();
                    v.sort_by(|a, b| a.total_cmp(b));
                    let med = v[v.len() / 2];
                    if med >= l.min_density && (others + 1.0) / (med + 1.0) <= l.max_ratio {
                        quiet = true;
                        tr.lane_quiet += 1;
                        if tr.lane_quiet >= l.min_cells {
                            let reason = format!(
                                "under way at {:.1} kn through cells with {:.1} transits vs {:.0} along its recent track",
                                fix.sog, others, med
                            );
                            let score = 0.6 + 0.4 * (1.0 - (others + 1.0) / (med + 1.0) / l.max_ratio).clamp(0.0, 1.0);
                            raise(tr, out, "lane_departure", "lane_departure", t, t, ev, score, reason, String::new(), String::new(), (lat, lon), repeat);
                        }
                    }
                }
                if !quiet && eligible {
                    tr.lane_quiet = 0;
                    clear(tr, out, "lane_departure", t, ev);
                }
                // The recent track learns only while on the lanes.
                if !quiet && !tr.alerts.contains_key("lane_departure") {
                    tr.lane_recent.push_back(others);
                    while tr.lane_recent.len() > l.history.max(1) {
                        tr.lane_recent.pop_front();
                    }
                }
            }
        }

        // Encounter.
        if let Some((e, min_d, skew, _)) = &p.encounter {
            let cd = (e.distance_km / 111.2).max(1e-4);
            let key = ((lat / cd).floor() as i64, (lon * lat.to_radians().cos().max(0.05) / cd).floor() as i64);
            let (eligible, old_key) = {
                let tr = st.tracks[id as usize].as_ref().expect("live track");
                let ok = included(&e.include_types, &tr.etype) && !excluded(&e.exclude_nav, &tr.nav) && fix.sog <= e.max_speed_kn && !self.zones.any_of(&zones_here, &e.exclude_zones);
                (ok, tr.slow_key)
            };
            if let Some(k) = old_key {
                if let Some(s) = st.slow.get_mut(&k) {
                    s.remove(&id);
                }
            }
            if eligible {
                st.slow.entry(key).or_default().insert(id);
                st.tracks[id as usize].as_mut().expect("live track").slow_key = Some(key);
                let mut met = Vec::new();
                for dx in -1..=1 {
                    for dy in -1..=1 {
                        if let Some(s) = st.slow.get(&(key.0 + dx, key.1 + dy)) {
                            for &j in s {
                                if j == id {
                                    continue;
                                }
                                if let Some(g) = st.tracks[j as usize].as_ref().and_then(|o| o.good.as_ref()) {
                                    if (g.t - t).abs() <= *skew && dist_km((g.lat, g.lon), (lat, lon)) <= e.distance_km {
                                        met.push(j);
                                    }
                                }
                            }
                        }
                    }
                }
                for j in met {
                    let pair = (id.min(j), id.max(j));
                    let (first, last) = st.pairs.entry(pair).or_insert((t, t));
                    *last = t;
                    let (first, _) = (*first, *last);
                    if t - first >= *min_d {
                        let names: Vec<(String, String)> = [id, j]
                            .iter()
                            .map(|&k| {
                                let tr = st.tracks[k as usize].as_ref().expect("live track");
                                (tr.entity.clone(), tr.etype.clone())
                            })
                            .collect();
                        for (me, other) in [(id, &names[1]), (j, &names[0])] {
                            let tr = st.tracks[me as usize].as_mut().expect("live track");
                            let reason = format!("within {:.1} km of {} ({}) at ≤ {:.0} kn for {:.1} h, outside any excluded zone", e.distance_km, other.0, other.1, e.max_speed_kn, (t - first) as f64 / 3600.0);
                            let (alat, alon) = tr.good.as_ref().map(|g| (g.lat, g.lon)).unwrap_or((lat, lon));
                            let key = format!("encounter:{}", other.0);
                            raise(tr, out, &key, "encounter", first, t, ev, 0.9, reason, other.0.clone(), String::new(), (alat, alon), repeat);
                        }
                    }
                }
            } else {
                st.tracks[id as usize].as_mut().expect("live track").slow_key = None;
            }
        }

        let tr = st.tracks[id as usize].as_mut().expect("live track");
        tr.good_prev = tr.good.replace(fix);
    }

    /// Learned coverage adjusted by the receiver-network zones, if any are named.
    fn zone_coverage(&self, g: &GapRule, at: &Fix, learned: f64) -> f64 {
        if g.coverage_zones.is_empty() {
            return learned;
        }
        if self.zones.any_of(&self.zones.at(at.lat, at.lon), &g.coverage_zones) {
            learned.max(g.zone_coverage)
        } else {
            learned * g.outside_factor
        }
    }

    /// Silent entities (dark periods in progress), parted pairs, idle entities.
    fn sweep(&self, st: &mut State, out: &mut Vec<AlertRow>) {
        let (now, ev) = (st.now, st.now_event_ts);
        let p = &self.p;
        if let Some((g, min_gap, full, _, hl)) = &p.gap {
            for tr in st.tracks.iter_mut().flatten() {
                let Some(pg) = &tr.good else { continue };
                let silence = now - tr.last_t;
                if silence < *min_gap {
                    continue;
                }
                let c0 = cell(pg.lat, pg.lon, g.cell_resolution);
                let coverage = self.zone_coverage(g, pg, coverage_of(st.coverage.get(&c0), now, g.prior_rate, *hl, false));
                let score = gap_score(coverage, silence, *min_gap, *full);
                if score >= g.min_score || tr.alerts.contains_key("dark_period") {
                    let reason = format!("silent {:.1} h where coverage is {:.2}", silence as f64 / 3600.0, coverage);
                    let (t0, lat, lon) = (pg.t, pg.lat, pg.lon);
                    raise(tr, out, "dark_period", "dark_period", t0, now, ev, score, reason, String::new(), String::new(), (lat, lon), p.repeat);
                }
            }
        }
        if let Some((_, _, _, timeout)) = &p.encounter {
            let parted: Vec<(u32, u32)> = st.pairs.iter().filter(|(_, (_, last))| now - last > *timeout).map(|(k, _)| *k).collect();
            for (a, b) in parted {
                st.pairs.remove(&(a, b));
                let names: Vec<String> = [a, b].iter().map(|&k| st.tracks[k as usize].as_ref().map(|t| t.entity.clone()).unwrap_or_default()).collect();
                for (me, other) in [(a, &names[1]), (b, &names[0])] {
                    if let Some(tr) = st.tracks[me as usize].as_mut() {
                        clear(tr, out, &format!("encounter:{other}"), now, ev);
                    }
                }
            }
        }
        // Every open alert restates at least once per `repeat`, whichever rule raised
        // it (some rules only re-evaluate now and then, e.g. on entering a new cell),
        // so a consumer windowing the alerts sees each open alert in every window.
        for tr in st.tracks.iter_mut().flatten() {
            let (entity, etype) = (tr.entity.clone(), tr.etype.clone());
            let at = tr.good.as_ref().map(|g| (g.lat, g.lon));
            for a in tr.alerts.values_mut() {
                if now - a.last_emit < p.repeat {
                    continue;
                }
                a.last_emit = now;
                if a.kind != "dark_period" {
                    if let Some((lat, lon)) = at {
                        (a.lat, a.lon) = (lat, lon);
                    }
                }
                out.push(AlertRow {
                    alert_id: a.id.clone(),
                    entity: entity.clone(),
                    entity_type: etype.clone(),
                    kind: a.kind.clone(),
                    phase: "active",
                    score: a.score,
                    reason: a.reason.clone(),
                    lat: a.lat,
                    lon: a.lon,
                    time: now,
                    event_ts: ev,
                    other_entity: a.other.clone(),
                    zone: a.zone.clone(),
                    duration_s: (now - a.started) as f64,
                });
            }
        }
        if p.ttl > 0 {
            let idle: Vec<u32> = st
                .tracks
                .iter()
                .enumerate()
                .filter_map(|(i, t)| t.as_ref().filter(|t| now - t.last_t > p.ttl).map(|_| i as u32))
                .collect();
            for id in idle {
                if let Some(mut tr) = st.tracks[id as usize].take() {
                    let keys: Vec<String> = tr.alerts.keys().cloned().collect();
                    for k in keys {
                        clear(&mut tr, out, &k, now, ev);
                    }
                    if let Some(k) = tr.slow_key {
                        if let Some(s) = st.slow.get_mut(&k) {
                            s.remove(&id);
                        }
                    }
                    st.pairs.retain(|(a, b), _| *a != id && *b != id);
                    st.ids.remove(&tr.entity);
                    st.free.push(id);
                }
            }
        }
    }
}

/// The cells of the lines in a GeoJSON document, with `buffer` rings round them.
pub fn lane_cells(text: &str, res: u8, buffer: u32) -> Result<HashSet<u64>> {
    let doc: serde_json::Value = serde_json::from_str(text).context("not valid JSON")?;
    let features = doc.get("features").and_then(|f| f.as_array()).context("not a GeoJSON FeatureCollection")?;
    let resolution = h3o::Resolution::try_from(res.min(15)).unwrap_or(h3o::Resolution::Four);
    let step_km = (resolution.edge_length_km() / 3.0).max(0.5);
    let mut cells: HashSet<h3o::CellIndex> = HashSet::new();
    let mut line = |pts: &[(f64, f64)]| {
        for w in pts.windows(2) {
            let ((lo0, la0), (lo1, la1)) = (w[0], w[1]);
            let n = (dist_km((la0, lo0), (la1, lo1)) / step_km).ceil().max(1.0) as usize;
            for k in 0..=n {
                let f = k as f64 / n as f64;
                if let Ok(ll) = h3o::LatLng::new(la0 + (la1 - la0) * f, lo0 + (lo1 - lo0) * f) {
                    cells.insert(ll.to_cell(resolution));
                }
            }
        }
    };
    for f in features {
        let Some(g) = f.get("geometry") else { continue };
        let pts = |v: &serde_json::Value| -> Vec<(f64, f64)> {
            v.as_array().map(|a| a.iter().filter_map(|p| Some((p.get(0)?.as_f64()?, p.get(1)?.as_f64()?))).collect()).unwrap_or_default()
        };
        match g.get("type").and_then(|t| t.as_str()) {
            Some("LineString") => line(&pts(&g["coordinates"])),
            Some("MultiLineString") => {
                for part in g["coordinates"].as_array().cloned().unwrap_or_default() {
                    line(&pts(&part));
                }
            }
            _ => {}
        }
    }
    let mut out: HashSet<u64> = HashSet::new();
    for c in cells {
        for d in c.grid_disk::<Vec<_>>(buffer) {
            out.insert(u64::from(d));
        }
    }
    Ok(out)
}

/// A silence's score: the cell's coverage, times a ramp from ½ at `min_gap` to 1
/// at `full_gap`.
fn gap_score(coverage: f64, silence: i64, min_gap: i64, full_gap: f64) -> f64 {
    let span = (full_gap - min_gap as f64).max(1.0);
    coverage * (0.5 + 0.5 * ((silence - min_gap) as f64 / span).clamp(0.0, 1.0))
}

/// Coverage of a cell in 0..1: 1 − (long silences per report) / prior rate, with
/// the prior counted as `1/prior` reports and one long silence. `minus_one`
/// discounts a long silence just counted (the one being scored).
fn coverage_of(c: Option<&(Decayed, Decayed)>, t: i64, prior: f64, hl: f64, minus_one: bool) -> f64 {
    let (reports, long) = c.map(|(r, l)| (r.at(t, hl), l.at(t, hl))).unwrap_or((0.0, 0.0));
    let long = if minus_one { (long - 1.0).max(0.0) } else { long };
    let rate = (long + 1.0) / (reports + 1.0 / prior.max(1e-9));
    (1.0 - rate / prior).clamp(0.0, 1.0)
}

fn matches_rule(zones: &ZoneIndex, rules: &[(ZoneRule, i64, String)], key: &str, z: u32, tr: &Track) -> bool {
    let zone = &zones.zones[z as usize];
    rules
        .iter()
        .any(|(r, _, a)| key.starts_with(&format!("{a}:")) && zone.kind == r.kind && included(&r.types, &tr.etype) && included(&r.nav, &tr.nav))
}

#[allow(clippy::too_many_arguments)]
fn raise(
    tr: &mut Track,
    out: &mut Vec<AlertRow>,
    key: &str,
    kind: &str,
    started: i64,
    t: i64,
    ev: i64,
    score: f64,
    reason: String,
    other: String,
    zone: String,
    at: (f64, f64),
    repeat: i64,
) {
    let row = |a: &Alert, phase: &'static str, tr_entity: &str, etype: &str| AlertRow {
        alert_id: a.id.clone(),
        entity: tr_entity.to_string(),
        entity_type: etype.to_string(),
        kind: a.kind.clone(),
        phase,
        score: a.score,
        reason: a.reason.clone(),
        lat: a.lat,
        lon: a.lon,
        time: t,
        event_ts: ev,
        other_entity: a.other.clone(),
        zone: a.zone.clone(),
        duration_s: (t - a.started) as f64,
    };
    match tr.alerts.get_mut(key) {
        Some(a) => {
            a.score = a.score.max(score);
            a.reason = reason;
            (a.lat, a.lon) = at;
            if t - a.last_emit >= repeat {
                a.last_emit = t;
                out.push(row(a, "active", &tr.entity, &tr.etype));
            }
        }
        None => {
            let a = Alert {
                id: format!("{kind}-{}-{started}", tr.entity),
                kind: kind.to_string(),
                started,
                last_emit: t,
                score,
                reason,
                other,
                zone,
                lat: at.0,
                lon: at.1,
            };
            out.push(row(&a, "start", &tr.entity, &tr.etype));
            tr.alerts.insert(key.to_string(), a);
        }
    }
}

fn clear(tr: &mut Track, out: &mut Vec<AlertRow>, key: &str, t: i64, ev: i64) {
    if let Some(a) = tr.alerts.remove(key) {
        out.push(AlertRow {
            alert_id: a.id,
            entity: tr.entity.clone(),
            entity_type: tr.etype.clone(),
            kind: a.kind,
            phase: "end",
            score: a.score,
            reason: a.reason,
            lat: a.lat,
            lon: a.lon,
            time: t,
            event_ts: ev,
            other_entity: a.other,
            zone: a.zone,
            duration_s: (t - a.started) as f64,
        });
    }
}

/// The alert rows as a batch.
pub fn alerts_batch(rows: &[AlertRow]) -> Result<RecordBatch> {
    let s = |f: fn(&AlertRow) -> &str| -> ArrayRef { Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>())) };
    let schema = Schema::new(vec![
        Field::new("alert_id", DataType::Utf8, false),
        Field::new("entity", DataType::Utf8, false),
        Field::new("entity_type", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("phase", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
        Field::new("reason", DataType::Utf8, false),
        Field::new("lat", DataType::Float64, true),
        Field::new("lon", DataType::Float64, true),
        Field::new("time", DataType::Int64, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("other_entity", DataType::Utf8, false),
        Field::new("zone", DataType::Utf8, false),
        Field::new("duration_s", DataType::Float64, false),
    ]);
    let opt = |v: f64| v.is_finite().then_some(v);
    let columns: Vec<ArrayRef> = vec![
        s(|r| &r.alert_id),
        s(|r| &r.entity),
        s(|r| &r.entity_type),
        s(|r| &r.kind),
        s(|r| r.phase),
        Arc::new(Float64Array::from(rows.iter().map(|r| r.score).collect::<Vec<_>>())),
        s(|r| &r.reason),
        Arc::new(Float64Array::from(rows.iter().map(|r| opt(r.lat)).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(rows.iter().map(|r| opt(r.lon)).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(rows.iter().map(|r| r.time).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(rows.iter().map(|r| r.event_ts).collect::<Vec<_>>())),
        s(|r| &r.other_entity),
        s(|r| &r.zone),
        Arc::new(Float64Array::from(rows.iter().map(|r| r.duration_s).collect::<Vec<_>>())),
    ];
    RecordBatch::try_new(Arc::new(schema), columns).context("[TrackBehaviour] building alerts batch")
}

#[async_trait]
impl Stage for TrackBehaviourStage {
    async fn process(&self, input: StageBatch, _ctx: &StageContext) -> Result<Vec<StageBatch>> {
        if input.num_rows() == 0 {
            return Ok(vec![]);
        }
        let rows = self.run(&input.batch)?;
        if rows.is_empty() {
            return Ok(vec![]);
        }
        match alerts_batch(&rows) {
            Ok(b) => Ok(vec![StageBatch::new(b, input.epoch)]),
            Err(e) => {
                warn!(error = %e, "[TrackBehaviour] failed to build the alerts batch");
                Ok(vec![])
            }
        }
    }

    fn name(&self) -> &str {
        "track_behaviour"
    }

    async fn init(&self, _ctx: &StageContext) -> Result<()> {
        let p = &self.p;
        info!(
            entity = %self.cfg.entity,
            zones = self.zones.zones.len(),
            gap = p.gap.is_some(),
            loiter = p.loiter.is_some(),
            encounter = p.encounter.is_some(),
            zone_rules = p.zone_rules.len(),
            lane = p.lane.is_some(),
            kinematics = p.kinematics.is_some(),
            identity = p.identity.is_some(),
            "[TrackBehaviour] initialised"
        );
        debug!(repeat_s = p.repeat, ttl_s = p.ttl, "[TrackBehaviour] timing");
        Ok(())
    }
}
