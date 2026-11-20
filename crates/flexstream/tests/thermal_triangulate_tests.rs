//! Tests for the `thermal_triangulate` stage, driven by a small synthetic
//! sensor model that follows the stage's input contract: platforms in survey
//! lanes, a 32 × 24 downward thermopile reporting up to 16 peaks with equiangular 2.8125° pixels,
//! reported-pose noise (GNSS 1.5 m / 2 m, attitude 0.3° / 0.5°), centroid noise
//! `0.1 + 0.5/SNR` px, SNR-based detection, apparent contrast
//! `ΔT × min(1, area·cos n / (r·p)²) × exp(−r/L)`, blob merging within 1 px, and
//! false peaks near the detection threshold.
//!
//! Covered: accuracy vs views and range (acceptance: median horizontal error
//! ≤ 2 m for fixes with ≥ 5 views), false-peak and single-platform clutter
//! rejection, merged blobs, rooftop height, class assignment, zone / stationary /
//! fire / crowd / unclassified anomaly rules, slot and lateness handling, the
//! Arrow input and output shapes, and config parsing through `StageConfig`.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Float32Array, Float32Builder, Float64Array, Int32Array, Int64Array, ListBuilder,
    StringArray, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use flexstream::engine::stage::{Stage, StageBatch, StageConfig, StageContext};
use flexstream::engine::stages::thermal_triangulate::{
    body_to_ned, cells_schema, fixes_schema, Fix, Peak, Reading, SlotBuffer, SpotTracker, TargetClass,
    ThermalTriangulateConfig, ThermalTriangulateStage, ZoneIndex,
};

// ─── Synthetic world ──────────────────────────────────────────────────────────

const LAT0: f64 = 33.16;
const LON0: f64 = -117.35;
const PIXEL_DEG: f64 = 2.8125;
const NEDT: f64 = 0.01;
const M_PER_DEG_LAT: f64 = 6_371_008.8 * std::f64::consts::PI / 180.0;

fn m_per_deg_lon() -> f64 {
    M_PER_DEG_LAT * LAT0.to_radians().cos()
}

fn to_latlon(x: f64, y: f64) -> (f64, f64) {
    (LAT0 + y / M_PER_DEG_LAT, LON0 + x / m_per_deg_lon())
}

fn to_xy(lat: f64, lon: f64) -> (f64, f64) {
    ((lon - LON0) * m_per_deg_lon(), (lat - LAT0) * M_PER_DEG_LAT)
}

/// A heat source: position (east, north, height above ground, metres), contrast, area.
#[derive(Debug, Clone, Copy)]
struct Target {
    x: f64,
    y: f64,
    z: f64,
    dt: f64,
    area: f64,
}

fn person(x: f64, y: f64) -> Target {
    Target { x, y, z: 1.2, dt: 12.0, area: 0.6 }
}

fn vehicle(x: f64, y: f64) -> Target {
    Target { x, y, z: 1.0, dt: 50.0, area: 3.5 }
}

/// True platform pose (east, north, height above ground; degrees).
#[derive(Debug, Clone, Copy)]
struct Pose {
    x: f64,
    y: f64,
    alt: f64,
    heading: f64,
    pitch: f64,
    roll: f64,
}

/// Survey lanes running north/south, alternating direction, `spacing` apart,
/// covering a square of ±`half` metres.
fn swarm(half: f64, spacing: f64, alt: f64, rng: &mut StdRng) -> Vec<Pose> {
    let mut out = Vec::new();
    let lanes = (2.0 * half / spacing) as i32;
    for lane in 0..=lanes {
        let x = -half + lane as f64 * spacing;
        let offset = if lane % 2 == 0 { 0.0 } else { spacing / 2.0 };
        let mut y = -half + offset;
        while y <= half {
            out.push(Pose {
                x,
                y,
                alt,
                heading: if lane % 2 == 0 { 0.0 } else { 180.0 } + rng.gen_range(-3.0..3.0),
                pitch: rng.gen_range(-2.0..2.0),
                roll: rng.gen_range(-2.0..2.0),
            });
            y += spacing;
        }
    }
    out
}

fn gauss(rng: &mut StdRng) -> f64 {
    // Box-Muller.
    let u1: f64 = rng.gen_range(f64::EPSILON..1.0);
    let u2: f64 = rng.gen();
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

/// Body → NED rotation matrix `Rz(heading)·Ry(pitch)·Rx(roll)`, written out
/// independently of the stage.
fn rotation(heading: f64, pitch: f64, roll: f64) -> [[f64; 3]; 3] {
    let (sy, cy) = heading.to_radians().sin_cos();
    let (sp, cp) = pitch.to_radians().sin_cos();
    let (sr, cr) = roll.to_radians().sin_cos();
    let rz = [[cy, -sy, 0.0], [sy, cy, 0.0], [0.0, 0.0, 1.0]];
    let ry = [[cp, 0.0, sp], [0.0, 1.0, 0.0], [-sp, 0.0, cp]];
    let rx = [[1.0, 0.0, 0.0], [0.0, cr, -sr], [0.0, sr, cr]];
    let mul = |a: [[f64; 3]; 3], b: [[f64; 3]; 3]| {
        let mut m = [[0.0; 3]; 3];
        for i in 0..3 {
            for j in 0..3 {
                m[i][j] = (0..3).map(|k| a[i][k] * b[k][j]).sum();
            }
        }
        m
    };
    mul(mul(rz, ry), rx)
}

struct Sim {
    rng: StdRng,
    /// 0 = perfect sensor and navigation; 1 = the contract's noise model.
    noise: f64,
    night: bool,
    /// Probability of a false peak per reading.
    false_rate: f64,
    /// Street-level targets (below 2 m) are hidden beyond this off-nadir angle.
    street_max_off_nadir_deg: Option<f64>,
}

impl Sim {
    fn new(seed: u64) -> Self {
        Self { rng: StdRng::seed_from_u64(seed), noise: 1.0, night: false, false_rate: 0.05, street_max_off_nadir_deg: None }
    }

    fn atten(&self) -> f64 {
        if self.night { 2500.0 } else { 4000.0 }
    }

    /// One reading of one platform: the reported pose and the detected peaks.
    fn observe(&mut self, id: u64, pose: &Pose, targets: &[Target]) -> (Reading, Vec<Peak>) {
        let r = rotation(pose.heading, pose.pitch, pose.roll);
        let p = PIXEL_DEG.to_radians();
        // (across px, along px, apparent, width)
        let mut blobs: Vec<(f64, f64, f64, f64)> = Vec::new();
        for t in targets {
            let v = [t.y - pose.y, t.x - pose.x, pose.alt - t.z];
            let range = (v[0] * v[0] + v[1] * v[1] + v[2] * v[2]).sqrt();
            // Rᵀ·v: NED → body.
            let b: Vec<f64> = (0..3).map(|j| (0..3).map(|i| r[i][j] * v[i]).sum::<f64>() / range).collect();
            if b[2] <= 0.0 {
                continue;
            }
            let across = b[1].atan2(b[2]).to_degrees();
            let along = b[0].atan2(b[2]).to_degrees();
            if across.abs() > 45.0 || along.abs() > 33.75 {
                continue;
            }
            let n = b[2].acos();
            if let Some(max) = self.street_max_off_nadir_deg {
                if t.z < 2.0 && n.to_degrees() > max {
                    continue;
                }
            }
            let foot = range * p;
            let fill = (t.area * n.cos() / (foot * foot)).min(1.0);
            let apparent = t.dt * fill * (-range / self.atten()).exp();
            let width = (t.area.sqrt() / foot).max(1.0);
            blobs.push((across / PIXEL_DEG, along / PIXEL_DEG, apparent, width));
        }
        // Sources within 1 px merge (intensity-weighted centroid).
        blobs.sort_by(|a, b| b.2.abs().total_cmp(&a.2.abs()));
        let mut merged: Vec<(f64, f64, f64, f64)> = Vec::new();
        for (u, w, i, width) in blobs {
            if let Some(m) = merged.iter_mut().find(|m| (m.0 - u).hypot(m.1 - w) <= 1.0) {
                let (wa, wb) = (m.2.abs(), i.abs());
                let sep = (m.0 - u).hypot(m.1 - w);
                m.0 = (m.0 * wa + u * wb) / (wa + wb);
                m.1 = (m.1 * wa + w * wb) / (wa + wb);
                m.2 += i;
                m.3 = m.3.max(width).max(sep + 1.0);
            } else {
                merged.push((u, w, i, width));
            }
        }
        let mut peaks = Vec::new();
        for (u, w, i, width) in merged {
            let snr = i.abs() / NEDT;
            if snr + self.noise * gauss(&mut self.rng) < 5.0 {
                continue;
            }
            let sigma = 0.1 + 0.5 / snr;
            let u = u + self.noise * sigma * gauss(&mut self.rng);
            let w = w + self.noise * sigma * gauss(&mut self.rng);
            let i = i + self.noise * NEDT * gauss(&mut self.rng);
            peaks.push(pixel_to_peak(u, w, i, width));
        }
        if self.rng.gen::<f64>() < self.false_rate {
            peaks.push(self.false_peak());
        }
        peaks.sort_by(|a, b| b.intensity_c.abs().total_cmp(&a.intensity_c.abs()));
        peaks.truncate(16);
        (self.report(id, pose), peaks)
    }

    fn false_peak(&mut self) -> Peak {
        let u = self.rng.gen_range(-16.0..16.0);
        let w = self.rng.gen_range(-12.0..12.0);
        let sign = if self.rng.gen::<f64>() < 0.7 { 1.0 } else { -1.0 };
        pixel_to_peak(u, w, sign * self.rng.gen_range(0.05..0.07), 1.0)
    }

    /// The platform's reported pose (navigation noise added).
    fn report(&mut self, id: u64, pose: &Pose) -> Reading {
        let k = self.noise;
        let x = pose.x + k * 1.5 * gauss(&mut self.rng);
        let y = pose.y + k * 1.5 * gauss(&mut self.rng);
        let (lat, lon) = to_latlon(x, y);
        Reading {
            drone: id,
            lat,
            lon,
            alt_m: pose.alt + k * 2.0 * gauss(&mut self.rng),
            heading_deg: pose.heading + k * 0.5 * gauss(&mut self.rng),
            pitch_deg: pose.pitch + k * 0.3 * gauss(&mut self.rng),
            roll_deg: pose.roll + k * 0.3 * gauss(&mut self.rng),
            sun_elev_deg: if self.night { -20.0 } else { 35.0 },
        }
    }

    /// One slot: every platform observes every target once.
    fn slot(&mut self, swarm: &[Pose], targets: &[Target]) -> SlotBuffer {
        let mut buf = SlotBuffer::default();
        for (i, pose) in swarm.iter().enumerate() {
            let (reading, peaks) = self.observe(i as u64, pose, targets);
            buf.push(reading, peaks);
        }
        buf
    }
}

/// Sensor-pixel position → the reading's (azimuth, off-nadir) line of sight.
fn pixel_to_peak(across_px: f64, along_px: f64, intensity: f64, width: f64) -> Peak {
    let tu = (across_px * PIXEL_DEG).to_radians().tan();
    let tw = (along_px * PIXEL_DEG).to_radians().tan();
    let norm = (tu * tu + tw * tw + 1.0).sqrt();
    let (bx, by, bz) = (tw / norm, tu / norm, 1.0 / norm);
    Peak {
        az_deg: by.atan2(bx).to_degrees(),
        off_nadir_deg: bz.acos().to_degrees(),
        intensity_c: intensity,
        width_px: width,
    }
}

/// Targets on a jittered grid inside ±`half` m, at least `min_sep` apart.
fn scatter(n: usize, half: f64, min_sep: f64, rng: &mut StdRng, make: impl Fn(f64, f64, usize) -> Target) -> Vec<Target> {
    let mut out: Vec<Target> = Vec::new();
    let mut tries = 0;
    while out.len() < n && tries < 100_000 {
        tries += 1;
        let (x, y) = (rng.gen_range(-half..half), rng.gen_range(-half..half));
        if out.iter().all(|t| (t.x - x).hypot(t.y - y) >= min_sep) {
            out.push(make(x, y, out.len()));
        }
    }
    out
}

fn stage(yaml: &str, zones: Option<ZoneIndex>) -> ThermalTriangulateStage {
    let cfg: ThermalTriangulateConfig = serde_yaml::from_str(yaml).unwrap();
    ThermalTriangulateStage::with_zones(&cfg, zones).unwrap()
}

fn fix_xy(f: &Fix) -> (f64, f64) {
    to_xy(f.lat, f.lon)
}

/// Nearest target to a fix: (index, horizontal distance).
fn nearest(f: &Fix, targets: &[Target]) -> (usize, f64) {
    let (x, y) = fix_xy(f);
    targets.iter().enumerate()
        .map(|(i, t)| (i, (t.x - x).hypot(t.y - y)))
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .unwrap()
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    if v.is_empty() { f64::NAN } else { v[v.len() / 2] }
}

/// Square polygon around local (x, y) bounds, as a GeoJSON feature.
fn zone_feature(name: &str, props: &str, x0: f64, y0: f64, x1: f64, y1: f64) -> String {
    let (la0, lo0) = to_latlon(x0, y0);
    let (la1, lo1) = to_latlon(x1, y1);
    format!(
        r#"{{"type":"Feature","properties":{{"name":"{name}"{props}}},"geometry":{{"type":"Polygon","coordinates":[[[{lo0},{la0}],[{lo1},{la0}],[{lo1},{la1}],[{lo0},{la1}],[{lo0},{la0}]]]}}}}"#
    )
}

/// Test zones: a rail strip along y ≈ 190, ocean x < −250, a highway strip along x ≈ 200.
fn test_zones(rules: &str) -> ZoneIndex {
    let fc = format!(
        r#"{{"type":"FeatureCollection","features":[{},{},{}]}}"#,
        zone_feature("rail_corridor", r#","active":"always""#, -400.0, 180.0, 400.0, 200.0),
        zone_feature("ocean", r#","active":"night""#, -900.0, -400.0, -250.0, 400.0),
        zone_feature("i5_corridor", r#","active":"always","rule":"stationary""#, 190.0, -400.0, 210.0, 170.0),
    );
    let rules: HashMap<String, flexstream::engine::stages::thermal_triangulate::ZoneRuleConfig> =
        serde_yaml::from_str(rules).unwrap();
    ZoneIndex::from_geojson(&fc, &rules).unwrap()
}

const HAWKEYE_RULES: &str = "
rail_corridor: { exempt: [train, rooftop] }
ocean: { classes: [person] }
i5_corridor: { classes: [vehicle, person, unknown] }
";

// ─── Geometry ─────────────────────────────────────────────────────────────────

#[test]
fn body_frame_convention_matches_the_contract() {
    // Straight down is straight down whatever the heading.
    let d = body_to_ned(0.0, 0.0, 123.0, 0.0, 0.0);
    assert!((d[2] - 1.0).abs() < 1e-12);
    // 30° off nadir toward the nose, heading east → east and down.
    let d = body_to_ned(0.0, 30.0, 90.0, 0.0, 0.0);
    assert!(d[0].abs() < 1e-12 && (d[1] - 0.5).abs() < 1e-12 && (d[2] - 0.75f64.sqrt()).abs() < 1e-12);
    // Azimuth 90° is starboard: heading north → east.
    let d = body_to_ned(90.0, 30.0, 0.0, 0.0, 0.0);
    assert!((d[1] - 0.5).abs() < 1e-12);
    // Right wing down tilts the nadir view to port (west when heading north);
    // nose up tilts it forward.
    assert!(body_to_ned(0.0, 0.0, 0.0, 0.0, 10.0)[1] < 0.0);
    assert!(body_to_ned(0.0, 0.0, 0.0, 10.0, 0.0)[0] > 0.0);
    // Agrees with the independently written matrix for an arbitrary attitude.
    let (a, n, h, p, r) = (37.0f64, 22.0f64, 211.0, 3.0, -4.0);
    let m = rotation(h, p, r);
    let b = [n.to_radians().sin() * a.to_radians().cos(), n.to_radians().sin() * a.to_radians().sin(), n.to_radians().cos()];
    let d = body_to_ned(a, n, h, p, r);
    for (i, row) in m.iter().enumerate() {
        assert!((d[i] - (0..3).map(|k| row[k] * b[k]).sum::<f64>()).abs() < 1e-12);
    }
}

#[test]
fn perfect_data_converges_exactly() {
    let mut rng = StdRng::seed_from_u64(1);
    let drones = swarm(400.0, 67.0, 150.0, &mut rng);
    let targets = vec![vehicle(0.0, 0.0), vehicle(80.0, -40.0), Target { x: -60.0, y: 50.0, z: 20.0, dt: 30.0, area: 1.5 }];
    let mut sim = Sim::new(2);
    sim.noise = 0.0;
    sim.false_rate = 0.0;
    let st = stage("{}", None);
    let fixes = st.solve_slot(0, &sim.slot(&drones, &targets), &mut SpotTracker::default());
    assert_eq!(fixes.len(), 3, "{fixes:#?}");
    for f in &fixes {
        let (i, d) = nearest(f, &targets);
        assert!(d < 0.2, "horizontal error {d} m");
        assert!((f.height_m - targets[i].z).abs() < 0.5, "height {} vs {}", f.height_m, targets[i].z);
        assert!(f.residual_m < 0.2);
    }
}

// ─── Accuracy (acceptance) ────────────────────────────────────────────────────

/// Fixes over several slots, matched to the nearest target (within 8 m).
/// Returns (views, horizontal error, class) per matched fix, spurious fixes,
/// all fixes, and (slot, target) pairs detected.
fn accuracy_run(alt: f64, seed: u64, slots: usize, targets: &[Target]) -> (Vec<(usize, f64, TargetClass)>, usize, usize, usize) {
    let mut rng = StdRng::seed_from_u64(seed);
    let drones = swarm(700.0, 67.0, alt, &mut rng);
    let st = stage("{}", None);
    let mut sim = Sim::new(seed + 1);
    let (mut matched, mut spurious, mut total) = (Vec::new(), 0usize, 0usize);
    let mut seen = std::collections::HashSet::new();
    for s in 0..slots {
        let fixes = st.solve_slot(s as i64, &sim.slot(&drones, targets), &mut SpotTracker::default());
        total += fixes.len();
        for f in &fixes {
            let (i, d) = nearest(f, targets);
            if d <= 8.0 {
                matched.push((f.views, d, f.class));
                seen.insert((s, i));
            } else {
                spurious += 1;
            }
        }
    }
    (matched, spurious, total, seen.len())
}

/// A busy street scene: two people for every vehicle, ≈ 250 sources per km²
/// (a dense village), at least 6 m apart.
fn street_scene(seed: u64, n: usize) -> Vec<Target> {
    let mut rng = StdRng::seed_from_u64(seed);
    scatter(n, 350.0, 6.0, &mut rng, |x, y, i| if i % 3 == 0 { vehicle(x, y) } else { person(x, y) })
}

#[test]
fn accuracy_vs_views_meets_acceptance() {
    let (slots, n) = (4, 120);
    let targets = street_scene(9, n);
    let (matched, spurious, total, detected) = accuracy_run(150.0, 10, slots, &targets);
    let bin = |lo: usize, hi: usize| median(matched.iter().filter(|m| m.0 >= lo && m.0 <= hi).map(|m| m.1).collect());
    let five_plus: Vec<f64> = matched.iter().filter(|m| m.0 >= 5).map(|m| m.1).collect();
    let m5 = median(five_plus.clone());
    let views = median(matched.iter().filter(|m| m.2 == TargetClass::Person).map(|m| m.0 as f64).collect());
    println!(
        "150 m: fixes {total}, matched {}, spurious {spurious}, detected {detected}/{}; median person views {views}; \
         median error 2-4 views {:.2} m, 5-9 views {:.2} m, 10+ views {:.2} m, >=5 views {m5:.2} m (n={})",
        matched.len(), n * slots, bin(2, 4), bin(5, 9), bin(10, 99), five_plus.len()
    );
    assert!(five_plus.len() > 200, "enough fixes with >= 5 views to judge");
    assert!(m5 <= 2.0, "median horizontal error with >= 5 views is {m5:.2} m (acceptance: <= 2 m)");
    assert!(bin(10, 99) <= bin(5, 9) && bin(5, 9) <= bin(2, 4), "more views, smaller error");
    assert!((spurious as f64) <= 0.02 * total as f64, "spurious fixes {spurious} of {total}");
    assert!(detected as f64 >= 0.95 * (n * slots) as f64, "detected {detected} of {}", n * slots);
}

#[test]
fn accuracy_vs_range() {
    // Vehicles from 150 m and 300 m: higher platforms see each source from four
    // times as many places, each view with twice the error on the ground; people
    // fall below the detection threshold.
    let mut rng = StdRng::seed_from_u64(19);
    let mut targets = scatter(40, 300.0, 15.0, &mut rng, |x, y, _| vehicle(x, y));
    targets.push(person(-330.0, 330.0));
    let summary = |alt: f64| {
        let (matched, _, _, _) = accuracy_run(alt, 20, 2, &targets);
        let vehicles: Vec<&(usize, f64, TargetClass)> = matched.iter().filter(|m| m.2 == TargetClass::Vehicle).collect();
        let views = median(vehicles.iter().map(|m| m.0 as f64).collect());
        let err = median(vehicles.iter().filter(|m| m.0 >= 5).map(|m| m.1).collect());
        let people = matched.iter().filter(|m| m.2 == TargetClass::Person).count();
        println!("{alt} m: {} vehicle fixes, median views {views}, median error {err:.2} m; {people} person fixes", vehicles.len());
        (vehicles.len(), views, err, people)
    };
    let (n150, v150, e150, p150) = summary(150.0);
    let (n300, v300, e300, p300) = summary(300.0);
    assert!(n150 >= 78 && n300 >= 78, "every vehicle fixed in both slots");
    assert!(v300 > 2.0 * v150, "views per vehicle: {v300} at 300 m vs {v150} at 150 m");
    assert!(e150 <= 2.0 && e300 <= 2.0, "median error {e150:.2} m at 150 m, {e300:.2} m at 300 m");
    assert!(p150 >= 1 && p300 == 0, "a person is seen from 150 m, not from 300 m");
}

// ─── Clutter ──────────────────────────────────────────────────────────────────

#[test]
fn false_peaks_do_not_converge() {
    let mut rng = StdRng::seed_from_u64(30);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let mut sim = Sim::new(31);
    sim.false_rate = 0.0;
    // Twenty times the contract's false-peak rate: two per reading, no targets.
    let mut buf = SlotBuffer::default();
    for (i, pose) in drones.iter().enumerate() {
        let reading = sim.report(i as u64, pose);
        let peaks = vec![sim.false_peak(), sim.false_peak()];
        buf.push(reading, peaks);
    }
    let rays = 2 * drones.len();
    let confirmed = stage("min_views: 3", None).solve_slot(0, &buf, &mut SpotTracker::default());
    let pairs = stage("{}", None).solve_slot(0, &buf, &mut SpotTracker::default());
    println!("{rays} false rays: {} fixes at min_views 3, {} at min_views 2", confirmed.len(), pairs.len());
    assert!(confirmed.len() <= 3, "{} confirmed fixes from noise", confirmed.len());
    assert!(confirmed.iter().all(|f| f.views < 5));
    assert!(pairs.iter().all(|f| f.views < 4), "chance crossings stay at two or three views");

    // One platform reporting the same clutter in every reading never makes a fix.
    let mut buf = SlotBuffer::default();
    for k in 0..5 {
        let mut reading = sim.report(7, &drones[0]);
        reading.drone = 7;
        let peaks: Vec<Peak> = (0..8).map(|j| Peak { az_deg: 45.0 * j as f64, off_nadir_deg: 10.0 + k as f64 * 0.01, intensity_c: 0.5, width_px: 1.0 }).collect();
        buf.push(reading, peaks);
    }
    assert!(stage("{}", None).solve_slot(0, &buf, &mut SpotTracker::default()).is_empty());
}

#[test]
fn merged_blobs() {
    let mut rng = StdRng::seed_from_u64(40);
    let drones = swarm(400.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", None);
    let mut sim = Sim::new(41);
    sim.false_rate = 0.0;

    // Two people side by side (1.2 m) are one blob from everywhere: one fix
    // between them carrying both people's heat.
    let pair = [person(0.0, 0.0), person(1.2, 0.0)];
    let single = st.solve_slot(0, &sim.slot(&drones, &pair[..1]), &mut SpotTracker::default());
    let both = st.solve_slot(0, &sim.slot(&drones, &pair), &mut SpotTracker::default());
    assert_eq!(both.len(), 1, "{both:#?}");
    let (x, y) = fix_xy(&both[0]);
    assert!((x - 0.6).hypot(y) < 2.0, "fix at ({x:.1}, {y:.1})");
    let ratio = both[0].heat_power / single[0].heat_power;
    assert!((1.4..2.8).contains(&ratio), "merged heat power ratio {ratio:.2}");
    assert_eq!(both[0].class, TargetClass::Person);

    // Eight metres apart: separate only for the one or two platforms nearly
    // overhead (> 1 px), one blob for every other view. The pair yields one or
    // two fixes, never further than half the gap from a person, carrying
    // both people's heat between them.
    let pair = [person(0.0, 0.0), person(8.0, 0.0)];
    for s in 0..3 {
        let fixes = st.solve_slot(s, &sim.slot(&drones, &pair), &mut SpotTracker::default());
        assert!((1..=2).contains(&fixes.len()), "{fixes:#?}");
        for f in &fixes {
            let (_, d) = nearest(f, &pair);
            assert!(d <= 5.0, "fix {d:.1} m from the nearest person");
        }
        let ratio = fixes.iter().map(|f| f.heat_power).sum::<f64>() / single[0].heat_power;
        assert!((1.4..3.0).contains(&ratio), "heat power ratio {ratio:.2}");
    }

    // Twenty metres apart: separate in every view, two fixes on the people.
    let pair = [person(0.0, 0.0), person(20.0, 0.0)];
    for s in 0..3 {
        let fixes = st.solve_slot(s, &sim.slot(&drones, &pair), &mut SpotTracker::default());
        assert_eq!(fixes.len(), 2, "{fixes:#?}");
        let mut hit = [false; 2];
        for f in &fixes {
            let (i, d) = nearest(f, &pair);
            assert!(d <= 2.5, "fix {d:.1} m from the nearest person");
            hit[i] = true;
        }
        assert_eq!(hit, [true, true]);
    }
}

#[test]
fn rooftop_height_is_estimated() {
    let mut rng = StdRng::seed_from_u64(50);
    let drones = swarm(400.0, 67.0, 150.0, &mut rng);
    let vent = Target { x: 30.0, y: -20.0, z: 25.0, dt: 30.0, area: 1.5 };
    let street = person(-70.0, 60.0);
    let st = stage("{}", None);
    let mut sim = Sim::new(51);
    let mut heights = Vec::new();
    for s in 0..4 {
        let fixes = st.solve_slot(s, &sim.slot(&drones, &[vent, street]), &mut SpotTracker::default());
        let roof = fixes.iter().find(|f| nearest(f, &[vent]).1 < 3.0).expect("vent fixed");
        assert!((roof.height_m - 25.0).abs() < 3.0, "vent height {:.1} ± {:.1}", roof.height_m, roof.height_sigma_m);
        assert!(nearest(roof, &[vent]).1 < 2.0);
        assert_eq!(roof.class, TargetClass::Rooftop);
        heights.push(roof.height_m);
        // People are only detected from near overhead, so their height is
        // loosely determined — but consistent with its σ, and never a roof.
        let p = fixes.iter().find(|f| nearest(f, &[street]).1 < 3.0).expect("person fixed");
        assert!((p.height_m - 1.2).abs() <= 3.0 * p.height_sigma_m + 0.5, "street-level height {:.1} ± {:.1}", p.height_m, p.height_sigma_m);
        assert_eq!(p.class, TargetClass::Person);
    }
    println!("vent heights {heights:.1?}");
}

// ─── Classes and anomalies ────────────────────────────────────────────────────

#[test]
fn classes_are_assigned() {
    let mut rng = StdRng::seed_from_u64(60);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let zones = test_zones(HAWKEYE_RULES);
    let st = stage("{}", Some(zones));
    let targets = [
        (person(0.0, 0.0), TargetClass::Person),
        (Target { dt: -10.0, ..person(40.0, 0.0) }, TargetClass::Person),
        (vehicle(-40.0, 0.0), TargetClass::Vehicle),
        (Target { x: 0.0, y: 60.0, z: 0.5, dt: 300.0, area: 2.0 }, TargetClass::Fire),
        (Target { x: 60.0, y: 60.0, z: 18.0, dt: 20.0, area: 1.5 }, TargetClass::Rooftop),
        (Target { x: 0.0, y: 190.0, z: 3.0, dt: 15.0, area: 60.0 }, TargetClass::Train),
        (Target { x: 40.0, y: 190.0, z: 3.0, dt: 50.0, area: 60.0 }, TargetClass::Train),
        // The same train car outside the rail corridor: a big hot ground source.
        (Target { x: -60.0, y: -80.0, z: 3.0, dt: 15.0, area: 60.0 }, TargetClass::Fire),
        // Large and cold: fits no class.
        (Target { x: 60.0, y: -80.0, z: 1.0, dt: -40.0, area: 20.0 }, TargetClass::Unknown),
    ];
    let world: Vec<Target> = targets.iter().map(|t| t.0).collect();
    let mut sim = Sim::new(61);
    sim.false_rate = 0.0;
    // A fire must stay put for 5 s (`min_dwell_s`); until then a hot ground
    // source reads as vehicles (several merged into one fix).
    let mut spots = SpotTracker::default();
    for s in 0..8 {
        let fixes = st.solve_slot(s, &sim.slot(&drones, &world), &mut spots);
        for (t, class) in &targets {
            let f = fixes.iter().find(|f| nearest(f, &[*t]).1 < 4.0)
                .unwrap_or_else(|| panic!("no fix for {t:?}"));
            let class = if *class == TargetClass::Fire && s < 5 { TargetClass::Vehicle } else { *class };
            assert_eq!(f.class, class, "slot {s}: {t:?} → {f:#?}");
            let expect_sign = t.dt.signum();
            assert_eq!(f.delta_t_c.signum(), expect_sign);
        }
    }
    // delta_t_c is heat power over the class area: a person reads near its ΔT.
    let fixes = st.solve_slot(9, &sim.slot(&drones, &world[..1]), &mut SpotTracker::default());
    assert!((6.0..20.0).contains(&fixes[0].delta_t_c), "person ΔT {:.1}", fixes[0].delta_t_c);
}

/// A stream of vehicles fixed at the same place a second or two apart is not a
/// stationary source: dwell counts only a steady presence.
/// A crowd denser than a pixel's footprint merges into blobs of several people
/// (classed vehicle or unknown by their heat): it still counts as a crowd. A queue
/// of cars, as close together, does not.
#[test]
fn dense_crowd_counts_merged_blobs() {
    let mut rng = StdRng::seed_from_u64(110);
    let drones = swarm(400.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", None);
    // 30 people within 20 m, ≈ 6 m apart (the simulator's beach crowd).
    let crowd: Vec<Target> = (0..30)
        .map(|k| {
            let a = k as f64 * 2.399_963; // golden angle
            let r = 20.0 * ((k as f64 + 0.5) / 30.0).sqrt();
            Target { dt: 16.0, ..person(r * a.cos(), r * a.sin()) }
        })
        .collect();
    let cars: Vec<Target> = (0..8).map(|k| Target { dt: 60.0, ..vehicle(-150.0 + 6.0 * k as f64, 0.0) }).collect();
    let mut sim = Sim::new(111);
    sim.night = true;
    sim.false_rate = 0.0;
    let mut spots = SpotTracker::default();
    let world: Vec<Target> = crowd.iter().chain(&cars).copied().collect();
    let fixes = st.solve_slot(0, &sim.slot(&drones, &world), &mut spots);
    let near = |f: &Fix, pts: &[Target]| nearest(f, pts).1 < 8.0;
    let crowd_fixes: Vec<&Fix> = fixes.iter().filter(|f| near(f, &crowd)).collect();
    let flagged = crowd_fixes.iter().filter(|f| f.reasons.iter().any(|r| r == "crowd")).count();
    let person_fixes = crowd_fixes.iter().filter(|f| f.class == TargetClass::Person).count();
    println!("dense crowd: {} fixes ({person_fixes} person), {flagged} flagged", crowd_fixes.len());
    assert!(crowd_fixes.len() < 30, "a dense crowd merges ({} fixes)", crowd_fixes.len());
    assert!(flagged * 2 >= crowd_fixes.len(), "{flagged} of {} crowd fixes flagged", crowd_fixes.len());
    let car_crowd = fixes.iter().filter(|f| near(f, &cars) && f.reasons.iter().any(|r| r == "crowd")).count();
    assert_eq!(car_crowd, 0, "cars are not a crowd");

    // Two warm parked cars have a crowd's heat power between them, not a crowd's
    // number of fixes.
    let parked = [Target { dt: 35.0, ..vehicle(150.0, 0.0) }, Target { dt: 35.0, ..vehicle(150.0, 5.0) }];
    let fixes = st.solve_slot(1, &sim.slot(&drones, &parked), &mut spots);
    assert!(fixes.iter().all(|f| !f.reasons.iter().any(|r| r == "crowd")), "parked cars are not a crowd");
}

#[test]
fn passing_traffic_does_not_dwell() {
    let mut rng = StdRng::seed_from_u64(75);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", None);
    let mut sim = Sim::new(76);
    sim.false_rate = 0.0;
    let (steady, stream) = (vehicle(-60.0, 0.0), vehicle(60.0, 0.0));
    let mut spots = SpotTracker::default();
    let (mut steady_dwell, mut stream_dwell) = (0.0f64, 0.0f64);
    for s in 0..30 {
        // The stream's spot is occupied every other second.
        let world: Vec<Target> = if s % 2 == 0 { vec![steady, stream] } else { vec![steady] };
        for f in st.solve_slot(s, &sim.slot(&drones, &world), &mut spots) {
            if nearest(&f, &[steady]).1 < 4.0 {
                steady_dwell = steady_dwell.max(f.dwell_s);
            } else if nearest(&f, &[stream]).1 < 4.0 {
                stream_dwell = stream_dwell.max(f.dwell_s);
            }
        }
    }
    assert!(steady_dwell >= 25.0, "steady source dwelt {steady_dwell} s");
    assert!(stream_dwell < 5.0, "passing traffic dwelt {stream_dwell} s");
}

#[test]
fn zone_rules_flag_the_right_fixes() {
    let mut rng = StdRng::seed_from_u64(70);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", Some(test_zones(HAWKEYE_RULES)));
    let rail_walker = person(-100.0, 190.0);
    let train = Target { x: 100.0, y: 190.0, z: 3.0, dt: 50.0, area: 60.0 };
    let swimmer = Target { dt: 15.0, ..person(-300.0, 0.0) };
    let boat = vehicle(-300.0, 100.0);
    let walker = person(0.0, 0.0);
    let world = [rail_walker, train, swimmer, boat, walker];
    for night in [true, false] {
        let mut sim = Sim::new(71);
        sim.night = night;
        sim.false_rate = 0.0;
        let fixes = st.solve_slot(0, &sim.slot(&drones, &world), &mut SpotTracker::default());
        let at = |t: &Target| fixes.iter().find(|f| nearest(f, &[*t]).1 < 4.0).unwrap_or_else(|| panic!("no fix for {t:?}"));
        let f = at(&rail_walker);
        assert_eq!(f.reasons, vec!["zone:rail_corridor"], "night={night}");
        assert!((f.anomaly - 0.8).abs() < 1e-9);
        assert!(at(&train).reasons.is_empty(), "trains belong on the rail line");
        assert_eq!(at(&swimmer).reasons.is_empty(), !night, "swimmer at night only: {:?}", at(&swimmer).reasons);
        assert!(at(&boat).reasons.is_empty(), "the ocean zone flags people only");
        assert!(at(&walker).reasons.is_empty() && at(&walker).anomaly == 0.0);
    }
}

#[test]
fn stationary_rule_needs_dwell() {
    let mut rng = StdRng::seed_from_u64(80);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", Some(test_zones(HAWKEYE_RULES)));
    let mut sim = Sim::new(81);
    sim.false_rate = 0.0;
    let mut spots = SpotTracker::default();
    let stopped = vehicle(200.0, -50.0);
    let mut first_flag = None;
    for s in 0..26i64 {
        // A vehicle driving up the highway strip at 20 m/s, and one stopped on it.
        let moving = vehicle(200.0, -390.0 + 20.0 * s as f64);
        let fixes = st.solve_slot(1000 + s, &sim.slot(&drones, &[stopped, moving]), &mut spots);
        let f = fixes.iter().find(|f| nearest(f, &[stopped]).1 < 4.0).expect("stopped vehicle fixed");
        if f.reasons.iter().any(|r| r == "stationary:i5_corridor") && first_flag.is_none() {
            first_flag = Some(s);
            assert!(f.dwell_s >= 20.0);
        }
        if let Some(m) = fixes.iter().find(|f| nearest(f, &[moving]).1 < 4.0) {
            assert!(m.reasons.is_empty(), "moving traffic is not stationary: {:?} at slot {s}", m.reasons);
        }
    }
    assert_eq!(first_flag, Some(20), "flagged once it has stayed put for 20 s");
}

#[test]
fn growing_fire_is_flagged_and_steady_heat_is_a_hot_spot() {
    let mut rng = StdRng::seed_from_u64(90);
    let drones = swarm(400.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", None);
    let mut sim = Sim::new(91);
    sim.false_rate = 0.0;
    let mut spots = SpotTracker::default();
    let mut reasons_at = Vec::new();
    for s in 0..20i64 {
        let growing = Target { x: 0.0, y: 0.0, z: 0.5, dt: 300.0, area: 1.0 + 0.15 * s as f64 };
        let steady = Target { x: 120.0, y: 0.0, z: 0.5, dt: 300.0, area: 2.0 };
        let fixes = st.solve_slot(s, &sim.slot(&drones, &[growing, steady]), &mut spots);
        let g = fixes.iter().find(|f| nearest(f, &[growing]).1 < 4.0).expect("fire fixed");
        let h = fixes.iter().find(|f| nearest(f, &[steady]).1 < 4.0).expect("hot spot fixed");
        reasons_at.push((s, g.reasons.clone(), h.reasons.clone()));
        if s < 5 {
            assert!(g.reasons.is_empty() && h.reasons.is_empty(), "too young at slot {s}");
        }
    }
    let last = reasons_at.last().unwrap();
    assert_eq!(last.1, vec!["fire"], "{reasons_at:?}");
    assert_eq!(last.2, vec!["hot_spot"], "{reasons_at:?}");
    assert!(spots.len() <= 4);
}

#[test]
fn crowd_at_night() {
    let mut rng = StdRng::seed_from_u64(100);
    let drones = swarm(400.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", None);
    // A hexagonal patch of people 10 m apart (more than a pixel from overhead).
    let mut crowd = Vec::new();
    for i in -3i32..=3 {
        for j in -3i32..=3 {
            let (x, y) = (10.0 * (i as f64 + 0.5 * j as f64), 10.0 * 0.866 * j as f64);
            if x.hypot(y) <= 26.0 {
                crowd.push(person(x, y));
            }
        }
    }
    let few: Vec<Target> = crowd.iter().take(6).copied().collect();
    for (night, world, expect) in [(true, &crowd, true), (false, &crowd, false), (true, &few, false)] {
        let mut sim = Sim::new(101);
        sim.night = night;
        sim.false_rate = 0.0;
        let fixes = st.solve_slot(0, &sim.slot(&drones, world), &mut SpotTracker::default());
        let people = fixes.iter().filter(|f| f.class == TargetClass::Person).count();
        let flagged = fixes.iter().filter(|f| f.reasons.iter().any(|r| r == "crowd")).count();
        println!("crowd of {}: {people} person fixes, {flagged} flagged (night={night})", world.len());
        assert_eq!(flagged > 0, expect, "night={night}, {} people", world.len());
        if expect {
            assert!(people >= 12 && flagged >= 12);
        }
    }
}

#[test]
fn unclassified_and_noisy_or_scoring() {
    let mut rng = StdRng::seed_from_u64(110);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", Some(test_zones(HAWKEYE_RULES)));
    // Large and cold, inside the rail corridor: unclassified and in the zone.
    let odd = Target { x: 0.0, y: 190.0, z: 1.0, dt: -40.0, area: 20.0 };
    let mut sim = Sim::new(111);
    sim.false_rate = 0.0;
    let fixes = st.solve_slot(0, &sim.slot(&drones, &[odd]), &mut SpotTracker::default());
    assert_eq!(fixes.len(), 1);
    assert_eq!(fixes[0].class, TargetClass::Unknown);
    assert_eq!(fixes[0].reasons, vec!["zone:rail_corridor", "unclassified"]);
    assert!((fixes[0].anomaly - (1.0 - 0.2 * 0.5)).abs() < 1e-9, "noisy-OR of 0.8 and 0.5");
}

// ─── Arrow, slots and lateness ────────────────────────────────────────────────

/// Readings as the Avro decoder delivers them: doubles, floats and List<Float32>.
fn readings_batch(buf_rows: &[(Reading, Vec<Peak>)], event_ts: i64) -> RecordBatch {
    let n = buf_rows.len();
    let f32s = |get: &dyn Fn(&Reading) -> f64| -> ArrayRef {
        Arc::new(Float32Array::from(buf_rows.iter().map(|(r, _)| get(r) as f32).collect::<Vec<_>>()))
    };
    let list = |get: &dyn Fn(&Peak) -> f64| -> ArrayRef {
        let mut b = ListBuilder::new(Float32Builder::new());
        for (_, peaks) in buf_rows {
            for p in peaks {
                b.values().append_value(get(p) as f32);
            }
            b.append(true);
        }
        Arc::new(b.finish())
    };
    let list_field = |name: &str| Field::new(name, DataType::List(Arc::new(Field::new("item", DataType::Float32, true))), true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("drone_id", DataType::Utf8, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("alt_m", DataType::Float32, false),
        Field::new("heading_deg", DataType::Float32, false),
        Field::new("pitch_deg", DataType::Float32, false),
        Field::new("roll_deg", DataType::Float32, false),
        Field::new("scenario_hour", DataType::Float32, false),
        Field::new("sun_elev_deg", DataType::Float32, false),
        list_field("peak_az_deg"),
        list_field("peak_off_nadir_deg"),
        list_field("peak_intensity_c"),
        list_field("peak_width_px"),
    ]));
    RecordBatch::try_new(schema, vec![
        Arc::new(StringArray::from(buf_rows.iter().map(|(r, _)| format!("hk-{:05}", r.drone)).collect::<Vec<_>>())),
        Arc::new(Int64Array::from(vec![event_ts; n])),
        Arc::new(Float64Array::from(buf_rows.iter().map(|(r, _)| r.lat).collect::<Vec<_>>())),
        Arc::new(Float64Array::from(buf_rows.iter().map(|(r, _)| r.lon).collect::<Vec<_>>())),
        f32s(&|r| r.alt_m),
        f32s(&|r| r.heading_deg),
        f32s(&|r| r.pitch_deg),
        f32s(&|r| r.roll_deg),
        f32s(&|_| 21.5),
        f32s(&|r| r.sun_elev_deg),
        list(&|p| p.az_deg),
        list(&|p| p.off_nadir_deg),
        list(&|p| p.intensity_c),
        list(&|p| p.width_px),
    ]).unwrap()
}

/// One slot's readings of a small scene, as (reading, peaks) rows.
fn scene_rows(seed: u64, targets: &[Target]) -> Vec<(Reading, Vec<Peak>)> {
    let mut rng = StdRng::seed_from_u64(seed);
    let drones = swarm(300.0, 67.0, 150.0, &mut rng);
    let mut sim = Sim::new(seed + 1);
    sim.false_rate = 0.0;
    drones.iter().enumerate().map(|(i, p)| sim.observe(i as u64, p, targets)).collect()
}

fn scene() -> Vec<Target> {
    vec![vehicle(0.0, 0.0), person(50.0, 30.0), vehicle(-60.0, -40.0)]
}

async fn run(st: &ThermalTriangulateStage, ctx: &StageContext, batch: RecordBatch) -> Vec<StageBatch> {
    st.process(StageBatch::new(batch, 0), ctx).await.unwrap()
}

#[tokio::test]
async fn slots_close_after_lateness_and_late_rows_are_dropped() {
    let st = stage("outputs: [fixes]", None);
    let ctx = StageContext::test_default();
    let rows = scene_rows(120, &scene());
    let (first, second) = rows.split_at(rows.len() / 2);

    assert!(run(&st, &ctx, readings_batch(&rows, 100)).await.is_empty());
    // Half of slot 101 arrives on time, half after slot 100 has closed.
    assert!(run(&st, &ctx, readings_batch(first, 101)).await.is_empty());
    assert!(run(&st, &ctx, readings_batch(&rows, 102)).await.is_empty());
    let out = run(&st, &ctx, readings_batch(&rows, 103)).await;
    assert_eq!(out.len(), 1, "slot 100 closes once event time reaches 100 + 1 s + 2 s lateness");
    assert_eq!((out[0].epoch, out[0].table_name.as_deref()), (100, None));
    let ts = out[0].batch.column_by_name("event_ts").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(ts.iter().all(|t| t == Some(100)));
    assert_eq!(out[0].num_rows(), 3, "three targets");

    // Slot 100 is closed: its late rows are dropped and counted.
    assert!(run(&st, &ctx, readings_batch(&rows, 100)).await.is_empty());
    let late = ctx.metrics.warnings_total.with_label_values(&["thermal_triangulate_late"]).get();
    assert_eq!(late, rows.len() as u64);

    // Slot 101 is still open: the rest of its readings join it.
    assert!(run(&st, &ctx, readings_batch(second, 101)).await.is_empty());
    let out = run(&st, &ctx, readings_batch(&rows, 104)).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].epoch, 101);
    let views = out[0].batch.column_by_name("views").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
    let vehicle_views = views.iter().flatten().max().unwrap();
    // Same readings solved as one slot: the late half counted.
    let mut whole = SlotBuffer::default();
    for (r, p) in &rows {
        whole.push(r.clone(), p.clone());
    }
    let reference = stage("{}", None).solve_slot(101, &whole, &mut SpotTracker::default());
    assert_eq!(vehicle_views as usize, reference.iter().map(|f| f.views).max().unwrap());
}

#[tokio::test]
async fn max_open_slots_closes_old_slots_early() {
    let st = stage("{ outputs: [fixes], max_open_slots: 2, lateness: 30s }", None);
    let ctx = StageContext::test_default();
    let rows = scene_rows(130, &scene());
    assert!(run(&st, &ctx, readings_batch(&rows, 200)).await.is_empty());
    assert!(run(&st, &ctx, readings_batch(&rows, 205)).await.is_empty());
    let out = run(&st, &ctx, readings_batch(&rows, 210)).await;
    assert_eq!(out.iter().map(|b| b.epoch).collect::<Vec<_>>(), vec![200]);
}

#[tokio::test]
async fn arrow_output_shapes() {
    let ctx = StageContext::test_default();
    let rows = scene_rows(140, &scene());
    let both = stage("outputs: [cells, fixes]", None);
    run(&both, &ctx, readings_batch(&rows, 500)).await;
    let out = run(&both, &ctx, readings_batch(&rows, 503)).await;
    let names: Vec<Option<&str>> = out.iter().map(|b| b.table_name.as_deref()).collect();
    assert_eq!(names, vec![Some("cells"), Some("fixes")]);
    let (cells, fixes) = (&out[0].batch, &out[1].batch);
    assert_eq!(cells.schema(), cells_schema());
    assert_eq!(fixes.schema(), fixes_schema());
    assert_eq!(fixes.num_rows(), 3);

    // Cells: unique level-12 cells, one per target here, typed for window_assign + H3F.
    let ids = cells.column_by_name("h3_cell_id").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
    let mut unique: Vec<u64> = ids.values().to_vec();
    unique.dedup();
    assert_eq!(unique.len(), ids.len(), "one row per cell, sorted");
    for id in ids.values() {
        assert_eq!(h3o::CellIndex::try_from(*id).unwrap().resolution(), h3o::Resolution::Twelve);
    }
    let fix_cells = fixes.column_by_name("h3_cell_id").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
    assert!(fix_cells.values().iter().all(|c| ids.values().contains(c)));
    let class = cells.column_by_name("class").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    assert!(class.iter().flatten().all(|c| ["person", "vehicle"].contains(&c)));
    let lat = fixes.column_by_name("lat").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
    assert!(lat.values().iter().all(|l| (l - LAT0).abs() < 0.01));

    // Single output: unnamed (the pipeline's default table).
    let cells_only = stage("{}", None);
    run(&cells_only, &ctx, readings_batch(&rows, 500)).await;
    let out = run(&cells_only, &ctx, readings_batch(&rows, 503)).await;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].table_name, None);
    assert_eq!(out[0].batch.schema(), cells_schema());
}

#[tokio::test]
async fn input_variants_and_errors() {
    let ctx = StageContext::test_default();
    let rows = scene_rows(150, &scene());
    let t0 = 1_791_000_000i64;
    let batch = readings_batch(&rows, t0);

    // Millisecond event times and a missing optional width column are accepted.
    let ms: ArrayRef = Arc::new(Int64Array::from(vec![t0 * 1000 + 250; batch.num_rows()]));
    let idx = batch.schema().index_of("event_ts").unwrap();
    let mut cols = batch.columns().to_vec();
    cols[idx] = ms;
    let width = batch.schema().index_of("peak_width_px").unwrap();
    cols.remove(width);
    let mut fields: Vec<Field> = batch.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.remove(width);
    let variant = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap();
    let st = stage("outputs: [fixes]", None);
    run(&st, &ctx, variant).await;
    let out = run(&st, &ctx, readings_batch(&rows, t0 + 3)).await;
    assert_eq!(out[0].epoch, t0);
    assert_eq!(out[0].num_rows(), 3);

    // A missing required column is an error (the executor's on_error policy applies).
    let no_lat = batch.project(&(0..batch.num_columns()).filter(|&i| batch.schema().field(i).name() != "lat").collect::<Vec<_>>()).unwrap();
    let err = st.process(StageBatch::new(no_lat, 0), &ctx).await.unwrap_err().to_string();
    assert!(err.contains("'lat' not found"), "{err}");
}

#[test]
fn config_parses_as_a_pipeline_stage() {
    let yaml = r#"
type: thermal_triangulate
slot: 1s
lateness: 2s
sensor: { fov_deg: [90, 67.5], pixels: [32, 24] }
terrain_height_m: 0
min_views: 3
gate_m: 6
h3_resolution: 12
classes:
  train: { zone: rail_corridor }
  person: { max_power: 30 }
zones:
  path: /etc/flexstream/zones.geojson
  rules:
    rail_corridor: { exempt: [train, rooftop] }
outputs: [cells, fixes]
"#;
    let sc: StageConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(sc.type_name(), "thermal_triangulate");
    let StageConfig::ThermalTriangulate { config } = sc else { panic!("wrong variant") };
    assert_eq!((config.min_views, config.h3_resolution, config.outputs.len()), (3, 12, 2));
    assert_eq!(config.classes.person.max_power, Some(30.0));
    // A bare path works too; defaults fill the rest.
    let sc: StageConfig = serde_yaml::from_str("type: thermal_triangulate\nzones: /z.geojson\n").unwrap();
    let StageConfig::ThermalTriangulate { config } = sc else { panic!("wrong variant") };
    assert_eq!((config.slot.as_str(), config.min_views, config.gate_m), ("1s", 2, 6.0));
    // The stage loads the zones file at build time and fails fast without it.
    let err = ThermalTriangulateStage::new(&config).err().expect("missing zones file").to_string();
    assert!(err.contains("/z.geojson"), "{err}");
    // Bad values are rejected at build time.
    for bad in ["min_views: 1", "h3_resolution: 16", "outputs: []", "classes: { person: { contrast: warm } }"] {
        let cfg: ThermalTriangulateConfig = serde_yaml::from_str(bad).unwrap();
        assert!(ThermalTriangulateStage::with_zones(&cfg, None).is_err(), "{bad}");
    }
}

#[test]
fn zones_parse_geojson_properties_and_rules() {
    let fc = format!(
        r#"{{"type":"FeatureCollection","features":[{},{}]}}"#,
        zone_feature("lagoon", r#","label":"A lagoon","active":"night","classes":["person"]"#, 0.0, 0.0, 100.0, 100.0),
        // MultiPolygon with a hole: the hole is outside the zone.
        {
            let ring = |x0: f64, y0: f64, x1: f64, y1: f64| {
                let (a, b) = (to_latlon(x0, y0), to_latlon(x1, y1));
                format!("[[{},{}],[{},{}],[{},{}],[{},{}],[{},{}]]", a.1, a.0, b.1, a.0, b.1, b.0, a.1, b.0, a.1, a.0)
            };
            format!(
                r#"{{"type":"Feature","properties":{{"name":"yard"}},"geometry":{{"type":"MultiPolygon","coordinates":[[{},{}],[{}]]}}}}"#,
                ring(200.0, 0.0, 300.0, 100.0), ring(240.0, 40.0, 260.0, 60.0), ring(400.0, 0.0, 420.0, 20.0)
            )
        }
    );
    let rules: HashMap<String, _> = serde_yaml::from_str("yard: { active: day }").unwrap();
    let z = ZoneIndex::from_geojson(&fc, &rules).unwrap();
    assert_eq!(z.len(), 2);
    assert!(ZoneIndex::from_geojson(r#"{"type":"FeatureCollection","features":[{"type":"Feature","properties":{},"geometry":null}]}"#, &HashMap::new()).is_err());
    assert!(ZoneIndex::from_geojson("[]", &HashMap::new()).is_err());

    // Behaviour through the stage: a person in the lagoon at night; a vehicle in
    // the yard by day but not in its hole, nor by night.
    let mut rng = StdRng::seed_from_u64(160);
    let drones = swarm(500.0, 67.0, 150.0, &mut rng);
    let st = stage("{}", Some(z));
    let world = [person(50.0, 50.0), vehicle(220.0, 20.0), vehicle(250.0, 50.0), vehicle(410.0, 10.0)];
    for night in [true, false] {
        let mut sim = Sim::new(161);
        sim.night = night;
        sim.false_rate = 0.0;
        let fixes = st.solve_slot(0, &sim.slot(&drones, &world), &mut SpotTracker::default());
        let reasons = |t: &Target| fixes.iter().find(|f| nearest(f, &[*t]).1 < 4.0).expect("fixed").reasons.clone();
        assert_eq!(reasons(&world[0]).is_empty(), !night);
        assert_eq!(reasons(&world[1]).is_empty(), night);
        assert!(reasons(&world[2]).is_empty(), "inside the hole");
        assert_eq!(reasons(&world[3]).is_empty(), night, "second polygon of the MultiPolygon");
    }
}

/// The cells output as the H3F heat pipeline consumes it: `window_assign`
/// (tumbling 1 s, group by `h3_cell_id`) keeps one row per cell — the group
/// key comes out as its decimal string — and the H3F writer's key coercion
/// turns it back into the UInt64 cell id.
#[tokio::test]
async fn cells_feed_window_assign_and_h3f() {
    use flexstream::config::pipeline::AggregationSpec;
    use flexstream::engine::aggregator::AggPlan;
    use flexstream::engine::window::{SharedWindowStore, WindowAssigner};

    let ctx = StageContext::test_default();
    let rows = scene_rows(170, &scene());
    let st = stage("{}", None);
    run(&st, &ctx, readings_batch(&rows, 900)).await;
    let cells = run(&st, &ctx, readings_batch(&rows, 903)).await.remove(0).batch;

    let agg = |column: &str, function: &str| AggregationSpec {
        column: column.into(), function: function.into(), expr: None, output: None, weight_column: None,
    };
    let specs = vec![
        agg("delta_t_c", "last"), agg("heat_power", "sum"), agg("signatures", "sum"), agg("views", "max"),
        agg("class", "last"), agg("class_id", "last"), agg("anomaly", "max"), agg("anomaly_reason", "last"),
    ];
    let plan = AggPlan::from_config(&["h3_cell_id".to_string()], &specs);
    let schema = cells.schema();
    let idx = |c: &str| schema.index_of(c).unwrap();
    let store = SharedWindowStore::new(2, 4, specs.len(), 300);
    let aggs: Vec<usize> = specs.iter().map(|s| idx(&s.column)).collect();
    plan.accumulate_batch_shared(&cells, &[idx("h3_cell_id")], &aggs, Some(idx("event_ts")), &WindowAssigner::tumbling(1), &store, 0);
    store.advance_watermark_for_partition(0, 10_000);
    let closed = store.flush_closed();
    assert_eq!(closed.len(), 1);
    assert_eq!((closed[0].0.start, closed[0].0.end), (900, 901));
    let out = plan.flush_shared_to_batch(&closed[0].1, closed[0].0.start, closed[0].0.end).unwrap();
    assert_eq!(out.num_rows(), cells.num_rows(), "one row per cell");

    let declared = vec![flex_format::encode::ColumnTypeSpec { name: "h3_cell_id".into(), col_type: "uint64".into(), source: None }];
    let stored = flex_format::coerce::coerce_batch_to_schema(&out, &declared).unwrap();
    let mut got: Vec<(u64, String)> = {
        let ids = stored.column_by_name("h3_cell_id").unwrap().as_any().downcast_ref::<UInt64Array>().expect("UInt64 key");
        let class = stored.column_by_name("class").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        (0..stored.num_rows()).map(|i| (ids.value(i), class.value(i).to_string())).collect()
    };
    got.sort();
    let want: Vec<(u64, String)> = {
        let ids = cells.column_by_name("h3_cell_id").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        let class = cells.column_by_name("class").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        (0..cells.num_rows()).map(|i| (ids.value(i), class.value(i).to_string())).collect()
    };
    assert_eq!(got, want);
}
