//! The HawkEye swarm: survey lanes parallel to the coast across the whole strip,
//! flown as a continuous conveyor.
//!
//! The strip's long axis comes from the area polygon (principal axis). Lanes run
//! along it `spacing` apart; each pair of neighbouring lanes is one racetrack loop
//! (out along one lane, a half-circle turn at the strip's end into the next lane,
//! back along it, and round again), as long as the strip is at that point. Drones
//! are spread evenly round every loop the same distance apart, so the formation is
//! a moving lattice with no gaps: every patch of ground is overflown every few
//! seconds, from several directions. Spacing follows from the drone count
//! (≈ 70 m for 10,000 over ≈ 50 km²), and neighbouring loops are staggered by half
//! a spacing.
//!
//! A drone's pose is a pure function of time. Its sensor is off while it banks
//! through a turn. Around that it reports a navigation solution with GNSS and
//! attitude noise, drains and swaps batteries, has the occasional sensor fault, and
//! loses link quality inside a scripted interference area.

use std::f64::consts::PI;

use super::clock::{in_window, Moment};
use super::scenario::P2;
use super::{hash01, hash_u64};

pub const SPEED_MS: f64 = 36.0; // 80 mph
pub const ALTITUDE_M: f64 = 150.0;
const G: f64 = 9.81;
/// Flight time per battery; the slot's drone is swapped at ≈ 20 %.
const BATTERY_S: f64 = 2700.0;
/// The scripted interference area: around the power station on Agua Hedionda
/// Lagoon, late evening (scenario hours).
const INTERFERENCE_LATLON: (f64, f64) = (33.1385, -117.3375);
const INTERFERENCE_RADIUS_M: f64 = 450.0;
pub const INTERFERENCE_HOURS: (f64, f64) = (22.0, 23.5);

/// What a drone is doing.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Status {
    Survey,
    Turn,
    SensorFault,
    LinkDegraded,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Survey => "survey",
            Status::Turn => "turn",
            Status::SensorFault => "sensor_fault",
            Status::LinkDegraded => "link_degraded",
        }
    }
}

/// One racetrack: lanes `v_a` (flown +u) and `v_b = v_a + spacing` (flown −u),
/// joined by half-circles at `u_min` and `u_max`.
struct Track {
    lane: u32,
    u_min: f64,
    u_max: f64,
    v_a: f64,
    len: f64,
    phase: f64,
    first_drone: usize,
    drones: usize,
}

pub struct Swarm {
    /// Local frame: x east, y north. Strip frame: u along the axis, v across.
    axis: P2,
    spacing: f64,
    tracks: Vec<Track>,
    /// drone → track index
    track_of: Vec<u32>,
    seeds: Vec<u64>,
    interference: P2,
}

/// A drone at one second.
#[derive(Clone, Copy, Debug)]
pub struct Pose {
    pub pos: P2,
    pub alt: f64,
    pub heading_deg: f64,
    pub pitch_deg: f64,
    pub roll_deg: f64,
    pub lane: u32,
    pub status: Status,
    pub battery_pct: f64,
    pub link_quality: f64,
}

impl Swarm {
    /// Lay out `n` drones over the area ring (local metres); `interference` is the
    /// centre of the scripted interference area.
    pub fn new(n: usize, area: &[P2], interference: P2, seed: u64) -> Swarm {
        let axis = principal_axis(area);
        let uv: Vec<P2> = area.iter().map(|&p| to_uv(axis, p)).collect();
        let area_m2 = super::scenario::ring_area(area);
        let n = n.max(1);

        // Lane spacing ≈ along-track spacing (a square lattice): start from √(A/n)
        // and correct for the turns and the ragged ends.
        let mut spacing = (area_m2 / n as f64).sqrt();
        for _ in 0..6 {
            let total: f64 = lay_tracks(&uv, spacing).iter().map(|t| t.len).sum();
            let along = total / n as f64;
            spacing *= (along / spacing).sqrt();
        }
        let mut tracks = lay_tracks(&uv, spacing);

        // Drones per track ∝ its length, exactly n in all (largest remainders).
        let total: f64 = tracks.iter().map(|t| t.len).sum();
        let mut quotas: Vec<(usize, f64)> = tracks
            .iter()
            .enumerate()
            .map(|(i, t)| (i, t.len / total * n as f64))
            .collect();
        let mut counts: Vec<usize> = quotas.iter().map(|q| q.1.floor() as usize).collect();
        let mut left = n - counts.iter().sum::<usize>();
        quotas.sort_by(|a, b| (b.1 - b.1.floor()).total_cmp(&(a.1 - a.1.floor())));
        for q in &quotas {
            if left == 0 {
                break;
            }
            counts[q.0] += 1;
            left -= 1;
        }
        let mut track_of = Vec::with_capacity(n);
        let mut first = 0;
        for (i, t) in tracks.iter_mut().enumerate() {
            t.first_drone = first;
            t.drones = counts[i];
            // Stagger neighbouring loops by half a spacing (a hexagonal lattice).
            t.phase = if i % 2 == 1 { spacing * 0.5 } else { 0.0 };
            track_of.extend(std::iter::repeat_n(i as u32, counts[i]));
            first += counts[i];
        }
        let seeds = (0..n as u64).map(|i| hash_u64(seed, i)).collect();
        Swarm { axis, spacing, tracks, track_of, seeds, interference }
    }

    pub fn len(&self) -> usize {
        self.track_of.len()
    }

    pub fn spacing(&self) -> f64 {
        self.spacing
    }

    pub fn lanes(&self) -> usize {
        self.tracks.len() * 2
    }

    /// Drone `i`'s true pose at second `t` (seconds since the swarm launched).
    pub fn pose(&self, i: usize, t: f64, m: &Moment) -> Pose {
        let tr = &self.tracks[self.track_of[i] as usize];
        let seed = self.seeds[i];
        let k = i - tr.first_drone;
        let s = (tr.phase + k as f64 * tr.len / tr.drones as f64 + SPEED_MS * t).rem_euclid(tr.len);

        // Where on the racetrack: lane a (+u), turn at u_max, lane b (−u), turn at u_min.
        let straight = tr.u_max - tr.u_min;
        let r = self.spacing * 0.5;
        let half = PI * r;
        let vc = tr.v_a + r;
        let (u, v, du, dv, lane, turning) = if s < straight {
            (tr.u_min + s, tr.v_a, 1.0, 0.0, tr.lane, false)
        } else if s < straight + half {
            let a = -PI / 2.0 + (s - straight) / r;
            (tr.u_max + r * a.cos(), vc + r * a.sin(), -a.sin(), a.cos(), tr.lane, true)
        } else if s < 2.0 * straight + half {
            (tr.u_max - (s - straight - half), tr.v_a + 2.0 * r, -1.0, 0.0, tr.lane + 1, false)
        } else {
            let a = PI / 2.0 + (s - 2.0 * straight - half) / r;
            (tr.u_min + r * a.cos(), vc + r * a.sin(), -a.sin(), a.cos(), tr.lane + 1, true)
        };
        let pos = from_uv(self.axis, [u, v]);
        let dir = from_uv(self.axis, [du, dv]);
        let heading_deg = dir[0].atan2(dir[1]).to_degrees().rem_euclid(360.0);

        // Attitude: level flight with gusts; banked hard through the turns.
        let ph = hash01(seed, 1) * 2.0 * PI;
        let gust_roll = 1.6 * (0.31 * t + ph).sin() + 0.8 * (0.83 * t + 2.0 * ph).sin();
        let gust_pitch = 0.8 * (0.27 * t + 3.0 * ph).sin();
        // Both turns are to the left ((u, v) is a rotation of east-north): left
        // wing down, negative roll.
        let roll_deg = if turning {
            -(SPEED_MS * SPEED_MS / (r * G)).atan().to_degrees()
        } else {
            gust_roll
        };
        let pitch_deg = 2.0 + gust_pitch;
        let alt = ALTITUDE_M + 3.0 * (2.0 * hash01(seed, 2) - 1.0) + 1.0 * (0.21 * t + ph).sin();

        let battery_pct = 100.0 - 80.0 * ((t + hash01(seed, 3) * BATTERY_S) / BATTERY_S).fract();

        // A sensor fault now and then: in each 10-minute block, 2 % of drones lose
        // their sensor for 1–3 minutes.
        let block = (t / 600.0).floor() as u64;
        let fault = hash01(seed, 100 + block) < 0.02 && {
            let start = hash01(seed, 200 + block) * 420.0;
            let len = 60.0 + hash01(seed, 300 + block) * 120.0;
            let into = t - block as f64 * 600.0;
            into >= start && into < start + len
        };

        let jammed = in_window(m.hour, INTERFERENCE_HOURS)
            && super::scenario::dist(pos, self.interference) < INTERFERENCE_RADIUS_M;
        let link_quality = if jammed {
            0.15 + 0.3 * hash01(seed, m.ts as u64)
        } else {
            0.92 + 0.08 * hash01(seed, m.ts as u64)
        };
        let status = if jammed {
            Status::LinkDegraded
        } else if turning {
            Status::Turn
        } else if fault {
            Status::SensorFault
        } else {
            Status::Survey
        };
        Pose { pos, alt, heading_deg, pitch_deg, roll_deg, lane, status, battery_pct, link_quality }
    }

    /// The navigation solution the drone reports: GNSS error (slowly wandering, σ ≈
    /// 1.5 m horizontal, 2 m vertical) and attitude error (σ 0.3° roll/pitch, 0.5°
    /// heading).
    pub fn reported(&self, i: usize, t: f64, p: &Pose, rng: &mut impl rand::Rng) -> Pose {
        let seed = self.seeds[i];
        let wander = |k: u64, w: f64| {
            let ph = hash01(seed, k) * 2.0 * PI;
            (w * t + ph).sin()
        };
        let mut r = *p;
        r.pos = [
            p.pos[0] + 1.3 * wander(10, 0.011) + 0.7 * gauss(rng),
            p.pos[1] + 1.3 * wander(11, 0.013) + 0.7 * gauss(rng),
        ];
        r.alt = p.alt + 1.7 * wander(12, 0.009) + 1.0 * gauss(rng);
        r.roll_deg = p.roll_deg + 0.3 * gauss(rng);
        r.pitch_deg = p.pitch_deg + 0.3 * gauss(rng);
        r.heading_deg = (p.heading_deg + 0.5 * gauss(rng)).rem_euclid(360.0);
        r
    }
}

pub fn interference_latlon() -> (f64, f64) {
    INTERFERENCE_LATLON
}

/// Tracks for lanes `spacing` apart across the strip (in strip coordinates).
fn lay_tracks(uv: &[P2], spacing: f64) -> Vec<Track> {
    let (vmin, vmax) = uv.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), p| (a.min(p[1]), b.max(p[1])));
    let mut tracks = Vec::new();
    let mut lane = 0u32;
    let mut v_a = vmin + spacing * 0.5;
    while v_a < vmax {
        let v_b = v_a + spacing;
        // The strip's extent along u over the pair of lanes.
        let (mut u_min, mut u_max) = (f64::INFINITY, f64::NEG_INFINITY);
        for v in [v_a, v_b, (v_a + v_b) / 2.0] {
            for x in crossings(uv, v) {
                u_min = u_min.min(x);
                u_max = u_max.max(x);
            }
        }
        if u_max - u_min > spacing {
            let r = spacing * 0.5;
            // Turn just inside the strip's ends.
            let (u_min, u_max) = (u_min + r, u_max - r);
            tracks.push(Track {
                lane,
                u_min,
                u_max,
                v_a,
                len: 2.0 * (u_max - u_min) + 2.0 * PI * r,
                phase: 0.0,
                first_drone: 0,
                drones: 0,
            });
        }
        lane += 2;
        v_a += 2.0 * spacing;
    }
    tracks
}

/// u where the ring crosses the line v.
fn crossings(uv: &[P2], v: f64) -> Vec<f64> {
    let mut xs = Vec::new();
    for k in 0..uv.len() {
        let (a, b) = (uv[k], uv[(k + 1) % uv.len()]);
        if (a[1] <= v) != (b[1] <= v) {
            xs.push(a[0] + (v - a[1]) / (b[1] - a[1]) * (b[0] - a[0]));
        }
    }
    xs
}

/// Unit vector along the ring's long axis (principal component of its vertices).
fn principal_axis(ring: &[P2]) -> P2 {
    let n = ring.len() as f64;
    let (mx, my) = ring.iter().fold((0.0, 0.0), |(x, y), p| (x + p[0] / n, y + p[1] / n));
    let (mut sxx, mut sxy, mut syy) = (0.0, 0.0, 0.0);
    for p in ring {
        let (dx, dy) = (p[0] - mx, p[1] - my);
        sxx += dx * dx;
        sxy += dx * dy;
        syy += dy * dy;
    }
    let theta = 0.5 * (2.0 * sxy).atan2(sxx - syy);
    [theta.cos(), theta.sin()]
}

fn to_uv(axis: P2, p: P2) -> P2 {
    [p[0] * axis[0] + p[1] * axis[1], -p[0] * axis[1] + p[1] * axis[0]]
}

fn from_uv(axis: P2, q: P2) -> P2 {
    [q[0] * axis[0] - q[1] * axis[1], q[0] * axis[1] + q[1] * axis[0]]
}

/// Standard normal (Box–Muller).
pub fn gauss(rng: &mut impl rand::Rng) -> f64 {
    let u1: f64 = rng.gen_range(f64::MIN_POSITIVE..1.0);
    let u2: f64 = rng.gen();
    (-2.0 * u1.ln()).sqrt() * (2.0 * PI * u2).cos()
}
