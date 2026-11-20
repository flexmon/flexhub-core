//! An attack wave (SIMULATION): one-way attack drones, decoys and cruise missiles
//! from the launch areas to the defended cities.
//!
//! Drones fly in groups: a group leaves one launch area within a few minutes, flies
//! the same detour waypoints (routing round defended areas), and at the last one its
//! members split for their own targets — most the group's, some another city's.
//! Launches are staggered so that arrivals bunch late in the wave (the saturation
//! story); cruise missiles launch last, fly low and fast, and arrive with the drones.
//! Most threats are destroyed short of their target. Routes are great circles
//! between waypoints.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rand_distr_lite::gauss;

use super::world::{ecef, latlon, unit, World, V3, R_EARTH_M};
use super::hash_u64;

/// Speed of a drone or decoy, km/h (Shahed-class), and of a cruise missile.
const DRONE_KMH: (f64, f64) = (150.0, 185.0);
const MISSILE_KMH: (f64, f64) = (750.0, 850.0);
/// The last stretch: drones dive on the target, the phase reads "terminal".
pub const TERMINAL_M: f64 = 15_000.0;
const LAUNCH_PHASE_M: f64 = 10_000.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Class {
    Drone,
    Decoy,
    Missile,
}

impl Class {
    pub fn as_str(self) -> &'static str {
        match self {
            Class::Drone => "drone",
            Class::Decoy => "decoy",
            Class::Missile => "missile",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Launch,
    Transit,
    Terminal,
    Destroyed,
    Impact,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Launch => "launch",
            Phase::Transit => "transit",
            Phase::Terminal => "terminal",
            Phase::Destroyed => "destroyed",
            Phase::Impact => "impact",
        }
    }
}

pub struct Threat {
    pub id: String,
    pub class: Class,
    pub direction: usize,
    pub target: usize,
    /// Route waypoints (unit vectors) and the distance flown at each, metres.
    pts: Vec<V3>,
    cum: Vec<f64>,
    pub len_m: f64,
    pub speed_ms: f64,
    /// Simulated seconds into the wave.
    pub launch_s: f64,
    /// Share of the route flown before it is destroyed (1 = reaches the target).
    pub fate: f64,
    cruise_m: f64,
    /// Sound level at 1 m, dB(A), and the dominant frequency (engine / jet), Hz.
    pub source_db: f64,
    pub f0_hz: f64,
    /// Offset of its sound events (one every emission period), seconds.
    pub emit_phase_s: f64,
}

/// A threat at an instant.
#[derive(Clone, Copy, Debug)]
pub struct State {
    pub lat: f64,
    pub lon: f64,
    pub alt_m: f64,
    pub heading_deg: f64,
    pub phase: Phase,
    /// Earth-centred position and velocity, m and m/s.
    pub pos: V3,
    pub vel: V3,
}

/// Initial bearing from a to b (unit vectors), degrees clockwise from north.
fn bearing(a: V3, b: V3) -> f64 {
    let (la1, lo1) = latlon(a);
    let (la2, lo2) = latlon(b);
    let (p1, p2, dl) = (la1.to_radians(), la2.to_radians(), (lo2 - lo1).to_radians());
    let y = dl.sin() * p2.cos();
    let x = p1.cos() * p2.sin() - p1.sin() * p2.cos() * dl.cos();
    (y.atan2(x).to_degrees() + 360.0) % 360.0
}

fn angle(a: V3, b: V3) -> f64 {
    let d = (a[0] * b[0] + a[1] * b[1] + a[2] * b[2]).clamp(-1.0, 1.0);
    d.acos()
}

/// Spherical interpolation between unit vectors.
fn slerp(a: V3, b: V3, f: f64) -> V3 {
    let w = angle(a, b);
    if w < 1e-12 {
        return a;
    }
    let (sa, sb) = (((1.0 - f) * w).sin() / w.sin(), (f * w).sin() / w.sin());
    [a[0] * sa + b[0] * sb, a[1] * sa + b[1] * sb, a[2] * sa + b[2] * sb]
}

/// A point `km` from (lat, lon) on bearing `brg` degrees (flat approximation: fine
/// for waypoint offsets of tens of km).
fn offset(lat: f64, lon: f64, brg: f64, km: f64) -> (f64, f64) {
    let b = brg.to_radians();
    (lat + km * b.cos() / 111.2, lon + km * b.sin() / (111.2 * lat.to_radians().cos()))
}

fn pick_weighted(rng: &mut StdRng, weights: &[f64]) -> usize {
    let total: f64 = weights.iter().sum();
    let mut r = rng.gen::<f64>() * total;
    for (i, w) in weights.iter().enumerate() {
        r -= w;
        if r < 0.0 {
            return i;
        }
    }
    weights.len() - 1
}

impl Threat {
    fn new(
        id: String,
        class: Class,
        direction: usize,
        target: usize,
        route: &[(f64, f64)],
        rng: &mut StdRng,
    ) -> Threat {
        let pts: Vec<V3> = route.iter().map(|&(la, lo)| unit(la, lo)).collect();
        let mut cum = vec![0.0];
        for w in pts.windows(2) {
            cum.push(cum.last().unwrap() + angle(w[0], w[1]) * R_EARTH_M);
        }
        let len_m = *cum.last().unwrap();
        let (lo, hi) = if class == Class::Missile { MISSILE_KMH } else { DRONE_KMH };
        let speed_ms = rng.gen_range(lo..hi) / 3.6;
        let (cruise_m, source_db, f0_hz) = match class {
            Class::Drone => (rng.gen_range(150.0..2000.0), 110.5 + gauss(rng) * 1.5, rng.gen_range(100.0..130.0)),
            Class::Decoy => (rng.gen_range(150.0..2000.0), 108.0 + gauss(rng) * 1.5, rng.gen_range(140.0..180.0)),
            Class::Missile => (rng.gen_range(30.0..100.0), 125.0 + gauss(rng) * 1.5, rng.gen_range(500.0..700.0)),
        };
        let fate = match class {
            Class::Decoy => rng.gen_range(0.25..0.95), // they fly until they are shot at or run dry
            _ if rng.gen::<f64>() < 0.8 => rng.gen_range(0.55..0.97),
            _ => 1.0,
        };
        Threat {
            id,
            class,
            direction,
            target,
            pts,
            cum,
            len_m,
            speed_ms,
            launch_s: 0.0,
            fate,
            cruise_m,
            source_db,
            f0_hz,
            emit_phase_s: 0.0,
        }
    }

    /// Simulated seconds into the wave when it is destroyed or reaches its target.
    pub fn end_s(&self) -> f64 {
        self.launch_s + self.len_m * self.fate / self.speed_ms
    }

    /// How it ends.
    pub fn end_phase(&self) -> Phase {
        if self.fate >= 1.0 {
            Phase::Impact
        } else {
            Phase::Destroyed
        }
    }

    /// Point on the route `s` metres from the start: (unit vector, leg index).
    fn along(&self, s: f64) -> (V3, usize) {
        let s = s.clamp(0.0, self.len_m);
        let mut i = 1;
        while i < self.cum.len() - 1 && self.cum[i] < s {
            i += 1;
        }
        let f = (s - self.cum[i - 1]) / (self.cum[i] - self.cum[i - 1]).max(1e-9);
        (slerp(self.pts[i - 1], self.pts[i], f), i)
    }

    fn altitude(&self, s: f64) -> f64 {
        let remain = self.len_m - s;
        let climb = if self.class == Class::Missile { s * 0.05 } else { s * 0.06 };
        let mut alt = self.cruise_m.min(climb + 10.0);
        if self.class != Class::Missile && remain < TERMINAL_M {
            alt = alt.min(self.cruise_m * remain / TERMINAL_M + 5.0); // the dive
        }
        alt
    }

    /// Its state `t` simulated seconds into the wave, while it flies.
    pub fn at(&self, t: f64) -> Option<State> {
        if t < self.launch_s || t >= self.end_s() {
            return None;
        }
        Some(self.state_at_distance((t - self.launch_s) * self.speed_ms))
    }

    /// Its state where it ended (destroyed or at the target).
    pub fn final_state(&self) -> State {
        let mut st = self.state_at_distance(self.len_m * self.fate);
        st.phase = self.end_phase();
        st.vel = [0.0; 3];
        st
    }

    fn state_at_distance(&self, s: f64) -> State {
        let (u, leg) = self.along(s);
        let alt = self.altitude(s);
        let (lat, lon) = latlon(u);
        let pos = ecef(lat, lon, alt);
        // Velocity: along the route over the next second.
        let (u2, _) = self.along(s + self.speed_ms);
        let (la2, lo2) = latlon(u2);
        let p2 = ecef(la2, lo2, self.altitude(s + self.speed_ms));
        let vel = [p2[0] - pos[0], p2[1] - pos[1], p2[2] - pos[2]];
        let phase = if self.len_m - s < TERMINAL_M {
            Phase::Terminal
        } else if s < LAUNCH_PHASE_M {
            Phase::Launch
        } else {
            Phase::Transit
        };
        State { lat, lon, alt_m: alt, heading_deg: bearing(u, self.pts[leg]), phase, pos, vel }
    }
}

/// Wave `wave` of `n` threats over `wave_s` simulated seconds.
pub fn wave(world: &World, wave_no: u32, n: usize, wave_s: f64, seed: u64) -> Vec<Threat> {
    let mut rng = StdRng::seed_from_u64(hash_u64(seed, 0x5357_0000 + wave_no as u64));
    let weights: Vec<f64> = world.targets.iter().map(|t| t.weight).collect();
    let n_missiles = (n / 16).max(1);
    let n_decoys = n / 6;
    let n_drones = n.saturating_sub(n_missiles + n_decoys);
    // Arrivals bunch in the last fifth of the wave; launches follow from the routes.
    let arrive = |rng: &mut StdRng, lo: f64| wave_s * (lo + rng.gen::<f64>() * (0.95 - lo));
    let mut out = Vec::with_capacity(n);
    let mut k = 0;
    let next_id = |k: &mut usize| {
        *k += 1;
        format!("W{wave_no}-T{:04}", *k)
    };

    // Drones and decoys, in groups.
    let mut left = (n_drones, n_decoys);
    while left.0 + left.1 > 0 {
        let size = rng.gen_range(4..=16).min(left.0 + left.1);
        let group_target = pick_weighted(&mut rng, &weights);
        let gt = &world.targets[group_target];
        // A launch area the group can fly from within the wave (detours ≈ +20 %, at the
        // slowest speed, arriving by the end): the far west only from the nearer areas.
        let reach_m = DRONE_KMH.0 / 3.6 * wave_s * 0.85 / 1.2;
        let feasible: Vec<usize> = (0..world.launch_areas.len())
            .filter(|&i| {
                let a = &world.launch_areas[i];
                super::world::ground_dist(a.lat, a.lon, gt.lat, gt.lon) <= reach_m
            })
            .collect();
        let dir = if feasible.is_empty() {
            (0..world.launch_areas.len())
                .min_by(|&i, &j| {
                    let d = |k: usize| {
                        let a = &world.launch_areas[k];
                        super::world::ground_dist(a.lat, a.lon, gt.lat, gt.lon)
                    };
                    d(i).total_cmp(&d(j))
                })
                .unwrap_or(0)
        } else {
            feasible[rng.gen_range(0..feasible.len())]
        };
        let la = &world.launch_areas[dir];
        let reachable: Vec<f64> = world
            .targets
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let near = super::world::ground_dist(la.lat, la.lon, t.lat, t.lon) <= reach_m;
                if near || i == group_target { t.weight } else { 0.0 }
            })
            .collect();
        let start = (la.lat + gauss(&mut rng) * 0.15, la.lon + gauss(&mut rng) * 0.15);
        // Detour waypoints off the straight line (shared by the group).
        let legs = rng.gen_range(1..=3);
        let brg = (gt.lon - start.1).atan2(gt.lat - start.0).to_degrees();
        let mut wps = Vec::new();
        for w in 1..=legs {
            let f = w as f64 / (legs + 1) as f64;
            let base = (start.0 + (gt.lat - start.0) * f, start.1 + (gt.lon - start.1) * f);
            wps.push(offset(base.0, base.1, brg + 90.0, (rng.gen::<f64>() - 0.5) * 160.0));
        }
        let group_arrive = arrive(&mut rng, 0.78);
        for _ in 0..size {
            let class = if left.1 > 0 && (left.0 == 0 || rng.gen::<f64>() < left.1 as f64 / (left.0 + left.1) as f64) {
                left.1 -= 1;
                Class::Decoy
            } else {
                left.0 -= 1;
                Class::Drone
            };
            // Most follow the group to its target; some split off for another city
            // within reach of their launch area.
            let target = if rng.gen::<f64>() < 0.7 { group_target } else { pick_weighted(&mut rng, &reachable) };
            let t = &world.targets[target];
            let jit = |rng: &mut StdRng, p: (f64, f64), km: f64| (p.0 + gauss(rng) * km / 111.2, p.1 + gauss(rng) * km / 75.0);
            let mut route = vec![jit(&mut rng, start, 3.0)];
            for &w in &wps {
                route.push(jit(&mut rng, w, 2.0));
            }
            route.push((t.lat + gauss(&mut rng) * 0.04, t.lon + gauss(&mut rng) * 0.06));
            let mut th = Threat::new(next_id(&mut k), class, dir, target, &route, &mut rng);
            let fly = th.len_m / th.speed_ms;
            // A long detour can still mean launching before the wave starts: waves
            // overlap a little, as real attacks do.
            th.launch_s = group_arrive + gauss(&mut rng) * 240.0 - fly;
            th.emit_phase_s = rng.gen::<f64>();
            out.push(th);
        }
    }

    // Cruise missiles: from the south and the east, late, low and fast.
    let south = world.launch_areas.iter().position(|a| a.name == "south").unwrap_or(0);
    let east = world.launch_areas.iter().position(|a| a.name == "east").unwrap_or(0);
    for m in 0..n_missiles {
        let dir = if m % 2 == 0 { south } else { east };
        let la = &world.launch_areas[dir];
        let target = pick_weighted(&mut rng, &weights);
        let t = &world.targets[target];
        let start = (la.lat + gauss(&mut rng) * 0.2, la.lon + gauss(&mut rng) * 0.2);
        let mid = ((start.0 + t.lat) / 2.0, (start.1 + t.lon) / 2.0);
        let brg = (t.lon - start.1).atan2(t.lat - start.0).to_degrees();
        let wp = offset(mid.0, mid.1, brg + 90.0, (rng.gen::<f64>() - 0.5) * 120.0);
        let route = [start, wp, (t.lat + gauss(&mut rng) * 0.03, t.lon + gauss(&mut rng) * 0.04)];
        let mut th = Threat::new(next_id(&mut k), Class::Missile, dir, target, &route, &mut rng);
        let fly = th.len_m / th.speed_ms;
        th.launch_s = arrive(&mut rng, 0.82) - fly;
        th.emit_phase_s = rng.gen::<f64>();
        out.push(th);
    }
    out
}

/// Gaussian samples without another dependency.
pub mod rand_distr_lite {
    use rand::Rng;

    /// A standard normal sample (Box–Muller).
    pub fn gauss<R: Rng>(rng: &mut R) -> f64 {
        let u: f64 = rng.gen::<f64>().max(1e-12);
        let v: f64 = rng.gen();
        (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
    }
}
