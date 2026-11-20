//! What the sensors hear (SIMULATION): sound from a threat to each sensor nearby,
//! detection against the sensor's noise floor, arrival time, level, Doppler-shifted
//! frequency and the on-board classifier's guess — plus false alarms and sensor faults.
//!
//! Received level, dB(A):  L = source level − 20·log10(d) (spherical spreading)
//!     − α·d (air absorption: more for a jet's higher frequencies)
//!     − ground effect (up to 6 dB beyond ~1.5 km for a low source, none from high up)
//!     ± wind (downwind carries further) + turbulence (≈ 1.5 dB per event).
//! Detected with probability rising with the signal-to-noise ratio after the sensor's
//! narrowband processing gain (50 % at 6 dB). In a quiet rural site that puts the
//! 50 % range of a drone at ≈ 7 km and of a cruise missile at ≈ 11 km; town noise
//! roughly halves it.
//!
//! Arrival time: the sound travels at 337.5 m/s (night air, ≈ 10 °C) plus the wind's
//! component along its path (±2 m/s) — the fusion knows the first, not the second —
//! and the sensor times its reference feature to ≈ 2 ms plus up to ≈ 25 ms near the
//! detection threshold (σ = 2 ms + 50 ms × 10^(−SNR/20)), on its GNSS clock.
//! Sensors are surveyed to a few metres: the position they report is off by that.

use rand::rngs::StdRng;
use rand::Rng;

use super::threats::{rand_distr_lite::gauss, Class, State, Threat};
use super::world::{dist, Env, World, V3};
use super::{hash01, hash_u64};

/// Speed of sound in still night air (≈ 10 °C), m/s.
pub const SOUND_MS: f64 = 337.5;
/// Wind speed along the propagation direction at most, m/s (see WIND_TO_DEG): a light night wind.
const WIND_MS: f64 = 2.0;
/// Survey error of a sensor's reported position, metres (1σ per axis).
const SURVEY_M: f64 = 3.0;
/// Narrowband (harmonic) processing gain over the broadband noise floor, dB.
const GAIN_DB: f64 = 10.0;
/// SNR at which a sound event is detected half the time, and the slope, dB.
const SNR_50_DB: f64 = 6.0;
const SNR_SLOPE_DB: f64 = 1.5;
/// Steady wind (simulated): blowing towards this bearing, and its effect at range, dB.
const WIND_TO_DEG: f64 = 250.0;
const WIND_DB: f64 = 2.5;
/// Sensors searched round a sound event: beyond these it is never heard.
const SEARCH_DRONE_M: f64 = 14_000.0;
const SEARCH_MISSILE_M: f64 = 22_000.0;
/// Sensor faults (by sensor, fixed for the run).
const DEAD_SHARE: f64 = 0.02;
const NO_GNSS_SHARE: f64 = 0.005;
/// False alarms per sensor per simulated hour (traffic, generators; wind in trees).
const FALSE_PER_H: [(Env, f64); 3] = [(Env::Urban, 2.0), (Env::Forest, 0.5), (Env::Rural, 0.3)];

/// One sensor hearing one sound event.
#[derive(Clone, Debug)]
pub struct Detection {
    pub sensor: u32,
    /// When the sound reached it, simulated seconds since the scenario epoch (true).
    pub arrival_s: f64,
    /// What its clock said, simulated ms since the scenario epoch.
    pub arrival_ms: i64,
    pub level_db: f32,
    pub snr_db: f32,
    pub freq_hz: f32,
    /// Classifier: drone, missile, other.
    pub class_p: [f32; 3],
    /// The threat it came from (wave, index in the wave), None for a false alarm.
    pub threat: Option<(u32, u32)>,
    /// Ground distance from the threat when it was emitted, metres.
    pub range_m: f32,
}

/// A sensor's fixed condition for the run.
#[derive(Clone, Copy, Debug)]
pub struct SensorState {
    pub dead: bool,
    /// Clock error of a sensor without GNSS time, ms (0 with GNSS).
    pub clock_ms: f64,
    pub battery0_pct: f64,
    /// Survey error: (Δlat, Δlon) of its reported position, degrees.
    pub survey: (f64, f64),
}

impl SensorState {
    pub fn gnss_ok(&self) -> bool {
        self.clock_ms == 0.0
    }
}

pub fn sensor_states(world: &World, seed: u64) -> Vec<SensorState> {
    (0..world.sensors.len() as u64)
        .map(|i| {
            let no_gnss = hash01(seed ^ 0xC10C, i) < NO_GNSS_SHARE;
            let off = 20.0 + hash01(seed ^ 0xC10D, i) * 280.0;
            SensorState {
                dead: hash01(seed ^ 0xDEAD, i) < DEAD_SHARE,
                clock_ms: if no_gnss { if hash01(seed ^ 0xC10E, i) < 0.5 { -off } else { off } } else { 0.0 },
                battery0_pct: 35.0 + hash01(seed ^ 0xBA77, i) * 65.0,
                survey: {
                    let g = |k: u64| {
                        let (u, v) = (hash01(seed ^ k, i).max(1e-12), hash01(seed ^ (k + 1), i));
                        (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos()
                    };
                    let lat = world.sensors[i as usize].lat;
                    (g(0x5A1) * SURVEY_M / 111_195.0, g(0x5A3) * SURVEY_M / (111_195.0 * lat.to_radians().cos()))
                },
            }
        })
        .collect()
}

/// Detection statistics by ground-distance bin (1 km): (heard, candidates), per
/// class and environment — for the dry run's ranges.
pub type RangeStats = std::collections::HashMap<(Class, &'static str), Vec<(u64, u64)>>;

fn sigmoid(x: f64) -> f64 {
    1.0 / (1.0 + (-x).exp())
}

/// Classifier output for a sound of `class` heard at `snr_db`.
fn classify(class: Option<Class>, snr_db: f64, rng: &mut StdRng) -> [f32; 3] {
    let conf = sigmoid((snr_db - 4.0) / 3.0);
    let lead = (0.34 + 0.6 * conf + gauss(rng) * 0.05).clamp(0.2, 0.98);
    let (d, m, o) = match class {
        Some(Class::Missile) => {
            let rest = 1.0 - lead;
            (rest * 0.3, lead, rest * 0.7)
        }
        Some(_) => {
            let rest = 1.0 - lead;
            (lead, rest * 0.3, rest * 0.7)
        }
        None if rng.gen::<f64>() < 0.15 => {
            // a motorbike or a generator: drone-like
            let dp: f64 = rng.gen_range(0.45..0.7);
            (dp, 0.05, 0.95 - dp)
        }
        None => {
            let op: f64 = rng.gen_range(0.55..0.92);
            let dp = (1.0 - op) * rng.gen_range(0.3..0.8);
            (dp, (1.0 - op - dp).max(0.0), op)
        }
    };
    [d as f32, m as f32, o as f32]
}

/// Bearing from a to b, degrees (local flat approximation, fine within ~20 km).
fn flat_bearing(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let dx = (lon2 - lon1) * lat1.to_radians().cos();
    let dy = lat2 - lat1;
    dx.atan2(dy).to_degrees()
}

/// Everything the sensors hear of one sound event of threat `ti` of wave `wave`
/// (state `st`), emitted at simulated second `te` since the epoch.
#[allow(clippy::too_many_arguments)]
pub fn hear(
    world: &World,
    sensors: &[SensorState],
    wave: u32,
    ti: u32,
    th: &Threat,
    st: &State,
    te: f64,
    rng: &mut StdRng,
    scratch: &mut Vec<(u32, f64)>,
    out: &mut Vec<Detection>,
    mut stats: Option<&mut RangeStats>,
) {
    let search = if th.class == Class::Missile { SEARCH_MISSILE_M } else { SEARCH_DRONE_M };
    let alpha_db_per_m = if th.class == Class::Missile { 1.2e-3 } else { 1.0e-3 };
    world.near(st.lat, st.lon, search, scratch);
    for &(si, ground_m) in scratch.iter() {
        let s = &world.sensors[si as usize];
        let ss = &sensors[si as usize];
        let d = dist(s.pos, st.pos).max(1.0);
        let elev_deg = ((st.alt_m - 4.0) / d).clamp(-1.0, 1.0).asin().to_degrees();
        let ground = 6.0 * (d / 1500.0).min(1.0) * (1.0 - elev_deg / 12.0).clamp(0.0, 1.0);
        let towards = flat_bearing(st.lat, st.lon, s.lat, s.lon);
        let wind = WIND_DB * (towards - WIND_TO_DEG).to_radians().cos() * (d / 5000.0).min(1.0);
        let level = th.source_db - 20.0 * d.log10() - alpha_db_per_m * d - ground + wind + gauss(rng) * 1.5;
        let snr = level - s.noise_db + GAIN_DB;
        let heard = !ss.dead && rng.gen::<f64>() < sigmoid((snr - SNR_50_DB) / SNR_SLOPE_DB);
        if let Some(stats) = stats.as_deref_mut() {
            if !ss.dead {
                let bins = stats.entry((th.class, s.env.as_str())).or_insert_with(|| vec![(0, 0); 25]);
                let b = ((ground_m / 1000.0) as usize).min(24);
                bins[b].1 += 1;
                bins[b].0 += heard as u64;
            }
        }
        if !heard {
            continue;
        }
        // Doppler: the source's speed towards the sensor.
        let los: V3 = [(s.pos[0] - st.pos[0]) / d, (s.pos[1] - st.pos[1]) / d, (s.pos[2] - st.pos[2]) / d];
        let v_rad = st.vel[0] * los[0] + st.vel[1] * los[1] + st.vel[2] * los[2];
        let freq = th.f0_hz * SOUND_MS / (SOUND_MS - v_rad.min(SOUND_MS * 0.9));
        let c_eff = SOUND_MS + WIND_MS * (towards - WIND_TO_DEG).to_radians().cos();
        let arrival_s = te + d / c_eff;
        let timing_ms = 2.0 + 50.0 * 10f64.powf(-snr / 20.0);
        let clock = arrival_s * 1000.0 + ss.clock_ms + gauss(rng) * timing_ms;
        out.push(Detection {
            sensor: si,
            arrival_s,
            arrival_ms: clock.round() as i64,
            level_db: level as f32,
            snr_db: snr as f32,
            freq_hz: (freq * (1.0 + gauss(rng) * 0.003)) as f32,
            class_p: classify(Some(th.class), snr, rng),
            threat: Some((wave, ti)),
            range_m: ground_m as f32,
        });
    }
}

/// Cumulative false-alarm weights over the sensors (dead ones never report).
pub fn false_alarm_table(world: &World, sensors: &[SensorState]) -> (Vec<f64>, f64) {
    let mut cum = Vec::with_capacity(world.sensors.len());
    let mut total = 0.0;
    for (s, ss) in world.sensors.iter().zip(sensors) {
        if !ss.dead {
            total += FALSE_PER_H.iter().find(|(e, _)| *e == s.env).map(|(_, r)| *r).unwrap_or(0.3);
        }
        cum.push(total);
    }
    (cum, total)
}

/// False alarms in the simulated interval [t0, t1) (seconds since the epoch).
pub fn false_alarms(
    world: &World,
    sensors: &[SensorState],
    table: &(Vec<f64>, f64),
    t0: f64,
    t1: f64,
    seed: u64,
    out: &mut Vec<Detection>,
) {
    let mut rng = <StdRng as rand::SeedableRng>::seed_from_u64(hash_u64(seed ^ 0xFA15E, t0.to_bits()));
    let (cum, total) = table;
    let lambda = total * (t1 - t0) / 3600.0;
    // Poisson count (by inversion: λ is tens per second at most).
    let (mut n, mut p, l) = (0usize, 1.0f64, (-lambda).exp());
    loop {
        p *= rng.gen::<f64>();
        if p <= l || n > 10_000 {
            break;
        }
        n += 1;
    }
    for _ in 0..n {
        let r = rng.gen::<f64>() * total;
        let si = cum.partition_point(|&c| c < r).min(cum.len() - 1);
        let s = &world.sensors[si];
        let snr = rng.gen_range(SNR_50_DB..SNR_50_DB + 14.0);
        let arrival_s = rng.gen_range(t0..t1);
        out.push(Detection {
            sensor: si as u32,
            arrival_s,
            arrival_ms: (arrival_s * 1000.0 + sensors[si].clock_ms).round() as i64,
            level_db: (s.noise_db + snr - GAIN_DB) as f32,
            snr_db: snr as f32,
            freq_hz: rng.gen_range(40.0..400.0) as f32,
            class_p: classify(None, snr, &mut rng),
            threat: None,
            range_m: 0.0,
        });
    }
}
