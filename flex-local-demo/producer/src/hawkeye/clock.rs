//! Scenario time of day and what follows from it: the sun, the air, how warm each
//! kind of ground is, and how many people and cars are out.
//!
//! Event timestamps are real time (the demo streams live) but the time of day runs
//! faster: a 24 h cycle every `cycle_minutes` (default 48, so one scenario hour is
//! two real minutes), starting at `start_hour` (default 17:30, dusk). Motion —
//! drones, cars, people, trains — is real time.

use super::scenario::Surface;

/// Carlsbad, mid-October.
const LAT_DEG: f64 = 33.13;
const DECLINATION_DEG: f64 = -7.6;
/// Local clock time of solar noon (PDT at longitude −117.3°).
const SOLAR_NOON_H: f64 = 12.68;
/// Ground temperatures lag the sun (thermal inertia).
const SURFACE_LAG_H: f64 = 0.75;
pub const OCEAN_C: f64 = 17.5;

#[derive(Clone, Copy)]
pub struct Clock {
    pub start_ts: i64,
    pub start_hour: f64,
    pub cycle_s: f64,
}

/// The scenario at one second.
#[derive(Clone, Copy, Debug)]
pub struct Moment {
    pub ts: i64,
    /// Local time of day, hours 0..24.
    pub hour: f64,
    pub sun_elev_deg: f64,
    pub ambient_c: f64,
    /// sin(sun elevation) a little earlier, ≥ 0: what heats the ground now.
    insolation: f64,
}

impl Clock {
    pub fn at(&self, ts: i64) -> Moment {
        let hour = self.hour_at(ts);
        Moment {
            ts,
            hour,
            sun_elev_deg: sun_elevation_deg(hour),
            ambient_c: air_temp_c(hour),
            insolation: sun_elevation_deg(hour - SURFACE_LAG_H).to_radians().sin().max(0.0),
        }
    }

    pub fn hour_at(&self, ts: i64) -> f64 {
        (self.start_hour + (ts - self.start_ts) as f64 / self.cycle_s * 24.0).rem_euclid(24.0)
    }

    /// Real seconds per scenario hour.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn secs_per_hour(&self) -> f64 {
        self.cycle_s / 24.0
    }
}

impl Moment {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn is_night(&self) -> bool {
        self.sun_elev_deg < -6.0
    }

    /// Temperature of a patch of ground, °C.
    pub fn surface_c(&self, s: Surface) -> f64 {
        let (gain, cool) = match s {
            Surface::Road | Surface::Parking => (28.0, 2.0), // asphalt
            Surface::Roof => (22.0, 3.0),
            Surface::Sand => (16.0, 1.5),
            Surface::Ground => (12.0, 2.0),
            Surface::Grass => (6.0, 2.5),
            Surface::Lagoon => return 19.0 + 1.5 * self.insolation,
            Surface::Ocean => return OCEAN_C,
        };
        self.ambient_c + gain * self.insolation - cool
    }

    /// Haze length for the sensor's atmospheric attenuation, metres: the marine
    /// layer at night is murkier.
    pub fn haze_m(&self) -> f64 {
        if self.sun_elev_deg < 0.0 {
            2500.0
        } else {
            4000.0
        }
    }
}

pub fn sun_elevation_deg(hour: f64) -> f64 {
    let (lat, dec) = (LAT_DEG.to_radians(), DECLINATION_DEG.to_radians());
    let h = (15.0 * (hour - SOLAR_NOON_H)).to_radians();
    (lat.sin() * dec.sin() + lat.cos() * dec.cos() * h.cos()).asin().to_degrees()
}

/// Marine air: 16 °C before dawn, 23 °C mid-afternoon.
pub fn air_temp_c(hour: f64) -> f64 {
    19.5 + 3.5 * (2.0 * std::f64::consts::PI * (hour - 15.0) / 24.0).cos()
}

/// Piecewise-linear curve over the day, (hour, value) knots from 0 to 24.
fn curve(knots: &[(f64, f64)], hour: f64) -> f64 {
    let h = hour.rem_euclid(24.0);
    for w in knots.windows(2) {
        let ((h0, v0), (h1, v1)) = (w[0], w[1]);
        if h <= h1 {
            return v0 + (v1 - v0) * ((h - h0) / (h1 - h0)).clamp(0.0, 1.0);
        }
    }
    knots.last().map(|k| k.1).unwrap_or(0.0)
}

/// Share of people out in town: busiest in the evening, few before dawn.
pub fn town_activity(hour: f64) -> f64 {
    curve(
        &[(0.0, 0.10), (2.0, 0.04), (5.0, 0.04), (7.0, 0.35), (10.0, 0.5), (12.0, 0.75),
          (14.0, 0.6), (17.0, 0.8), (19.0, 1.0), (21.0, 0.8), (23.0, 0.3), (24.0, 0.10)],
        hour,
    )
}

pub fn beach_activity(hour: f64) -> f64 {
    curve(
        &[(0.0, 0.02), (6.0, 0.05), (8.0, 0.25), (11.0, 0.8), (14.0, 1.0), (17.0, 0.9),
          (18.5, 0.4), (20.0, 0.08), (24.0, 0.02)],
        hour,
    )
}

pub fn surf_activity(hour: f64) -> f64 {
    curve(
        &[(0.0, 0.0), (5.5, 0.0), (6.5, 0.6), (9.0, 0.8), (12.0, 0.5), (16.0, 0.7),
          (18.5, 0.3), (19.5, 0.0), (24.0, 0.0)],
        hour,
    )
}

/// People standing outside restaurants and bars.
pub fn venue_activity(hour: f64) -> f64 {
    curve(
        &[(0.0, 0.5), (1.5, 0.1), (2.0, 0.0), (11.0, 0.0), (12.0, 0.6), (14.0, 0.2),
          (17.0, 0.5), (19.0, 1.0), (22.0, 0.9), (24.0, 0.5)],
        hour,
    )
}

/// Share of vehicles on the road.
pub fn traffic(hour: f64) -> f64 {
    curve(
        &[(0.0, 0.12), (4.0, 0.08), (6.0, 0.5), (7.5, 1.0), (9.0, 0.7), (12.0, 0.75),
          (16.0, 0.95), (18.0, 1.0), (20.0, 0.6), (22.0, 0.35), (24.0, 0.12)],
        hour,
    )
}

/// Does a scenario-hour window (start, end; may wrap midnight) contain `hour`?
pub fn in_window(hour: f64, (start, end): (f64, f64)) -> bool {
    if start <= end {
        hour >= start && hour < end
    } else {
        hour >= start || hour < end
    }
}

/// Hours since the window opened (0 outside it).
pub fn into_window(hour: f64, (start, end): (f64, f64)) -> f64 {
    if !in_window(hour, (start, end)) {
        return 0.0;
    }
    (hour - start).rem_euclid(24.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_and_night() {
        assert!(sun_elevation_deg(SOLAR_NOON_H) > 45.0);
        assert!(sun_elevation_deg(1.0) < -30.0);
        // Sunset between 18:00 and 19:00, night by 19:30.
        assert!(sun_elevation_deg(18.0) > 0.0 && sun_elevation_deg(19.0) < 0.0);
        assert!(sun_elevation_deg(19.5) < -6.0);
    }

    #[test]
    fn asphalt_bakes_by_day_and_cools_at_night_while_the_sea_holds() {
        let clock = Clock { start_ts: 0, start_hour: 0.0, cycle_s: 24.0 * 3600.0 };
        let at = |h: f64| clock.at((h * 3600.0) as i64);
        let (noon, night) = (at(14.0), at(3.0));
        assert!(noon.surface_c(Surface::Road) > 40.0);
        assert!(night.surface_c(Surface::Road) < 16.0);
        assert_eq!(noon.surface_c(Surface::Ocean), night.surface_c(Surface::Ocean));
        // A 30 °C person is colder than afternoon asphalt and warmer at night.
        assert!(30.0 < noon.surface_c(Surface::Road) && 30.0 > night.surface_c(Surface::Road));
        assert!(night.is_night() && !noon.is_night());
    }

    #[test]
    fn compressed_cycle() {
        let clock = Clock { start_ts: 1000, start_hour: 17.5, cycle_s: 48.0 * 60.0 };
        assert_eq!(clock.hour_at(1000), 17.5);
        assert!((clock.hour_at(1000 + 120) - 18.5).abs() < 1e-9); // 2 real min = 1 h
        assert!((clock.hour_at(1000 + 48 * 60) - 17.5).abs() < 1e-9);
        assert_eq!(clock.secs_per_hour(), 120.0);
        assert!(in_window(23.5, (23.0, 1.5)) && in_window(0.5, (23.0, 1.5)) && !in_window(2.0, (23.0, 1.5)));
        assert!((into_window(0.5, (23.0, 1.5)) - 1.5).abs() < 1e-9);
    }
}
