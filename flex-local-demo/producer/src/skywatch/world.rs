//! The Skywatch world (SIMULATION): the fictional sensor network, the defended
//! cities and the launch areas, from skywatch/world.json.gz (embedded; built by
//! scripts/skywatch/build-world.py from public geography, committed).
//!
//! Geometry is on a spherical Earth: positions are Earth-centred x/y/z in metres, so
//! the distance sound travels is a straight line between two of them — exact at any
//! range, with no map projection.

use std::collections::HashMap;
use std::io::Read;

use anyhow::{Context, Result};
use serde::Deserialize;

const WORLD_GZ: &[u8] = include_bytes!("../../../skywatch/world.json.gz");

pub const R_EARTH_M: f64 = 6_371_008.8;
/// Sensors stand on poles and rooftops: a few metres up.
const SENSOR_HEIGHT_M: f64 = 4.0;
/// Neighbour grid cell, degrees.
const CELL_DEG: f64 = 0.1;

pub type V3 = [f64; 3];

/// Unit vector of a latitude/longitude, degrees.
pub fn unit(lat: f64, lon: f64) -> V3 {
    let (la, lo) = (lat.to_radians(), lon.to_radians());
    [la.cos() * lo.cos(), la.cos() * lo.sin(), la.sin()]
}

/// Earth-centred position, metres, of a point `alt_m` above the ground.
pub fn ecef(lat: f64, lon: f64, alt_m: f64) -> V3 {
    let u = unit(lat, lon);
    let r = R_EARTH_M + alt_m;
    [u[0] * r, u[1] * r, u[2] * r]
}

/// Latitude/longitude, degrees, of a (not necessarily unit) vector.
pub fn latlon(v: V3) -> (f64, f64) {
    let h = (v[0] * v[0] + v[1] * v[1]).sqrt();
    (v[2].atan2(h).to_degrees(), v[1].atan2(v[0]).to_degrees())
}

pub fn dist(a: V3, b: V3) -> f64 {
    ((a[0] - b[0]).powi(2) + (a[1] - b[1]).powi(2) + (a[2] - b[2]).powi(2)).sqrt()
}

/// Great-circle distance, metres.
pub fn ground_dist(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let h = ((p2 - p1) / 2.0).sin().powi(2) + p1.cos() * p2.cos() * ((lon2 - lon1).to_radians() / 2.0).sin().powi(2);
    2.0 * R_EARTH_M * h.sqrt().min(1.0).asin()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Env {
    Urban,
    Forest,
    Rural,
}

impl Env {
    pub fn as_str(self) -> &'static str {
        match self {
            Env::Urban => "urban",
            Env::Forest => "forest",
            Env::Rural => "rural",
        }
    }
}

pub struct Sensor {
    pub id: String,
    pub lat: f64,
    pub lon: f64,
    pub pos: V3,
    pub env: Env,
    /// Night-time noise floor, dB(A).
    pub noise_db: f64,
}

pub struct Target {
    pub name: String,
    pub lat: f64,
    pub lon: f64,
    /// Share of the wave aimed at it.
    pub weight: f64,
}

pub struct LaunchArea {
    pub name: String,
    pub lat: f64,
    pub lon: f64,
}

pub struct World {
    /// The national boundary: outer rings of [lon, lat] (where the network is).
    pub boundary: Vec<Vec<[f64; 2]>>,
    pub sensors: Vec<Sensor>,
    pub targets: Vec<Target>,
    pub launch_areas: Vec<LaunchArea>,
    cells: HashMap<(i32, i32), Vec<u32>>,
}

#[derive(Deserialize)]
struct File {
    boundary: Vec<Vec<[f64; 2]>>,
    targets: Vec<FileTarget>,
    launch_areas: Vec<FilePlace>,
    sensors: FileSensors,
}

#[derive(Deserialize)]
struct FileTarget {
    name: String,
    lat: f64,
    lon: f64,
    weight: f64,
}

#[derive(Deserialize)]
struct FilePlace {
    name: String,
    lat: f64,
    lon: f64,
}

#[derive(Deserialize)]
struct FileSensors {
    id: Vec<String>,
    lat: Vec<f64>,
    lon: Vec<f64>,
    env: Vec<String>,
    noise_db: Vec<f64>,
}

fn cell(lat: f64, lon: f64) -> (i32, i32) {
    ((lat / CELL_DEG).floor() as i32, (lon / CELL_DEG).floor() as i32)
}

impl World {
    pub fn load() -> Result<World> {
        let mut json = Vec::new();
        flate2::read::GzDecoder::new(WORLD_GZ)
            .read_to_end(&mut json)
            .context("gunzip skywatch/world.json.gz")?;
        let f: File = serde_json::from_slice(&json).context("parse skywatch/world.json.gz")?;
        let s = f.sensors;
        anyhow::ensure!(
            [s.lat.len(), s.lon.len(), s.env.len(), s.noise_db.len()].iter().all(|&n| n == s.id.len()),
            "skywatch/world.json.gz: sensor columns differ in length"
        );
        let mut sensors = Vec::with_capacity(s.id.len());
        let mut cells: HashMap<(i32, i32), Vec<u32>> = HashMap::new();
        for (i, id) in s.id.into_iter().enumerate() {
            let (lat, lon) = (s.lat[i], s.lon[i]);
            let env = match s.env[i].as_str() {
                "urban" => Env::Urban,
                "forest" => Env::Forest,
                _ => Env::Rural,
            };
            cells.entry(cell(lat, lon)).or_default().push(i as u32);
            sensors.push(Sensor { id, lat, lon, pos: ecef(lat, lon, SENSOR_HEIGHT_M), env, noise_db: s.noise_db[i] });
        }
        Ok(World {
            boundary: f.boundary,
            sensors,
            targets: f
                .targets
                .into_iter()
                .map(|t| Target { name: t.name, lat: t.lat, lon: t.lon, weight: t.weight })
                .collect(),
            launch_areas: f
                .launch_areas
                .into_iter()
                .map(|a| LaunchArea { name: a.name, lat: a.lat, lon: a.lon })
                .collect(),
            cells,
        })
    }

    /// Whether a point is over the network (inside the boundary; even-odd rule).
    pub fn inside(&self, lat: f64, lon: f64) -> bool {
        let mut inside = false;
        for ring in &self.boundary {
            let n = ring.len();
            for i in 0..n {
                let ([x1, y1], [x2, y2]) = (ring[i], ring[(i + 1) % n]);
                if (y1 > lat) != (y2 > lat) && lon < x1 + (lat - y1) * (x2 - x1) / (y2 - y1) {
                    inside = !inside;
                }
            }
        }
        inside
    }

    /// Sensors within `range_m` (ground distance) of a point: (index, ground metres).
    pub fn near(&self, lat: f64, lon: f64, range_m: f64, out: &mut Vec<(u32, f64)>) {
        out.clear();
        let dl = (range_m / 11_100.0).ceil() as i32 + 1;
        let dlo = (range_m / (11_100.0 * lat.to_radians().cos().max(0.2))).ceil() as i32 + 1;
        let (la, lo) = cell(lat, lon);
        for a in la - dl..=la + dl {
            for b in lo - dlo..=lo + dlo {
                if let Some(ids) = self.cells.get(&(a, b)) {
                    for &i in ids {
                        let s = &self.sensors[i as usize];
                        let d = ground_dist(lat, lon, s.lat, s.lon);
                        if d <= range_m {
                            out.push((i, d));
                        }
                    }
                }
            }
        }
    }
}
