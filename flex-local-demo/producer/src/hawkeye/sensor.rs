//! The HawkEye thermal sensor: a 32 × 24 thermopile array with 2.8125° pixels
//! (90° across the drone, 67.5° along it), fixed to the airframe looking straight
//! down, with on-board peak detection — up to 16 peaks per reading.
//!
//! For each warm source in view and in line of sight:
//! - **contrast**: a pixel averages everything in its footprint, so a source fills
//!   only part of it: apparent = ΔT × min(1, area·cos i / (r·p)²) × exp(−r / haze),
//!   r the slant range, p the pixel angle, i the incidence angle. A person (0.6 m²)
//!   overhead at 150 m fills ≈ 1 % of a pixel; the fiction is a sensor sensitive
//!   enough (NETD 0.01 °C) to see that.
//! - **merging**: sources within a pixel of each other are one blob
//!   (intensity-weighted centroid) — two people side by side are one peak from far
//!   off, two from overhead.
//! - **detection**: SNR = |apparent| / NETD; detected when SNR + noise ≥ 5.
//! - **centroid**: sub-pixel, with σ = (0.1 + 0.5 / SNR) px.
//! - **false peaks** in ≈ 5 % of readings, near the threshold.
//!
//! Line of sight runs through the building raster: street-level sources are seen
//! only from drones close to overhead; rooftops from everywhere.

use rand::Rng;

use super::clock::Moment;
use super::scenario::{Scenario, P2};
use super::swarm::{gauss, Pose};
use super::world::Source;

pub const PIXELS_ACROSS: f64 = 32.0;
pub const PIXELS_ALONG: f64 = 24.0;
pub const PIXEL_DEG: f64 = 2.8125;
const HALF_ACROSS_DEG: f64 = PIXELS_ACROSS * PIXEL_DEG / 2.0; // 45°
const HALF_ALONG_DEG: f64 = PIXELS_ALONG * PIXEL_DEG / 2.0; // 33.75°
pub const NETD_C: f64 = 0.01;
const DETECT_SNR: f64 = 5.0;
pub const MAX_PEAKS: usize = 16;
const FALSE_PEAK_RATE: f64 = 0.05;
const INDEX_CELL_M: f64 = 100.0;

/// One detected peak, in the sensor frame.
#[derive(Clone, Copy, Debug)]
pub struct Peak {
    /// Clockwise from the drone's nose, degrees.
    pub az_deg: f32,
    pub off_nadir_deg: f32,
    pub intensity_c: f32,
    pub width_px: f32,
}

/// The sources out this second, bucketed on a 100 m grid.
pub struct SourceIndex {
    x0: f64,
    y0: f64,
    nx: usize,
    ny: usize,
    cells: Vec<Vec<u32>>,
}

impl SourceIndex {
    pub fn new(sc: &Scenario) -> SourceIndex {
        let g = &sc.surface;
        let (w, h) = (g.nx as f64 * g.cell, g.ny as f64 * g.cell);
        let nx = (w / INDEX_CELL_M).ceil() as usize;
        let ny = (h / INDEX_CELL_M).ceil() as usize;
        SourceIndex { x0: g.x0, y0: g.y0, nx, ny, cells: vec![Vec::new(); nx * ny] }
    }

    pub fn rebuild(&mut self, sources: &[Source]) {
        for c in &mut self.cells {
            c.clear();
        }
        for (i, s) in sources.iter().enumerate() {
            if let Some(k) = self.cell(s.pos) {
                self.cells[k].push(i as u32);
            }
        }
    }

    fn cell(&self, p: P2) -> Option<usize> {
        let i = ((p[0] - self.x0) / INDEX_CELL_M).floor();
        let j = ((p[1] - self.y0) / INDEX_CELL_M).floor();
        (i >= 0.0 && j >= 0.0 && (i as usize) < self.nx && (j as usize) < self.ny)
            .then(|| j as usize * self.nx + i as usize)
    }

    fn near(&self, p: P2, r: f64, mut f: impl FnMut(u32)) {
        let i0 = (((p[0] - r - self.x0) / INDEX_CELL_M).floor().max(0.0)) as usize;
        let j0 = (((p[1] - r - self.y0) / INDEX_CELL_M).floor().max(0.0)) as usize;
        let i1 = ((((p[0] + r - self.x0) / INDEX_CELL_M).floor().max(-1.0) + 1.0) as usize).min(self.nx);
        let j1 = ((((p[1] + r - self.y0) / INDEX_CELL_M).floor().max(-1.0) + 1.0) as usize).min(self.ny);
        for j in j0..j1 {
            for i in i0..i1 {
                for &s in &self.cells[j * self.nx + i] {
                    f(s);
                }
            }
        }
    }
}

struct Blob {
    px: f64,
    py: f64,
    apparent: f64,
    width: f64,
    /// The (strongest) source in it.
    first: u32,
}

/// What the sensor on a drone at true pose `pose` detects this second. Sources
/// that end up in a detected peak are appended to `seen` (for statistics).
pub fn read(
    sc: &Scenario,
    index: &SourceIndex,
    sources: &[Source],
    pose: &Pose,
    m: &Moment,
    rng: &mut impl Rng,
    seen: Option<&mut Vec<u32>>,
) -> Vec<Peak> {
    let r_body = body_from_ned(pose.heading_deg, pose.pitch_deg, pose.roll_deg);
    let pixel_rad = PIXEL_DEG.to_radians();
    let haze = m.haze_m();
    let reach = pose.alt * 60f64.to_radians().tan() + 20.0;

    let mut blobs: Vec<Blob> = Vec::new();
    index.near(pose.pos, reach, |si| {
        let s = &sources[si as usize];
        let ned = [s.pos[1] - pose.pos[1], s.pos[0] - pose.pos[0], pose.alt - s.z];
        let b = mul(&r_body, ned);
        if b[2] <= 0.0 {
            return;
        }
        let across = b[1].atan2(b[2]).to_degrees();
        let along = b[0].atan2(b[2]).to_degrees();
        if across.abs() >= HALF_ACROSS_DEG || along.abs() >= HALF_ALONG_DEG {
            return;
        }
        if !sc.line_of_sight(s.pos, s.z, pose.pos, pose.alt) {
            return;
        }
        let r = (ned[0] * ned[0] + ned[1] * ned[1] + ned[2] * ned[2]).sqrt();
        let footprint = r * pixel_rad;
        let fill = (s.area_m2 * (ned[2] / r) / (footprint * footprint)).min(1.0);
        blobs.push(Blob {
            px: (across + HALF_ACROSS_DEG) / PIXEL_DEG,
            py: (along + HALF_ALONG_DEG) / PIXEL_DEG,
            apparent: s.delta_c * fill * (-r / haze).exp(),
            width: (s.area_m2.sqrt() / footprint).max(1.0),
            first: si,
        });
    });

    // Merge blobs within a pixel of each other, strongest first.
    blobs.sort_by(|a, b| b.apparent.abs().total_cmp(&a.apparent.abs()));
    let mut merged: Vec<Blob> = Vec::new();
    let mut groups: Vec<Vec<u32>> = Vec::new();
    for b in blobs {
        let hit = merged.iter().position(|q| (q.px - b.px).hypot(q.py - b.py) < 1.0);
        match hit {
            Some(k) => {
                let q = &mut merged[k];
                let (wq, wb) = (q.apparent.abs(), b.apparent.abs());
                let sep = (q.px - b.px).hypot(q.py - b.py);
                if wq + wb > 0.0 {
                    q.px = (q.px * wq + b.px * wb) / (wq + wb);
                    q.py = (q.py * wq + b.py * wb) / (wq + wb);
                }
                q.apparent += b.apparent;
                q.width = q.width.max(b.width).max(1.0 + sep);
                groups[k].push(b.first);
            }
            None => {
                groups.push(vec![b.first]);
                merged.push(b);
            }
        }
    }

    // Peaks with the sources in them (none for a false peak).
    let mut peaks: Vec<(Peak, Option<usize>)> = Vec::new();
    for (k, b) in merged.iter().enumerate() {
        let snr = b.apparent.abs() / NETD_C;
        if snr + gauss(rng) < DETECT_SNR {
            continue;
        }
        let sigma = 0.1 + 0.5 / snr;
        let px = (b.px + sigma * gauss(rng)).clamp(0.0, PIXELS_ACROSS);
        let py = (b.py + sigma * gauss(rng)).clamp(0.0, PIXELS_ALONG);
        peaks.push((peak(px, py, b.apparent * (1.0 + 0.05 * gauss(rng)), b.width), Some(k)));
    }
    if rng.gen_bool(FALSE_PEAK_RATE) {
        let sign = if rng.gen_bool(0.5) { 1.0 } else { -1.0 };
        let p = peak(
            rng.gen_range(0.0..PIXELS_ACROSS),
            rng.gen_range(0.0..PIXELS_ALONG),
            sign * NETD_C * rng.gen_range(5.0..7.0),
            1.0,
        );
        peaks.push((p, None));
    }
    // The sensor reports the strongest MAX_PEAKS.
    peaks.sort_by(|a, b| b.0.intensity_c.abs().total_cmp(&a.0.intensity_c.abs()));
    peaks.truncate(MAX_PEAKS);
    if let Some(seen) = seen {
        for k in peaks.iter().filter_map(|p| p.1) {
            seen.extend_from_slice(&groups[k]);
        }
    }
    peaks.into_iter().map(|p| p.0).collect()
}

/// A peak at pixel coordinates (px across, py along) as sensor-frame angles.
fn peak(px: f64, py: f64, intensity: f64, width: f64) -> Peak {
    let across = (px * PIXEL_DEG - HALF_ACROSS_DEG).to_radians();
    let along = (py * PIXEL_DEG - HALF_ALONG_DEG).to_radians();
    let (x, y, z) = (along.tan(), across.tan(), 1.0);
    let n = (x * x + y * y + z * z).sqrt();
    Peak {
        az_deg: y.atan2(x).to_degrees().rem_euclid(360.0) as f32,
        off_nadir_deg: (z / n).acos().to_degrees() as f32,
        intensity_c: intensity as f32,
        width_px: width as f32,
    }
}

type M3 = [[f64; 3]; 3];

/// Rotation from north-east-down into the body frame (x nose, y starboard, z
/// down): the transpose of body→NED = Rz(heading)·Ry(pitch)·Rx(roll).
pub fn body_from_ned(heading_deg: f64, pitch_deg: f64, roll_deg: f64) -> M3 {
    let (sy, cy) = heading_deg.to_radians().sin_cos();
    let (sp, cp) = pitch_deg.to_radians().sin_cos();
    let (sr, cr) = roll_deg.to_radians().sin_cos();
    let r = [
        [cy * cp, cy * sp * sr - sy * cr, cy * sp * cr + sy * sr],
        [sy * cp, sy * sp * sr + cy * cr, sy * sp * cr - cy * sr],
        [-sp, cp * sr, cp * cr],
    ];
    [[r[0][0], r[1][0], r[2][0]], [r[0][1], r[1][1], r[2][1]], [r[0][2], r[1][2], r[2][2]]]
}

pub fn mul(m: &M3, v: [f64; 3]) -> [f64; 3] {
    [
        m[0][0] * v[0] + m[0][1] * v[1] + m[0][2] * v[2],
        m[1][0] * v[0] + m[1][1] * v[1] + m[1][2] * v[2],
        m[2][0] * v[0] + m[2][1] * v[1] + m[2][2] * v[2],
    ]
}

/// Line of sight of a peak, as a north-east-down unit vector, from the drone's
/// attitude — the inverse of what `read` does (the triangulation's first step).
#[cfg(test)]
pub fn peak_ray_ned(p: &Peak, heading_deg: f64, pitch_deg: f64, roll_deg: f64) -> [f64; 3] {
    let (sa, ca) = (p.az_deg as f64).to_radians().sin_cos();
    let (sn, cn) = (p.off_nadir_deg as f64).to_radians().sin_cos();
    let b = [sn * ca, sn * sa, cn];
    let m = body_from_ned(heading_deg, pitch_deg, roll_deg);
    // NED = Rᵀ·b where R = body_from_ned.
    [
        m[0][0] * b[0] + m[1][0] * b[1] + m[2][0] * b[2],
        m[0][1] * b[0] + m[1][1] * b[1] + m[2][1] * b[2],
        m[0][2] * b[0] + m[1][2] * b[1] + m[2][2] * b[2],
    ]
}
