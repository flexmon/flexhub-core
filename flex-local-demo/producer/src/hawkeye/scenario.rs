//! The HawkEye world as the simulator sees it: the scenario built offline from
//! OpenStreetMap by `scripts/hawkeye/build-scenario.py` (`hawkeye/scenario.json.gz`,
//! embedded in the binary), in local metres around the scenario origin, plus what
//! the simulator derives from it at startup:
//!
//! - a 2 m building-height raster (line of sight from the ground to a drone),
//! - a 4 m surface raster (what each patch of ground is made of, which sets its
//!   temperature through the day),
//! - road and footpath networks (ways joined at shared vertices) for vehicles and
//!   people, and the rail line as one polyline.

use std::collections::{BinaryHeap, HashMap};
use std::io::Read;

use anyhow::{Context, Result};
use serde::Deserialize;

const SCENARIO_GZ: &[u8] = include_bytes!("../../../hawkeye/scenario.json.gz");

/// Raster margin around the area: drones see ≈ 230 m past the strip's edge.
const MARGIN_M: f64 = 400.0;
pub const HEIGHT_CELL_M: f64 = 2.0;
pub const SURFACE_CELL_M: f64 = 4.0;
/// Building heights are stored in half metres.
const HEIGHT_UNIT_M: f32 = 0.5;

pub type P2 = [f64; 2];

#[derive(Deserialize)]
struct File {
    name: String,
    credits: String,
    origin: Origin,
    kx: f64,
    ky: f64,
    area: Vec<P2>,
    vertices: Vec<P2>,
    roads: Vec<RoadIn>,
    walks: Vec<WalkIn>,
    rail: Vec<NodesIn>,
    #[serde(default)]
    stations: Vec<NamedRing>,
    buildings: Vec<BuildingIn>,
    water: Vec<KindRing>,
    beaches: Vec<NamedRing>,
    parks: Vec<KindRing>,
    parking: Vec<NamedRing>,
    pois: Vec<PoiIn>,
}

#[derive(Deserialize)]
struct Origin {
    lat: f64,
    lon: f64,
}

#[derive(Deserialize)]
struct RoadIn {
    class: String,
    lanes: u32,
    oneway: bool,
    speed: f64,
    weight: f64,
    sidewalk: bool,
    nodes: Vec<u32>,
}

#[derive(Deserialize)]
struct WalkIn {
    nodes: Vec<u32>,
    #[serde(default)]
    area: bool,
}

#[derive(Deserialize)]
struct NodesIn {
    nodes: Vec<u32>,
}

#[derive(Deserialize)]
struct BuildingIn {
    h: f64,
    ring: Vec<P2>,
}

#[derive(Deserialize)]
struct KindRing {
    kind: String,
    ring: Vec<P2>,
}

#[derive(Deserialize)]
struct NamedRing {
    ring: Vec<P2>,
}

#[derive(Deserialize)]
struct PoiIn {
    kind: String,
    p: P2,
}

/// What a patch of ground is made of. Its temperature through the day comes from
/// the clock module.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Surface {
    Ground = 0,
    Road = 1,
    Roof = 2,
    Ocean = 3,
    Lagoon = 4,
    Sand = 5,
    Grass = 6,
    Parking = 7,
}

impl Surface {
    fn from_u8(v: u8) -> Surface {
        match v {
            1 => Surface::Road,
            2 => Surface::Roof,
            3 => Surface::Ocean,
            4 => Surface::Lagoon,
            5 => Surface::Sand,
            6 => Surface::Grass,
            7 => Surface::Parking,
            _ => Surface::Ground,
        }
    }
}

/// A raster over the scenario extent.
pub struct Grid<T> {
    pub x0: f64,
    pub y0: f64,
    pub cell: f64,
    pub nx: usize,
    pub ny: usize,
    pub data: Vec<T>,
}

impl<T: Copy + Default> Grid<T> {
    fn new(x0: f64, y0: f64, x1: f64, y1: f64, cell: f64) -> Self {
        let nx = ((x1 - x0) / cell).ceil() as usize;
        let ny = ((y1 - y0) / cell).ceil() as usize;
        Grid { x0, y0, cell, nx, ny, data: vec![T::default(); nx * ny] }
    }

    #[inline]
    pub fn get(&self, x: f64, y: f64) -> T {
        let i = ((x - self.x0) / self.cell).floor();
        let j = ((y - self.y0) / self.cell).floor();
        if i < 0.0 || j < 0.0 || i >= self.nx as f64 || j >= self.ny as f64 {
            return T::default();
        }
        self.data[j as usize * self.nx + i as usize]
    }

    /// Scanline-fill a polygon (even-odd) with `v`; `keep` decides per cell whether
    /// to overwrite what is there.
    fn fill(&mut self, ring: &[P2], v: T, keep: impl Fn(T) -> bool) {
        if ring.len() < 3 {
            return;
        }
        let (mut ymin, mut ymax) = (f64::INFINITY, f64::NEG_INFINITY);
        for p in ring {
            ymin = ymin.min(p[1]);
            ymax = ymax.max(p[1]);
        }
        let j0 = (((ymin - self.y0) / self.cell).floor().max(0.0)) as usize;
        let j1 = (((ymax - self.y0) / self.cell).ceil().max(0.0) as usize).min(self.ny);
        let mut xs: Vec<f64> = Vec::new();
        for j in j0..j1 {
            let y = self.y0 + (j as f64 + 0.5) * self.cell;
            xs.clear();
            for k in 0..ring.len() {
                let a = ring[k];
                let b = ring[(k + 1) % ring.len()];
                if (a[1] <= y) != (b[1] <= y) {
                    xs.push(a[0] + (y - a[1]) / (b[1] - a[1]) * (b[0] - a[0]));
                }
            }
            xs.sort_by(|a, b| a.total_cmp(b));
            for pair in xs.chunks_exact(2) {
                let i0 = (((pair[0] - self.x0) / self.cell - 0.5).ceil().max(0.0)) as usize;
                let i1 = ((((pair[1] - self.x0) / self.cell - 0.5).floor() + 1.0).max(0.0) as usize)
                    .min(self.nx);
                for i in i0..i1 {
                    let c = &mut self.data[j * self.nx + i];
                    if keep(*c) {
                        *c = v;
                    }
                }
            }
        }
    }

    /// Paint a polyline `half_width` either side.
    fn stroke(&mut self, a: P2, b: P2, half_width: f64, v: T) {
        let len = (b[0] - a[0]).hypot(b[1] - a[1]);
        let steps = (len / (self.cell * 0.5)).ceil().max(1.0) as usize;
        let r = (half_width / self.cell).ceil() as i64;
        for s in 0..=steps {
            let f = s as f64 / steps as f64;
            let (x, y) = (a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f);
            let ci = ((x - self.x0) / self.cell).floor() as i64;
            let cj = ((y - self.y0) / self.cell).floor() as i64;
            for dj in -r..=r {
                for di in -r..=r {
                    let (i, j) = (ci + di, cj + dj);
                    if i < 0 || j < 0 || i >= self.nx as i64 || j >= self.ny as i64 {
                        continue;
                    }
                    let cx = self.x0 + (i as f64 + 0.5) * self.cell;
                    let cy = self.y0 + (j as f64 + 0.5) * self.cell;
                    if dist_to_segment([cx, cy], a, b) <= half_width {
                        self.data[j as usize * self.nx + i as usize] = v;
                    }
                }
            }
        }
    }
}

/// A road or footpath: a polyline over the shared vertices.
pub struct Way {
    pub pts: Vec<P2>,
    /// Vertex ids, parallel to `pts` (ways join where they share one).
    pub nodes: Vec<u32>,
    /// Cumulative length at each point.
    pub cum: Vec<f64>,
    pub oneway: bool,
    pub lanes: u32,
    pub speed: f64,
    pub weight: f64,
    pub motorway: bool,
    /// Footpath: how far to the side people walk (sidewalks beside a road).
    pub side_m: f64,
}

impl Way {
    fn new(nodes: &[u32], vertices: &[P2]) -> Way {
        let pts: Vec<P2> = nodes.iter().map(|&n| vertices[n as usize]).collect();
        let mut cum = Vec::with_capacity(pts.len());
        let mut acc = 0.0;
        for (i, p) in pts.iter().enumerate() {
            if i > 0 {
                acc += (p[0] - pts[i - 1][0]).hypot(p[1] - pts[i - 1][1]);
            }
            cum.push(acc);
        }
        Way {
            pts,
            nodes: nodes.to_vec(),
            cum,
            oneway: false,
            lanes: 1,
            speed: 1.4,
            weight: 1.0,
            motorway: false,
            side_m: 0.4,
        }
    }

    pub fn len(&self) -> f64 {
        *self.cum.last().unwrap_or(&0.0)
    }

    /// Point and unit direction at distance `s` along the way.
    pub fn at(&self, s: f64) -> (P2, P2) {
        let s = s.clamp(0.0, self.len());
        let k = match self.cum.binary_search_by(|c| c.total_cmp(&s)) {
            Ok(k) => k.min(self.pts.len() - 2),
            Err(k) => k.saturating_sub(1).min(self.pts.len() - 2),
        };
        let (a, b) = (self.pts[k], self.pts[k + 1]);
        let seg = (self.cum[k + 1] - self.cum[k]).max(1e-9);
        let f = (s - self.cum[k]) / seg;
        let dir = [(b[0] - a[0]) / seg, (b[1] - a[1]) / seg];
        ([a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f], dir)
    }
}

/// Ways joined at shared vertices.
pub struct Network {
    pub ways: Vec<Way>,
    /// vertex id → (way, index of the vertex in the way)
    pub at_node: HashMap<u32, Vec<(u32, u32)>>,
}

impl Network {
    fn new(ways: Vec<Way>) -> Network {
        let mut at_node: HashMap<u32, Vec<(u32, u32)>> = HashMap::new();
        for (w, way) in ways.iter().enumerate() {
            for (k, &n) in way.nodes.iter().enumerate() {
                at_node.entry(n).or_default().push((w as u32, k as u32));
            }
        }
        Network { ways, at_node }
    }
}

pub struct Scenario {
    pub name: String,
    pub credits: String,
    pub lat0: f64,
    pub lon0: f64,
    pub kx: f64,
    pub ky: f64,
    /// The survey area (local metres, closed ring).
    pub area: Vec<P2>,
    pub heights: Grid<u8>,
    /// The tallest building, metres (bounds the line-of-sight march).
    pub tallest_m: f64,
    pub surface: Grid<u8>,
    pub roads: Network,
    pub walks: Network,
    /// The rail line, end to end.
    pub rail: Way,
    pub station: Option<P2>,
    /// Warm rooftop sources: (position, roof height, building footprint area).
    pub roofs: Vec<(P2, f64, f64)>,
    pub beaches: Vec<Vec<P2>>,
    pub parking: Vec<Vec<P2>>,
    pub pois: Vec<(String, P2)>,
}

impl Scenario {
    /// Load the embedded scenario and build the rasters and networks.
    pub fn load() -> Result<Scenario> {
        let mut json = Vec::new();
        flate2::read::GzDecoder::new(SCENARIO_GZ)
            .read_to_end(&mut json)
            .context("gunzip hawkeye/scenario.json.gz")?;
        let f: File = serde_json::from_slice(&json).context("parse hawkeye/scenario.json.gz")?;
        drop(json);

        let (mut x0, mut y0, mut x1, mut y1) =
            (f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY);
        for p in &f.area {
            x0 = x0.min(p[0]);
            y0 = y0.min(p[1]);
            x1 = x1.max(p[0]);
            y1 = y1.max(p[1]);
        }
        let (x0, y0, x1, y1) = (x0 - MARGIN_M, y0 - MARGIN_M, x1 + MARGIN_M, y1 + MARGIN_M);

        // Surfaces, painted bottom-up: water, sand, grass, parking, roads, roofs.
        let mut surface: Grid<u8> = Grid::new(x0, y0, x1, y1, SURFACE_CELL_M);
        let any = |_: u8| true;
        for w in &f.water {
            match w.kind.as_str() {
                "ocean" => surface.fill(&w.ring, Surface::Ocean as u8, any),
                "fountain" => {}
                _ => surface.fill(&w.ring, Surface::Lagoon as u8, any),
            }
        }
        let on_land = |c: u8| c != Surface::Ocean as u8 && c != Surface::Lagoon as u8;
        for b in &f.beaches {
            surface.fill(&b.ring, Surface::Sand as u8, any);
        }
        for p in &f.parks {
            surface.fill(&p.ring, Surface::Grass as u8, on_land);
        }
        for p in &f.parking {
            surface.fill(&p.ring, Surface::Parking as u8, on_land);
        }
        for r in &f.roads {
            let lanes = if r.oneway { r.lanes } else { r.lanes.max(1) * 2 };
            let half = (lanes as f64 * 3.5 / 2.0).max(2.5);
            for pair in r.nodes.windows(2) {
                let (a, b) = (f.vertices[pair[0] as usize], f.vertices[pair[1] as usize]);
                surface.stroke(a, b, half, Surface::Road as u8);
            }
        }

        let mut heights: Grid<u8> = Grid::new(x0, y0, x1, y1, HEIGHT_CELL_M);
        let mut roofs = Vec::new();
        let mut tallest_m: f64 = 0.0;
        for b in &f.buildings {
            tallest_m = tallest_m.max(b.h);
            let h = ((b.h as f32 / HEIGHT_UNIT_M).round()).clamp(1.0, 255.0) as u8;
            heights.fill(&b.ring, h, |c| c < h);
            surface.fill(&b.ring, Surface::Roof as u8, any);
            let area = ring_area(&b.ring);
            if area >= 400.0 {
                roofs.push((ring_centroid(&b.ring), b.h, area));
            }
        }

        // Vehicles drive the roads in the survey area; people walk the footpaths
        // and beside roads with sidewalks (walk areas — plazas — are outlines,
        // walked as loops). The OpenStreetMap fetch box is larger than the strip.
        let in_area = |nodes: &[u32]| {
            nodes.len() >= 2 && point_in_ring(f.vertices[nodes[nodes.len() / 2] as usize], &f.area)
        };
        // Trails mapped through the lagoons' marshes run inside the water
        // polygons: keep walkers on land (out on the water at night is an anomaly).
        let over_water = |nodes: &[u32]| {
            let wet = nodes
                .iter()
                .filter(|&&n| {
                    let c = surface.get(f.vertices[n as usize][0], f.vertices[n as usize][1]);
                    c == Surface::Lagoon as u8 || c == Surface::Ocean as u8
                })
                .count();
            wet * 3 > nodes.len()
        };
        let roads = Network::new(
            f.roads
                .iter()
                .filter(|r| in_area(&r.nodes))
                .map(|r| {
                    let mut w = Way::new(&r.nodes, &f.vertices);
                    w.oneway = r.oneway;
                    w.lanes = r.lanes.max(1);
                    w.speed = r.speed.max(3.0);
                    w.weight = r.weight.max(0.05);
                    w.motorway = r.class == "motorway" || r.class == "trunk";
                    w
                })
                .collect(),
        );
        let walks = Network::new(
            f.walks
                .iter()
                .filter(|w| in_area(&w.nodes) && !over_water(&w.nodes))
                .map(|w| {
                    let mut way = Way::new(&w.nodes, &f.vertices);
                    way.weight = if w.area { 2.0 } else { 1.0 };
                    way
                })
                .chain(f.roads.iter().filter(|r| r.sidewalk && in_area(&r.nodes) && !over_water(&r.nodes)).map(|r| {
                    let mut way = Way::new(&r.nodes, &f.vertices);
                    way.weight = 0.7;
                    let lanes = r.lanes.max(1) * if r.oneway { 1 } else { 2 };
                    way.side_m = lanes as f64 * 3.5 / 2.0 + 2.0;
                    way
                }))
                .collect(),
        );

        let rail = rail_line(&f.rail, &f.vertices).context("scenario has no rail line")?;
        let station = f.stations.first().map(|s| ring_centroid(&s.ring));

        Ok(Scenario {
            name: f.name,
            credits: f.credits,
            lat0: f.origin.lat,
            lon0: f.origin.lon,
            kx: f.kx,
            ky: f.ky,
            area: f.area,
            heights,
            tallest_m,
            surface,
            roads,
            walks,
            rail,
            station,
            roofs,
            beaches: f.beaches.into_iter().map(|b| b.ring).collect(),
            parking: f.parking.into_iter().map(|p| p.ring).collect(),
            pois: f.pois.into_iter().map(|p| (p.kind, p.p)).collect(),
        })
    }

    /// Local metres → (lat, lon).
    #[inline]
    pub fn to_latlon(&self, p: P2) -> (f64, f64) {
        (self.lat0 + p[1] / self.ky, self.lon0 + p[0] / self.kx)
    }

    /// (lat, lon) → local metres.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn to_local(&self, lat: f64, lon: f64) -> P2 {
        [(lon - self.lon0) * self.kx, (lat - self.lat0) * self.ky]
    }

    pub fn surface_at(&self, p: P2) -> Surface {
        Surface::from_u8(self.surface.get(p[0], p[1]))
    }

    /// Building height at `p`, metres (0 = open ground).
    #[inline]
    pub fn height_at(&self, x: f64, y: f64) -> f32 {
        self.heights.get(x, y) as f32 * HEIGHT_UNIT_M
    }

    /// Is the straight line from a heat source at `p` (height `z`) to a drone at
    /// `d` (height `h`) clear of buildings? Marched at half the raster cell until
    /// the line is above the tallest building it could meet.
    pub fn line_of_sight(&self, p: P2, z: f64, d: P2, h: f64) -> bool {
        let (dx, dy) = (d[0] - p[0], d[1] - p[1]);
        let dist = dx.hypot(dy);
        if dist < 0.5 || h <= z {
            return true;
        }
        let climb = (h - z) / dist; // metres up per metre across
        let reach = ((self.tallest_m - z) / climb).min(dist);
        let step = HEIGHT_CELL_M * 0.5;
        let (ux, uy) = (dx / dist, dy / dist);
        let mut s = step;
        while s <= reach {
            if self.height_at(p[0] + ux * s, p[1] + uy * s) as f64 > z + climb * s {
                return false;
            }
            s += step;
        }
        true
    }
}

/// The rail line as one polyline: the shortest path between the two rail ends
/// farthest apart (sidings and double track drop out).
fn rail_line(rail: &[NodesIn], vertices: &[P2]) -> Option<Way> {
    let mut adj: HashMap<u32, Vec<(u32, f64)>> = HashMap::new();
    for r in rail {
        for pair in r.nodes.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let d = dist(vertices[a as usize], vertices[b as usize]);
            adj.entry(a).or_default().push((b, d));
            adj.entry(b).or_default().push((a, d));
        }
    }
    let ends: Vec<u32> = adj.iter().filter(|(_, v)| v.len() == 1).map(|(&k, _)| k).collect();
    let (mut a, mut b, mut best) = (0, 0, -1.0);
    for (i, &p) in ends.iter().enumerate() {
        for &q in &ends[i + 1..] {
            let d = dist(vertices[p as usize], vertices[q as usize]);
            if d > best {
                (a, b, best) = (p, q, d);
            }
        }
    }
    if best < 0.0 {
        return None;
    }
    // Dijkstra from a to b.
    #[derive(PartialEq)]
    struct Item(f64, u32);
    impl Eq for Item {}
    impl PartialOrd for Item {
        fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(o))
        }
    }
    impl Ord for Item {
        fn cmp(&self, o: &Self) -> std::cmp::Ordering {
            o.0.total_cmp(&self.0)
        }
    }
    let mut best_d: HashMap<u32, f64> = HashMap::new();
    let mut prev: HashMap<u32, u32> = HashMap::new();
    let mut heap = BinaryHeap::new();
    best_d.insert(a, 0.0);
    heap.push(Item(0.0, a));
    while let Some(Item(d, n)) = heap.pop() {
        if n == b {
            break;
        }
        if d > *best_d.get(&n).unwrap_or(&f64::INFINITY) {
            continue;
        }
        for &(m, w) in &adj[&n] {
            let nd = d + w;
            if nd < *best_d.get(&m).unwrap_or(&f64::INFINITY) {
                best_d.insert(m, nd);
                prev.insert(m, n);
                heap.push(Item(nd, m));
            }
        }
    }
    let mut path = vec![b];
    while let Some(&p) = prev.get(path.last()?) {
        path.push(p);
    }
    if *path.last()? != a {
        return None;
    }
    path.reverse();
    // North end first.
    if vertices[path[0] as usize][1] < vertices[*path.last()? as usize][1] {
        path.reverse();
    }
    Some(Way::new(&path, vertices))
}

pub fn dist(a: P2, b: P2) -> f64 {
    (a[0] - b[0]).hypot(a[1] - b[1])
}

pub fn dist_to_segment(p: P2, a: P2, b: P2) -> f64 {
    let (vx, vy) = (b[0] - a[0], b[1] - a[1]);
    let l2 = vx * vx + vy * vy;
    let t = if l2 > 0.0 { (((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / l2).clamp(0.0, 1.0) } else { 0.0 };
    (p[0] - a[0] - t * vx).hypot(p[1] - a[1] - t * vy)
}

pub fn ring_area(ring: &[P2]) -> f64 {
    let mut s = 0.0;
    for k in 0..ring.len() {
        let (a, b) = (ring[k], ring[(k + 1) % ring.len()]);
        s += a[0] * b[1] - b[0] * a[1];
    }
    (s / 2.0).abs()
}

pub fn ring_centroid(ring: &[P2]) -> P2 {
    let n = ring.len().max(1) as f64;
    let (sx, sy) = ring.iter().fold((0.0, 0.0), |(x, y), p| (x + p[0], y + p[1]));
    [sx / n, sy / n]
}

pub fn point_in_ring(p: P2, ring: &[P2]) -> bool {
    let mut inside = false;
    let n = ring.len();
    let mut j = n.wrapping_sub(1);
    for i in 0..n {
        let (a, b) = (ring[i], ring[j]);
        if (a[1] > p[1]) != (b[1] > p[1]) && p[0] < (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0] {
            inside = !inside;
        }
        j = i;
    }
    inside
}
