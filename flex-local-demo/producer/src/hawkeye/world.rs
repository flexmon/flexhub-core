//! Everything warm the swarm can see, stepped once a second.
//!
//! - **People** walk the footpaths and sidewalks (busiest in the village in the
//!   evening), stand outside restaurants and bars, lie on and wander the beaches by
//!   day, and surf at dawn and through the day. How many are out follows the time
//!   of day (clock.rs); the rest are indoors, out of sight.
//! - **Vehicles** drive the road network, I-5 always busy, town streets with the
//!   rush hours; **parked vehicles** cool down in the parking lots after they
//!   arrive.
//! - **Rooftop units** — HVAC and kitchen exhausts on the larger buildings: warm,
//!   static, at roof height (clutter the triangulation has to place in 3D).
//! - **Trains** run the coast line on a timetable (none in the small hours) and
//!   stop at Carlsbad Village; each car is a warm source.
//! - **Scripted anomalies**, once per scenario day: a dumpster fire that grows,
//!   a vehicle stopped on the I-5 shoulder, a person walking the rail corridor at
//!   night, a crowd forming on the beach after midnight, a swimmer in the water at
//!   night.
//!
//! Heat is the contrast with the ground underneath at that moment (`delta_c`), so
//! people stand out at night and fade — even turn colder than the asphalt — in the
//! afternoon.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::clock::{self, in_window, into_window, Clock, Moment};
use super::hash01;
use super::scenario::{dist, point_in_ring, Network, Scenario, Surface, Way, P2};

const PERSON_C: f64 = 30.0;
const PERSON_M2: f64 = 0.6;
const ENGINE_C: f64 = 75.0;
const VEHICLE_M2: f64 = 3.5;
/// Seconds between trains (real time), alternating direction.
const TRAIN_HEADWAY_S: f64 = 360.0;
const TRAIN_SPEED_MS: f64 = 22.0;
const TRAIN_DWELL_S: f64 = 40.0;
const TRAIN_CARS: usize = 6; // locomotive + 5
const CAR_M: f64 = 25.0;
/// No passenger trains in the small hours (scenario time).
const TRAIN_QUIET_HOURS: (f64, f64) = (0.5, 4.5);

pub const FIRE_HOURS: (f64, f64) = (19.75, 21.25);
pub const I5_STOP_HOURS: (f64, f64) = (21.0, 22.5);
pub const RAIL_WALKER_HOURS: (f64, f64) = (23.0, 1.5);
pub const BEACH_CROWD_HOURS: (f64, f64) = (0.5, 2.5);
pub const SWIMMER_HOURS: (f64, f64) = (2.0, 3.5);
const CROWD_SIZE: u32 = 30;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Class {
    Person,
    Vehicle,
    ParkedVehicle,
    Train,
    Fire,
    Hvac,
}

impl Class {
    pub fn as_str(self) -> &'static str {
        match self {
            Class::Person => "person",
            Class::Vehicle => "vehicle",
            Class::ParkedVehicle => "parked_vehicle",
            Class::Train => "train",
            Class::Fire => "fire",
            Class::Hvac => "hvac",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum SourceId {
    Person(u32),
    Vehicle(u32),
    Parked(u32),
    Hvac(u32),
    Train(u32, u8),
    Scripted(u32),
}

impl std::fmt::Display for SourceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SourceId::Person(i) => write!(f, "p-{i:05}"),
            SourceId::Vehicle(i) => write!(f, "v-{i:04}"),
            SourceId::Parked(i) => write!(f, "pk-{i:04}"),
            SourceId::Hvac(i) => write!(f, "hv-{i:04}"),
            SourceId::Train(n, c) => write!(f, "train-{n}-{c}"),
            SourceId::Scripted(i) => write!(f, "x-{i:03}"),
        }
    }
}

/// A warm thing at one second.
#[derive(Clone, Copy, Debug)]
pub struct Source {
    pub id: SourceId,
    pub class: Class,
    pub pos: P2,
    /// Height above the ground, metres.
    pub z: f64,
    pub heading_deg: f64,
    pub speed: f64,
    /// Contrast with the ground underneath, °C.
    pub delta_c: f64,
    pub area_m2: f64,
    pub anomaly: &'static str,
}

/// Something moving along a network: way, distance along it, direction.
#[derive(Clone, Copy)]
struct Mover {
    way: u32,
    s: f64,
    dir: f64,
    speed: f64,
    /// Offset to the right of travel, metres (lane, sidewalk side).
    offset: f64,
    seed: u64,
}

#[derive(Clone, Copy)]
enum PersonKind {
    Town(Mover),
    /// Standing near a point (venues, sunbathers), or wandering round it.
    Around { anchor: P2, radius: f64, beach: bool },
    Surfer { anchor: P2 },
}

struct Person {
    kind: PersonKind,
    seed: u64,
    temp_c: f64,
}

struct Rooftop {
    pos: P2,
    z: f64,
    kitchen: bool,
    seed: u64,
}

/// Where the scripted anomalies happen (chosen from the scenario at startup).
struct Script {
    fire: P2,
    i5_stop: (P2, f64),
    rail_walker_s: f64,
    crowd: P2,
    swimmer: P2,
    coast_dir: P2,
}

pub struct World {
    people: Vec<Person>,
    vehicles: Vec<Mover>,
    parked: Vec<P2>,
    rooftops: Vec<Rooftop>,
    /// Cumulative spawn weights over the road network (re-entry at dead ends).
    road_w: Vec<f64>,
    script: Script,
    clock: Clock,
    rng: StdRng,
    /// The warm things out this second.
    pub sources: Vec<Source>,
}

impl World {
    pub fn new(sc: &Scenario, people: usize, vehicles: usize, clock: Clock, seed: u64) -> World {
        let mut rng = StdRng::seed_from_u64(seed ^ 0x5EED_F57A);
        let town_w = spawn_weights(&sc.walks, |w| w.weight * w.len() * (1.0 + 8.0 * near_poi(sc, w)));
        let road_w = spawn_weights(&sc.roads, |w| w.weight * w.len() * if w.motorway { 3.0 } else { 1.0 });

        let venues: Vec<P2> = sc.pois.iter().map(|(_, p)| *p).collect();
        let n_venue = if venues.is_empty() { 0 } else { people * 12 / 100 };
        let n_beach = people * 20 / 100;
        let n_surf = people * 8 / 100;
        let n_town = people - n_venue - n_beach - n_surf;
        let mut ps = Vec::with_capacity(people);
        for _ in 0..n_town {
            let mut m = spawn_mover(&sc.walks, &town_w, &mut rng, |_, rng| rng.gen_range(1.0..1.6));
            let w = &sc.walks.ways[m.way as usize];
            let side = if hash01(m.seed, 12) < 0.5 { 1.0 } else { -1.0 };
            m.offset = side * (w.side_m + 1.2 * hash01(m.seed, 13));
            ps.push(Person { kind: PersonKind::Town(m), seed: rng.gen(), temp_c: PERSON_C + rng.gen_range(-2.0..2.0) });
        }
        for _ in 0..n_venue {
            // Outside the venue (its point is usually the building itself): the
            // first open ground found around it.
            let v = venues[rng.gen_range(0..venues.len())];
            let mut anchor = v;
            for k in 0..40 {
                let r = 3.0 + k as f64 * 0.6;
                let a = rng.gen_range(0.0..std::f64::consts::TAU);
                let p = [v[0] + r * a.cos(), v[1] + r * a.sin()];
                if sc.height_at(p[0], p[1]) == 0.0 && sc.height_at(p[0] + 2.0, p[1]) == 0.0
                    && sc.height_at(p[0] - 2.0, p[1]) == 0.0 && sc.height_at(p[0], p[1] + 2.0) == 0.0
                    && sc.height_at(p[0], p[1] - 2.0) == 0.0
                {
                    anchor = p;
                    break;
                }
            }
            ps.push(Person {
                kind: PersonKind::Around { anchor, radius: 1.5, beach: false },
                seed: rng.gen(),
                temp_c: PERSON_C + rng.gen_range(-2.0..2.0),
            });
        }
        for _ in 0..n_beach {
            let ring = &sc.beaches[rng.gen_range(0..sc.beaches.len())];
            let anchor = sample_in_ring(ring, &mut rng);
            let radius = if rng.gen_bool(0.7) { 1.0 } else { 40.0 };
            ps.push(Person {
                kind: PersonKind::Around { anchor, radius, beach: true },
                seed: rng.gen(),
                temp_c: PERSON_C + rng.gen_range(-2.0..2.0),
            });
        }
        for _ in 0..n_surf {
            ps.push(Person {
                kind: PersonKind::Surfer { anchor: sample_surf(sc, &mut rng) },
                seed: rng.gen(),
                temp_c: 28.0,
            });
        }

        let vs = (0..vehicles)
            .map(|_| {
                let mut m = spawn_mover(&sc.roads, &road_w, &mut rng, |w, rng| w.speed * rng.gen_range(0.85..1.1));
                m.offset = lane_offset(&sc.roads.ways[m.way as usize], m.seed);
                m
            })
            .collect();

        let parked = (0..vehicles * 3 / 8)
            .map(|_| sample_in_ring(&sc.parking[rng.gen_range(0..sc.parking.len())], &mut rng))
            .collect();

        let food: Vec<P2> = sc
            .pois
            .iter()
            .filter(|(k, _)| matches!(k.as_str(), "restaurant" | "fast_food" | "cafe" | "pub" | "bar"))
            .map(|(_, p)| *p)
            .collect();
        let rooftops = sc
            .roofs
            .iter()
            .filter_map(|&(c, h, _)| {
                let seed: u64 = rng.gen();
                if hash01(seed, 1) > 0.45 {
                    return None;
                }
                let pos = [c[0] + rng.gen_range(-5.0..5.0), c[1] + rng.gen_range(-5.0..5.0)];
                // On the roof (a concave footprint's centroid can miss it).
                (sc.height_at(pos[0], pos[1]) > 0.0).then(|| Rooftop {
                    pos,
                    z: h + 1.0,
                    kitchen: food.iter().any(|f| dist(*f, pos) < 40.0),
                    seed,
                })
            })
            .take(700)
            .collect();

        let script = place_script(sc);
        World { people: ps, vehicles: vs, parked, rooftops, road_w, script, clock, rng, sources: Vec::new() }
    }

    /// Advance to second `ts` and list what is out.
    pub fn step(&mut self, sc: &Scenario, m: &Moment) {
        let t = (m.ts - self.clock.start_ts) as f64;
        self.sources.clear();
        let bg = |p: P2| m.surface_c(sc.surface_at(p));

        let town = clock::town_activity(m.hour);
        let beach = clock::beach_activity(m.hour);
        let surf = clock::surf_activity(m.hour);
        let venue = clock::venue_activity(m.hour);
        for (i, p) in self.people.iter_mut().enumerate() {
            let (out, pos, heading, speed) = match &mut p.kind {
                PersonKind::Town(mv) => {
                    advance(mv, &sc.walks, None, &mut self.rng);
                    let (pos, h) = place(mv, &sc.walks);
                    (hash01(p.seed, 7) < town, pos, h, mv.speed)
                }
                PersonKind::Around { anchor, radius, beach: on_beach } => {
                    let r = *radius;
                    let ph = hash01(p.seed, 3) * std::f64::consts::TAU;
                    let w = if r > 5.0 { 0.3 / r } else { 0.05 };
                    let pos = [anchor[0] + r * (w * t + ph).cos(), anchor[1] + r * (0.7 * w * t + 2.0 * ph).sin()];
                    let act = if *on_beach { beach } else { venue };
                    (hash01(p.seed, 7) < act, pos, 0.0, if r > 5.0 { 0.3 } else { 0.0 })
                }
                PersonKind::Surfer { anchor } => {
                    let ph = hash01(p.seed, 3) * std::f64::consts::TAU;
                    let pos = [anchor[0] + 3.0 * (0.05 * t + ph).sin(), anchor[1] + 4.0 * (0.03 * t + ph).cos()];
                    (hash01(p.seed, 7) < surf, pos, 0.0, 0.0)
                }
            };
            if out {
                // A surfer on a board shows head, torso and arms above the water.
                let area = if matches!(p.kind, PersonKind::Surfer { .. }) { 0.5 } else { PERSON_M2 };
                self.sources.push(Source {
                    id: SourceId::Person(i as u32),
                    class: Class::Person,
                    pos,
                    z: 1.2,
                    heading_deg: heading,
                    speed,
                    delta_c: p.temp_c - bg(pos),
                    area_m2: area,
                    anomaly: "",
                });
            }
        }

        let traffic = clock::traffic(m.hour);
        for (i, v) in self.vehicles.iter_mut().enumerate() {
            advance(v, &sc.roads, Some(&self.road_w), &mut self.rng);
            let share = if sc.roads.ways[v.way as usize].motorway { traffic.max(0.35) } else { traffic };
            if hash01(v.seed, 7) < share {
                let (pos, heading) = place(v, &sc.roads);
                self.sources.push(Source {
                    id: SourceId::Vehicle(i as u32),
                    class: Class::Vehicle,
                    pos,
                    z: 1.0,
                    heading_deg: heading,
                    speed: v.speed,
                    delta_c: ENGINE_C - bg(pos),
                    area_m2: VEHICLE_M2,
                    anomaly: "",
                });
            }
        }

        // Parked cars: in each scenario hour a car may arrive at a hashed minute;
        // it cools from +40 °C over ≈ 20 scenario minutes.
        for (i, &pos) in self.parked.iter().enumerate() {
            let seed = i as u64 * 7919;
            let hour = m.hour.floor();
            let mut age_h = f64::INFINITY;
            for back in 0..2 {
                let h = (hour - back as f64).rem_euclid(24.0);
                let key = (h as u64) * 31 + 5;
                if hash01(seed, key) < 0.6 * clock::traffic(h) {
                    let arrive = h + hash01(seed, key + 1);
                    let age = (m.hour - arrive).rem_euclid(24.0);
                    if age < 2.0 {
                        age_h = age_h.min(age);
                    }
                }
            }
            let excess = 40.0 * (-age_h * 60.0 / 20.0).exp();
            if excess > 1.5 {
                self.sources.push(Source {
                    id: SourceId::Parked(i as u32),
                    class: Class::ParkedVehicle,
                    pos,
                    z: 1.0,
                    heading_deg: 0.0,
                    speed: 0.0,
                    delta_c: excess,
                    area_m2: VEHICLE_M2,
                    anomaly: "",
                });
            }
        }

        let day = (7.0..22.0).contains(&m.hour);
        let meals = (11.0..14.0).contains(&m.hour) || (17.0..22.0).contains(&m.hour);
        for (i, r) in self.rooftops.iter().enumerate() {
            let temp = if r.kitchen && meals {
                60.0
            } else if day {
                45.0
            } else if hash01(r.seed, 2) < 0.5 {
                30.0
            } else {
                continue; // off for the night
            };
            self.sources.push(Source {
                id: SourceId::Hvac(i as u32),
                class: Class::Hvac,
                pos: r.pos,
                z: r.z,
                heading_deg: 0.0,
                speed: 0.0,
                delta_c: temp - m.surface_c(Surface::Roof),
                area_m2: 1.5,
                anomaly: "",
            });
        }

        self.trains(sc, m, t);
        self.scripted(sc, m);
        // Only what is inside the survey area (the networks reach a little past it).
        self.sources.retain(|s| point_in_ring(s.pos, &sc.area));
    }

    /// Trains: one every TRAIN_HEADWAY_S, alternating from the north and south
    /// ends, stopping at the station.
    fn trains(&mut self, sc: &Scenario, m: &Moment, t: f64) {
        let rail = &sc.rail;
        let len = rail.len();
        let station_s = sc.station.map(|st| nearest_s(rail, st));
        let run_s = len / TRAIN_SPEED_MS + TRAIN_DWELL_S + CAR_M * TRAIN_CARS as f64 / TRAIN_SPEED_MS;
        let newest = (t / TRAIN_HEADWAY_S).floor() as i64;
        let oldest = ((t - run_s) / TRAIN_HEADWAY_S).floor() as i64;
        for n in oldest.max(0)..=newest {
            let dep = n as f64 * TRAIN_HEADWAY_S;
            let dep_hour = self.clock.hour_at(self.clock.start_ts + dep as i64);
            if in_window(dep_hour, TRAIN_QUIET_HOURS) {
                continue;
            }
            let southbound = n % 2 == 0;
            let elapsed = t - dep;
            // Distance travelled by the head, with a dwell at the station.
            let stop = station_s.map(|s| if southbound { s } else { len - s });
            let d = match stop {
                Some(stop) if elapsed * TRAIN_SPEED_MS > stop => {
                    let arrive = stop / TRAIN_SPEED_MS;
                    if elapsed < arrive + TRAIN_DWELL_S {
                        stop
                    } else {
                        stop + (elapsed - arrive - TRAIN_DWELL_S) * TRAIN_SPEED_MS
                    }
                }
                _ => elapsed * TRAIN_SPEED_MS,
            };
            let moving = !matches!(stop, Some(s) if (d - s).abs() < 1e-6);
            for car in 0..TRAIN_CARS {
                let along = d - car as f64 * CAR_M - CAR_M / 2.0;
                if along < 0.0 || along > len {
                    continue;
                }
                let s = if southbound { along } else { len - along };
                let (pos, dir) = rail.at(s);
                let dir = if southbound { dir } else { [-dir[0], -dir[1]] };
                let loco = car == 0;
                let temp = if loco { ENGINE_C } else { 32.0 };
                self.sources.push(Source {
                    id: SourceId::Train(n as u32, car as u8),
                    class: Class::Train,
                    pos,
                    z: 4.0,
                    heading_deg: bearing(dir),
                    speed: if moving { TRAIN_SPEED_MS } else { 0.0 },
                    delta_c: temp - m.surface_c(Surface::Ground),
                    area_m2: if loco { 30.0 } else { 60.0 },
                    anomaly: "",
                });
            }
        }
    }

    fn scripted(&mut self, sc: &Scenario, m: &Moment) {
        let sph = self.clock.cycle_s / 24.0; // real seconds per scenario hour
        let s = &self.script;
        let bg = |p: P2| m.surface_c(sc.surface_at(p));

        if in_window(m.hour, FIRE_HOURS) {
            let e = into_window(m.hour, FIRE_HOURS) / (FIRE_HOURS.1 - FIRE_HOURS.0);
            let area = if e < 0.6 { 0.5 + 11.5 * e / 0.6 } else if e < 0.8 { 12.0 } else { 12.0 * (1.0 - e) / 0.2 };
            self.sources.push(scripted(0, Class::Fire, s.fire, 1.5, 0.0, 0.0, 350.0 - bg(s.fire), area.max(0.3), "dumpster_fire"));
        }
        if in_window(m.hour, I5_STOP_HOURS) {
            let (p, heading) = s.i5_stop;
            let e = into_window(m.hour, I5_STOP_HOURS) / (I5_STOP_HOURS.1 - I5_STOP_HOURS.0);
            self.sources.push(scripted(1, Class::Vehicle, p, 1.0, heading, 0.0, 70.0 - 25.0 * e - bg(p), VEHICLE_M2, "stopped_on_i5"));
        }
        if in_window(m.hour, RAIL_WALKER_HOURS) {
            let walked = into_window(m.hour, RAIL_WALKER_HOURS) * sph * 1.3;
            let (c, dir) = sc.rail.at(s.rail_walker_s + walked);
            let p = [c[0] + 2.5 * dir[1], c[1] - 2.5 * dir[0]];
            self.sources.push(scripted(2, Class::Person, p, 1.2, bearing(dir), 1.3, PERSON_C - bg(p), PERSON_M2, "rail_walker"));
        }
        if in_window(m.hour, BEACH_CROWD_HOURS) {
            let e = into_window(m.hour, BEACH_CROWD_HOURS) / (BEACH_CROWD_HOURS.1 - BEACH_CROWD_HOURS.0);
            // Gathers over the first quarter, disperses over the last.
            let present = ((e / 0.25).min((1.0 - e) / 0.25).min(1.0) * CROWD_SIZE as f64).ceil() as u32;
            let t = m.ts as f64;
            for k in 0..present {
                let ph = hash01(99, k as u64) * std::f64::consts::TAU;
                let r = 4.0 + 16.0 * hash01(98, k as u64);
                let p = [s.crowd[0] + r * (0.02 * t + ph).cos(), s.crowd[1] + r * (0.017 * t + ph).sin()];
                self.sources.push(scripted(10 + k, Class::Person, p, 1.2, 0.0, 0.3, PERSON_C - bg(p), PERSON_M2, "beach_crowd"));
            }
        }
        if in_window(m.hour, SWIMMER_HOURS) {
            let drift = into_window(m.hour, SWIMMER_HOURS) * sph * 0.3;
            let p = [s.swimmer[0] + s.coast_dir[0] * drift, s.swimmer[1] + s.coast_dir[1] * drift];
            // Head, shoulders and arms, and the warm wake of a swimmer.
            self.sources.push(scripted(3, Class::Person, p, 0.2, bearing(s.coast_dir), 0.3, 28.0 - bg(p), 0.4, "night_swimmer"));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn scripted(id: u32, class: Class, pos: P2, z: f64, heading_deg: f64, speed: f64, delta_c: f64, area_m2: f64, anomaly: &'static str) -> Source {
    Source { id: SourceId::Scripted(id), class, pos, z, heading_deg, speed, delta_c, area_m2, anomaly }
}

/// Pick the scripted anomalies' places: around Carlsbad Village.
fn place_script(sc: &Scenario) -> Script {
    let village = sc.station.unwrap_or([0.0, 0.0]);
    // Dumpster fire: the parking lot nearest the station.
    let fire = sc
        .parking
        .iter()
        .map(|r| super::scenario::ring_centroid(r))
        .filter(|p| sc.height_at(p[0], p[1]) == 0.0)
        .min_by(|a, b| dist(*a, village).total_cmp(&dist(*b, village)))
        .unwrap_or(village);
    // Stopped vehicle: the I-5 point nearest the village, on the right shoulder.
    let mut i5 = ([0.0, 0.0], 0.0, f64::INFINITY);
    for w in sc.roads.ways.iter().filter(|w| w.motorway) {
        let s = nearest_s(w, village);
        let (p, dir) = w.at(s);
        let d = dist(p, village);
        if d < i5.2 {
            let shoulder = 0.5 * w.lanes as f64 * 3.5 + 3.0;
            i5 = ([p[0] + shoulder * dir[1], p[1] - shoulder * dir[0]], bearing(dir), d);
        }
    }
    // Rail walker: on a quiet stretch 1.2 km north of the station (away from its
    // platforms and the village crossings), walking south.
    let rail_walker_s = (nearest_s(&sc.rail, village) - 1200.0).max(0.0);
    // Beach crowd: open sand nearest the village (no building within 25 m); the
    // swimmer offshore of it.
    let mut rng = StdRng::seed_from_u64(7);
    let open_sand = |p: P2| {
        sc.surface_at(p) == Surface::Sand
            && (-5..=5).all(|i| (-5..=5).all(|j| sc.height_at(p[0] + 5.0 * i as f64, p[1] + 5.0 * j as f64) == 0.0))
    };
    let mut crowd = village;
    let mut best = f64::INFINITY;
    for ring in &sc.beaches {
        for _ in 0..400 {
            let p = sample_in_ring(ring, &mut rng);
            if dist(p, village) < best && open_sand(p) {
                best = dist(p, village);
                crowd = p;
            }
        }
    }
    // Seaward = toward the ocean: step west until the surface is ocean, then on.
    let mut swimmer = crowd;
    for _ in 0..200 {
        if sc.surface_at(swimmer) == Surface::Ocean {
            break;
        }
        swimmer[0] -= 5.0;
    }
    swimmer[0] -= 120.0;
    let c = sc.rail.at(0.0).0;
    let e = sc.rail.at(sc.rail.len()).0;
    let n = dist(c, e).max(1.0);
    Script {
        fire,
        i5_stop: (i5.0, i5.1),
        rail_walker_s,
        crowd,
        swimmer,
        coast_dir: [(e[0] - c[0]) / n, (e[1] - c[1]) / n],
    }
}

/// Distance along `w` of its point nearest `p`.
fn nearest_s(w: &Way, p: P2) -> f64 {
    let mut best = (f64::INFINITY, 0.0);
    for k in 0..w.pts.len().saturating_sub(1) {
        let (a, b) = (w.pts[k], w.pts[k + 1]);
        let (vx, vy) = (b[0] - a[0], b[1] - a[1]);
        let l2 = (vx * vx + vy * vy).max(1e-12);
        let f = (((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / l2).clamp(0.0, 1.0);
        let q = [a[0] + f * vx, a[1] + f * vy];
        let d = dist(p, q);
        if d < best.0 {
            best = (d, w.cum[k] + f * (w.cum[k + 1] - w.cum[k]));
        }
    }
    best.1
}

/// Degrees clockwise from north of an (east, north) direction.
fn bearing(d: P2) -> f64 {
    d[0].atan2(d[1]).to_degrees().rem_euclid(360.0)
}

/// How close a way is to a restaurant/bar/café, 0..1.
fn near_poi(sc: &Scenario, w: &Way) -> f64 {
    let mid = w.at(w.len() / 2.0).0;
    let d = sc.pois.iter().map(|(_, p)| dist(*p, mid)).fold(f64::INFINITY, f64::min);
    (-(d / 250.0).powi(2)).exp()
}

fn spawn_weights(net: &Network, weight: impl Fn(&Way) -> f64) -> Vec<f64> {
    let mut acc = 0.0;
    net.ways
        .iter()
        .map(|w| {
            acc += weight(w).max(0.0);
            acc
        })
        .collect()
}

/// A mover on a way picked with probability ∝ `cum`'s weights.
fn spawn_mover(
    net: &Network,
    cum: &[f64],
    rng: &mut StdRng,
    speed: impl Fn(&Way, &mut StdRng) -> f64,
) -> Mover {
    let total = *cum.last().unwrap_or(&1.0);
    let x = rng.gen_range(0.0..total);
    let way = cum.partition_point(|&c| c < x).min(net.ways.len() - 1);
    let w = &net.ways[way];
    Mover {
        way: way as u32,
        s: rng.gen_range(0.0..w.len().max(0.1)),
        dir: if w.oneway || rng.gen_bool(0.5) { 1.0 } else { -1.0 },
        speed: speed(w, rng),
        offset: 0.0,
        seed: rng.gen(),
    }
}

/// Move one second along the network; at a way's end, carry on into a connected
/// way (vehicles keep to one-way rules and prefer the motorway they're on).
/// Vehicles pass their network's spawn weights: a vehicle with nowhere to go on
/// a one-way road (a ramp or carriageway leaving the area) re-enters the network
/// elsewhere — re-entering the same road would pile cars up on it.
fn advance(m: &mut Mover, net: &Network, respawn: Option<&[f64]>, rng: &mut StdRng) {
    let vehicle = respawn.is_some();
    let w = &net.ways[m.way as usize];
    m.s += m.dir * m.speed;
    if m.s >= 0.0 && m.s <= w.len() {
        return;
    }
    let end = if m.s > w.len() { w.nodes.len() - 1 } else { 0 };
    let node = w.nodes[end];
    let from_motorway = w.motorway;
    let mut options: Vec<(u32, f64, f64, f64)> = Vec::new(); // way, s, dir, weight
    if let Some(at) = net.at_node.get(&node) {
        for &(wi, k) in at {
            if wi == m.way {
                continue;
            }
            let nw = &net.ways[wi as usize];
            let k = k as usize;
            let bias = if vehicle && from_motorway && nw.motorway { 20.0 } else { 1.0 };
            if k + 1 < nw.nodes.len() {
                options.push((wi, nw.cum[k], 1.0, nw.weight * bias));
            }
            if k > 0 && !(vehicle && nw.oneway) {
                options.push((wi, nw.cum[k], -1.0, nw.weight * bias));
            }
        }
    }
    if options.is_empty() {
        if let (Some(cum), true) = (respawn, w.oneway) {
            let fresh = spawn_mover(net, cum, rng, |w, rng| w.speed * rng.gen_range(0.85..1.1));
            m.way = fresh.way;
            m.s = fresh.s;
            m.dir = fresh.dir;
            m.speed = fresh.speed;
            m.offset = lane_offset(&net.ways[fresh.way as usize], m.seed);
        } else {
            m.dir = -m.dir;
            m.s = m.s.clamp(0.0, w.len());
        }
        return;
    }
    let total: f64 = options.iter().map(|o| o.3).sum();
    let mut x = rng.gen_range(0.0..total);
    let pick = options.iter().find(|o| {
        x -= o.3;
        x <= 0.0
    });
    let (wi, s, dir, _) = *pick.unwrap_or(&options[0]);
    m.way = wi;
    m.s = s;
    m.dir = dir;
    if vehicle {
        let nw = &net.ways[wi as usize];
        m.speed = nw.speed * (0.85 + 0.25 * hash01(m.seed, wi as u64));
        m.offset = lane_offset(nw, m.seed);
    }
}

/// Lane offset to the right of travel: one-way roads spread over their lanes,
/// two-way roads keep right.
fn lane_offset(w: &Way, seed: u64) -> f64 {
    let lane = (hash01(seed, 11) * w.lanes.max(1) as f64).floor();
    if w.oneway {
        (lane - (w.lanes as f64 - 1.0) / 2.0) * 3.5
    } else {
        1.75 + 3.5 * lane
    }
}

/// Position (offset to the right of travel) and heading.
fn place(m: &Mover, net: &Network) -> (P2, f64) {
    let (p, d) = net.ways[m.way as usize].at(m.s);
    let d = [d[0] * m.dir, d[1] * m.dir];
    ([p[0] + m.offset * d[1], p[1] - m.offset * d[0]], bearing(d))
}

fn sample_in_ring(ring: &[P2], rng: &mut StdRng) -> P2 {
    let (mut x0, mut y0, mut x1, mut y1) = (f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY);
    for p in ring {
        x0 = x0.min(p[0]);
        y0 = y0.min(p[1]);
        x1 = x1.max(p[0]);
        y1 = y1.max(p[1]);
    }
    for _ in 0..200 {
        let p = [rng.gen_range(x0..x1.max(x0 + 0.1)), rng.gen_range(y0..y1.max(y0 + 0.1))];
        if point_in_ring(p, ring) {
            return p;
        }
    }
    super::scenario::ring_centroid(ring)
}

/// A surf spot: ocean within ≈ 120 m of the shore.
fn sample_surf(sc: &Scenario, rng: &mut StdRng) -> P2 {
    let ring = &sc.area;
    for _ in 0..2000 {
        let p = sample_in_ring(ring, rng);
        if sc.surface_at(p) == Surface::Ocean && sc.surface_at([p[0] + 120.0, p[1]]) != Surface::Ocean {
            return p;
        }
    }
    sample_in_ring(ring, rng)
}
