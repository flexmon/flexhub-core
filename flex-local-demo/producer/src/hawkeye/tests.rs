use std::sync::OnceLock;

use apache_avro::{from_avro_datum, Schema};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::clock::{Clock, Moment};
use super::scenario::{point_in_ring, Scenario, P2};
use super::sensor::{self, Peak, SourceIndex};
use super::swarm::{self, Status, Swarm};
use super::world::{self, Class, Source, SourceId, World};
use super::*;

const T0: i64 = 1_800_000_000;

fn sc() -> &'static Scenario {
    static SC: OnceLock<Scenario> = OnceLock::new();
    SC.get_or_init(|| Scenario::load().expect("scenario loads"))
}

fn clock(start_hour: f64) -> Clock {
    Clock { start_ts: T0, start_hour, cycle_s: 48.0 * 60.0 }
}

fn night() -> Moment {
    clock(22.0).at(T0)
}

fn swarm(n: usize) -> Swarm {
    let (lat, lon) = swarm::interference_latlon();
    Swarm::new(n, &sc().area, sc().to_local(lat, lon), 42)
}

/// A random point well inside the area (not within 300 m of its ends).
fn inner_point(rng: &mut StdRng) -> P2 {
    let s = sc();
    let (y0, y1) = s.area.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(a, b), p| (a.min(p[1]), b.max(p[1])));
    loop {
        let p = s.area[rng.gen_range(0..s.area.len())];
        let q = [p[0] + rng.gen_range(-3000.0..3000.0), rng.gen_range(y0 + 600.0..y1 - 600.0)];
        let inside = [[0.0, 0.0], [250.0, 0.0], [-250.0, 0.0], [0.0, 250.0], [0.0, -250.0]]
            .iter()
            .all(|d| point_in_ring([q[0] + d[0], q[1] + d[1]], &s.area));
        if inside {
            return q;
        }
    }
}

fn hot_vehicle(pos: P2) -> Source {
    Source {
        id: SourceId::Vehicle(0),
        class: Class::Vehicle,
        pos,
        z: 1.0,
        heading_deg: 0.0,
        speed: 0.0,
        delta_c: 50.0,
        area_m2: 3.5,
        anomaly: "",
    }
}

#[test]
fn scenario_loads_with_rasters_and_networks() {
    let s = sc();
    assert!(s.rail.len() > 10_000.0, "rail {} m", s.rail.len());
    assert!(s.roads.ways.len() > 1000 && s.walks.ways.len() > 1000);
    assert!(s.roofs.len() > 100 && s.station.is_some());
    let p = [1234.5, -2345.6];
    let (lat, lon) = s.to_latlon(p);
    let q = s.to_local(lat, lon);
    assert!((q[0] - p[0]).abs() < 1e-6 && (q[1] - p[1]).abs() < 1e-6);
}

#[test]
fn buildings_block_the_view_from_inside_but_not_from_the_roof() {
    let s = sc();
    let (c, h, _) = *s.roofs.iter().find(|(c, _, _)| s.height_at(c[0], c[1]) > 3.0).unwrap();
    let drone = [c[0] + 120.0, c[1] + 40.0];
    assert!(!s.line_of_sight(c, 1.2, drone, 150.0), "a person inside a building is hidden");
    assert!(s.line_of_sight(c, h + 1.0, drone, 150.0), "a unit on the roof is seen");
    // From straight overhead, a street-level source next to a building is seen.
    let mut rng = StdRng::seed_from_u64(3);
    let open = loop {
        let p = inner_point(&mut rng);
        if s.height_at(p[0], p[1]) == 0.0 {
            break p;
        }
    };
    assert!(s.line_of_sight(open, 1.2, [open[0] + 1.0, open[1]], 150.0));
}

#[test]
fn swarm_fills_the_strip_with_a_moving_lattice() {
    let sw = swarm(10_000);
    assert_eq!(sw.len(), 10_000);
    assert!((60.0..85.0).contains(&sw.spacing()), "spacing {}", sw.spacing());
    let m = night();
    let poses: Vec<_> = (0..sw.len()).map(|i| sw.pose(i, 37.0, &m)).collect();
    let inside = poses.iter().filter(|p| point_in_ring(p.pos, &sc().area)).count();
    // Lane pairs run to the far edge of their band, so a few overfly the strip's
    // ragged north and south ends (which keeps those edges covered).
    assert!(inside > 9_500, "only {inside} drones over the strip");
    // Mostly surveying; a sliver turning between lanes.
    let turning = poses.iter().filter(|p| p.status == Status::Turn).count();
    assert!(turning < 400, "{turning} turning");
    // No two drones closer than a third of the spacing.
    let mut grid: std::collections::HashMap<(i64, i64), Vec<P2>> = Default::default();
    for p in &poses {
        grid.entry(((p.pos[0] / 50.0) as i64, (p.pos[1] / 50.0) as i64)).or_default().push(p.pos);
    }
    for p in &poses {
        let (i, j) = ((p.pos[0] / 50.0) as i64, (p.pos[1] / 50.0) as i64);
        for di in -1..=1 {
            for dj in -1..=1 {
                for q in grid.get(&(i + di, j + dj)).into_iter().flatten() {
                    let d = super::scenario::dist(p.pos, *q);
                    assert!(d == 0.0 || d > sw.spacing() / 3.0, "drones {d:.1} m apart");
                }
            }
        }
    }
    // Every ground point is in many sensors' fields of view at once.
    let s = sc();
    let mut index = SourceIndex::new(s);
    let mut rng = StdRng::seed_from_u64(9);
    let mut counts = Vec::new();
    for _ in 0..200 {
        let p = inner_point(&mut rng);
        let sources = [hot_vehicle(p)];
        index.rebuild(&sources);
        let views = poses
            .iter()
            .filter(|d| d.status == Status::Survey && super::scenario::dist(d.pos, p) < 300.0)
            .filter(|d| {
                // In the field of view, ignoring line of sight and noise.
                let r = sensor::body_from_ned(d.heading_deg, d.pitch_deg, d.roll_deg);
                let b = sensor::mul(&r, [p[1] - d.pos[1], p[0] - d.pos[0], d.alt - 1.0]);
                b[2] > 0.0 && b[1].atan2(b[2]).to_degrees().abs() < 45.0 && b[0].atan2(b[2]).to_degrees().abs() < 33.75
            })
            .count();
        counts.push(views);
    }
    let mean = counts.iter().sum::<usize>() as f64 / counts.len() as f64;
    let min = *counts.iter().min().unwrap();
    assert!(mean >= 8.0 && min >= 4, "views per ground point: mean {mean:.1}, min {min}");
}

#[test]
fn a_peak_points_back_at_its_source() {
    let s = sc();
    let sw = swarm(10_000);
    let m = night();
    let mut index = SourceIndex::new(s);
    let mut rng = StdRng::seed_from_u64(5);
    let mut errors = Vec::new();
    for k in 0..40 {
        let p = inner_point(&mut rng);
        if s.height_at(p[0], p[1]) > 0.0 {
            continue;
        }
        let sources = [hot_vehicle(p)];
        index.rebuild(&sources);
        for i in 0..sw.len() {
            let pose = sw.pose(i, k as f64, &m);
            if pose.status != Status::Survey || super::scenario::dist(pose.pos, p) > 300.0 {
                continue;
            }
            let peaks = sensor::read(s, &index, &sources, &pose, &m, &mut rng, None);
            if let Some(pk) = peaks.first() {
                // True pose: the ray misses the source only by the centroid noise.
                let g = ground_hit(pk, &pose, 1.0);
                errors.push(super::scenario::dist(g, p));
            }
        }
    }
    errors.sort_by(|a, b| a.total_cmp(b));
    let median = errors[errors.len() / 2];
    assert!(errors.len() > 100 && median < 1.5, "{} rays, median miss {median:.2} m", errors.len());
}

#[test]
fn neighbours_merge_from_afar_and_separate_from_overhead() {
    let s = sc();
    let mut rng = StdRng::seed_from_u64(8);
    let p = loop {
        let p = inner_point(&mut rng);
        if (-30..=30).all(|i| s.height_at(p[0] + i as f64, p[1]) == 0.0 && s.height_at(p[0], p[1] + i as f64) == 0.0) {
            break p;
        }
    };
    let pose = |dx: f64| swarm::Pose {
        pos: [p[0] + dx, p[1]],
        alt: 150.0,
        heading_deg: 0.0,
        pitch_deg: 0.0,
        roll_deg: 0.0,
        lane: 0,
        status: Status::Survey,
        battery_pct: 90.0,
        link_quality: 1.0,
    };
    let m = night();
    let mut index = SourceIndex::new(s);
    let mut count = |sources: &[Source], dx: f64, rng: &mut StdRng| {
        index.rebuild(sources);
        // Count strong peaks only (false peaks sit at the threshold).
        (0..20)
            .map(|_| {
                sensor::read(s, &index, sources, &pose(dx), &m, rng, None)
                    .iter()
                    .filter(|pk| pk.intensity_c.abs() > 0.5)
                    .count()
            })
            .max()
            .unwrap()
    };
    let close = [hot_vehicle(p), hot_vehicle([p[0], p[1] + 1.5])];
    assert_eq!(count(&close, 140.0, &mut rng), 1, "1.5 m apart from 200 m off: one blob");
    let apart = [hot_vehicle(p), hot_vehicle([p[0], p[1] + 20.0])];
    assert_eq!(count(&apart, 0.0, &mut rng), 2, "20 m apart from overhead: two peaks");
}

/// Least-squares intersection of rays from the REPORTED poses (what the L2 job
/// gets): the noise model must allow ≤ 2 m median error with ≥ 5 views.
#[test]
fn reported_rays_triangulate_to_within_two_metres() {
    let s = sc();
    let sw = swarm(10_000);
    let m = night();
    let mut index = SourceIndex::new(s);
    let mut rng = StdRng::seed_from_u64(11);
    let mut errors = Vec::new();
    let mut views_seen = Vec::new();
    for k in 0..60 {
        let p = inner_point(&mut rng);
        let z = if s.height_at(p[0], p[1]) > 0.0 { s.height_at(p[0], p[1]) as f64 + 1.0 } else { 1.0 };
        let mut src = hot_vehicle(p);
        src.z = z;
        let sources = [src];
        index.rebuild(&sources);
        let t = k as f64 * 7.0;
        let mut rays = Vec::new();
        for i in 0..sw.len() {
            let pose = sw.pose(i, t, &m);
            if pose.status != Status::Survey || super::scenario::dist(pose.pos, p) > 300.0 {
                continue;
            }
            let peaks = sensor::read(s, &index, &sources, &pose, &m, &mut rng, None);
            if let Some(pk) = peaks.iter().find(|pk| pk.intensity_c.abs() > 0.5) {
                let rep = sw.reported(i, t, &pose, &mut rng);
                let ned = sensor::peak_ray_ned(pk, rep.heading_deg, rep.pitch_deg, rep.roll_deg);
                rays.push(([rep.pos[0], rep.pos[1], rep.alt], [ned[1], ned[0], -ned[2]]));
            }
        }
        if rays.len() >= 5 {
            let x = intersect(&rays);
            errors.push((x[0] - p[0]).hypot(x[1] - p[1]));
            views_seen.push(rays.len());
        }
    }
    errors.sort_by(|a, b| a.total_cmp(b));
    let median = errors[errors.len() / 2];
    assert!(errors.len() >= 40, "only {} sources with ≥ 5 views", errors.len());
    assert!(median <= 2.0, "median horizontal error {median:.2} m ({errors:.1?})");
}

#[test]
fn the_world_follows_the_clock_and_the_script() {
    let s = sc();
    let count = |hour: f64, secs: i64| {
        let c = clock(hour);
        let mut w = World::new(s, 3000, 800, c, 1);
        let mut out = Vec::new();
        for k in 0..secs {
            w.step(s, &c.at(T0 + k));
            out.push(w.sources.clone());
        }
        out
    };
    let people = |v: &[Source]| v.iter().filter(|s| s.class == Class::Person && s.anomaly.is_empty()).count();
    let evening = count(20.0, 1);
    let small_hours = count(3.0, 1);
    assert!(people(&evening[0]) > 5 * people(&small_hours[0]));
    // People are warmer than the ground at night.
    assert!(evening[0].iter().filter(|s| s.class == Class::Person).all(|s| s.delta_c > 5.0));

    let has = |v: &[Source], a: &str| v.iter().any(|s| s.anomaly == a);
    assert!(has(&count(20.5, 1)[0], "dumpster_fire"));
    assert!(has(&count(21.5, 1)[0], "stopped_on_i5"));
    assert!(has(&count(23.5, 1)[0], "rail_walker"));
    assert!(has(&count(2.2, 1)[0], "night_swimmer"));
    let crowd = count(1.5, 1);
    assert!(crowd[0].iter().filter(|s| s.anomaly == "beach_crowd").count() >= 25);
    assert!(!has(&count(12.0, 1)[0], "dumpster_fire"));
    // Everything is inside the survey area.
    assert!(evening[0].iter().all(|x| point_in_ring(x.pos, &s.area)));

    // A train comes through within one headway (outside the quiet hours).
    let run = count(9.0, 400);
    assert!(run.iter().any(|v| v.iter().any(|s| s.class == Class::Train)));
    // Cars move along the roads.
    let v0: Vec<_> = run[0].iter().filter(|s| s.class == Class::Vehicle).collect();
    let moved = v0
        .iter()
        .filter(|a| {
            run[10].iter().any(|b| matches!((a.id, b.id), (SourceId::Vehicle(x), SourceId::Vehicle(y)) if x == y)
                && super::scenario::dist(a.pos, b.pos) > 30.0)
        })
        .count();
    assert!(moved > v0.len() / 2, "{moved} of {} vehicles moved", v0.len());
    let _ = world::FIRE_HOURS;
}

/// Ten minutes of rush-hour traffic: cars spread over the network, no clumps
/// (a car stuck at a dead end used to re-enter the same road, piling cars up).
#[test]
fn traffic_does_not_clump() {
    let s = sc();
    let c = Clock { start_ts: T0, start_hour: 18.0, cycle_s: 24.0 * 3600.0 }; // stays rush hour
    let mut w = World::new(s, 0, 800, c, 3);
    for k in 0..600 {
        w.step(s, &c.at(T0 + k));
    }
    let cars: Vec<P2> = w.sources.iter().filter(|x| x.class == Class::Vehicle).map(|x| x.pos).collect();
    let crowded = cars
        .iter()
        .filter(|a| cars.iter().filter(|b| super::scenario::dist(**a, **b) < 8.0).count() > 4)
        .count();
    assert!(cars.len() > 400, "{} cars out", cars.len());
    assert!(crowded * 100 < cars.len(), "{crowded} of {} cars have 4+ others within 8 m", cars.len());
}

#[test]
fn records_encode_against_the_schemas() {
    let s = sc();
    let sw = swarm(100);
    let m = night();
    let mut rng = StdRng::seed_from_u64(2);
    let pose = sw.pose(0, 1.0, &m);
    let d = DroneSecond { pose, reported: sw.reported(0, 1.0, &pose, &mut rng), peaks: None, telemetry_lost: false };
    let peaks = vec![Peak { az_deg: 10.0, off_nadir_deg: 20.0, intensity_c: 0.4, width_px: 1.0 }; 3];
    for (json, v) in [
        (TELEMETRY_SCHEMA, telemetry_value(s, "hx-00000", T0, &m, &d)),
        (READING_SCHEMA, reading_value(s, "hx-00000", T0, &m, &d.reported, &peaks)),
    ] {
        let schema = Schema::parse_str(json).unwrap();
        let framed = frame(&(schema.clone(), 7), v).unwrap();
        assert_eq!(&framed[..5], &[0, 0, 0, 0, 7]);
        from_avro_datum(&schema, &mut &framed[5..], None).unwrap();
    }
}

/// Where a peak's ray from `pose` meets the plane at height `z`.
fn ground_hit(pk: &Peak, pose: &swarm::Pose, z: f64) -> P2 {
    let ned = sensor::peak_ray_ned(pk, pose.heading_deg, pose.pitch_deg, pose.roll_deg);
    let k = (pose.alt - z) / ned[2];
    [pose.pos[0] + ned[1] * k, pose.pos[1] + ned[0] * k]
}

/// Least-squares point nearest a set of rays (origin, direction) in (east, north, up).
fn intersect(rays: &[([f64; 3], [f64; 3])]) -> [f64; 3] {
    let mut a = [[0.0; 3]; 3];
    let mut b = [0.0; 3];
    for (o, d) in rays {
        let n = (d[0] * d[0] + d[1] * d[1] + d[2] * d[2]).sqrt();
        let d = [d[0] / n, d[1] / n, d[2] / n];
        for i in 0..3 {
            for j in 0..3 {
                let p = if i == j { 1.0 } else { 0.0 } - d[i] * d[j];
                a[i][j] += p;
                b[i] += p * o[j];
            }
        }
    }
    solve3(a, b)
}

fn solve3(a: [[f64; 3]; 3], b: [f64; 3]) -> [f64; 3] {
    let det = |m: [[f64; 3]; 3]| {
        m[0][0] * (m[1][1] * m[2][2] - m[1][2] * m[2][1]) - m[0][1] * (m[1][0] * m[2][2] - m[1][2] * m[2][0])
            + m[0][2] * (m[1][0] * m[2][1] - m[1][1] * m[2][0])
    };
    let d = det(a);
    let mut x = [0.0; 3];
    for (k, xk) in x.iter_mut().enumerate() {
        let mut m = a;
        for i in 0..3 {
            m[i][k] = b[i];
        }
        *xk = det(m) / d;
    }
    x
}
