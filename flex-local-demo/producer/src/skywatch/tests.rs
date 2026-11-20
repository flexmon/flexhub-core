use std::sync::OnceLock;

use apache_avro::from_avro_datum;

use super::acoustic::{self, SOUND_MS};
use super::threats::{self, Phase};
use super::world::{dist, ground_dist};
use super::*;

const T0: i64 = 1_800_000_000;

fn cfg() -> Cfg {
    Cfg { threats: 640, compression: 10.0, wave_s: 4.0 * 3600.0, emission_s: 5.0, seed: 42 }
}

fn world() -> &'static World {
    static W: OnceLock<World> = OnceLock::new();
    W.get_or_init(|| World::load().expect("world loads"))
}

#[test]
fn the_world_is_the_committed_network() {
    let w = world();
    assert!((20_000..30_000).contains(&w.sensors.len()), "{} sensors", w.sensors.len());
    assert_eq!(w.targets.len(), 8);
    assert_eq!(w.launch_areas.len(), 5);
    assert!(w.inside(50.45, 30.52), "Kyiv is over the network");
    assert!(!w.inside(55.75, 37.62), "Moscow is not");
    assert!(!w.inside(43.5, 34.0), "the Black Sea is not");
    assert!(w.launch_areas.iter().all(|a| !w.inside(a.lat, a.lon)), "launch areas lie beyond the border");
}

#[test]
fn a_wave_flies_from_the_launch_areas_to_the_cities() {
    let w = world();
    let c = cfg();
    let wave = threats::wave(w, 0, c.threats, c.wave_s, c.seed);
    assert_eq!(wave.len(), c.threats);
    let missiles = wave.iter().filter(|t| t.class == Class::Missile).count();
    let decoys = wave.iter().filter(|t| t.class == Class::Decoy).count();
    assert_eq!(missiles, c.threats / 16);
    assert_eq!(decoys, c.threats / 6);
    let mut destroyed = 0;
    for th in &wave {
        let first = th.at(th.launch_s + 1.0).expect("flies after launch");
        let la = &w.launch_areas[th.direction];
        assert!(ground_dist(first.lat, first.lon, la.lat, la.lon) < 60_000.0, "{} starts near its launch area", th.id);
        let last = th.final_state();
        if last.phase == Phase::Impact {
            let t = &w.targets[th.target];
            assert!(ground_dist(last.lat, last.lon, t.lat, t.lon) < 20_000.0, "{} ends at {}", th.id, t.name); // aim points spread ≈ 4 km
        } else {
            destroyed += 1;
        }
        assert!(th.at(th.end_s() + 1.0).is_none(), "gone after it ends");
        // Arrivals bunch late in the wave; only a few launch before it starts.
        assert!(th.end_s() < c.wave_s, "{} ends inside its wave", th.id);
        let alt = th.at((th.launch_s + th.end_s()) / 2.0).unwrap().alt_m;
        let band = if th.class == Class::Missile { 20.0..110.0 } else { 5.0..2010.0 };
        assert!(band.contains(&alt), "{} {} at {alt} m", th.id, th.class.as_str());
    }
    let early = wave.iter().filter(|t| t.launch_s < 0.0).count();
    assert!(early < c.threats / 10, "{early} launch before the wave");
    assert!((0.6..0.9).contains(&(destroyed as f64 / wave.len() as f64)), "{destroyed} destroyed");
}

#[test]
fn sound_arrives_after_it_travels_and_is_doppler_shifted() {
    let w = world();
    let c = cfg();
    let sensors = acoustic::sensor_states(w, c.seed);
    let wave = threats::wave(w, 0, c.threats, c.wave_s, c.seed);
    // A drone in transit over the network.
    let (ti, th, t) = wave
        .iter()
        .enumerate()
        .filter(|(_, th)| th.class == Class::Drone)
        .find_map(|(i, th)| {
            let t = (th.launch_s + th.end_s()) / 2.0;
            th.at(t).filter(|s| w.inside(s.lat, s.lon) && s.phase == Phase::Transit).map(|_| (i, th, t))
        })
        .expect("a drone over the network");
    let st = th.at(t).unwrap();
    let mut rng = StdRng::seed_from_u64(7);
    let (mut scratch, mut heard) = (Vec::new(), Vec::new());
    acoustic::hear(w, &sensors, 0, ti as u32, th, &st, 1000.0, &mut rng, &mut scratch, &mut heard, None);
    assert!(heard.len() >= 3, "{} sensors heard a drone over the network", heard.len());
    for d in &heard {
        let s = &w.sensors[d.sensor as usize];
        let travel = dist(s.pos, st.pos) / SOUND_MS;
        let wind = (d.arrival_s - 1000.0) / travel - 1.0;
        assert!(wind.abs() < 2.0 / (SOUND_MS - 2.0) + 1e-9, "arrival = emission + distance / (c ± wind)");
        if sensors[d.sensor as usize].gnss_ok() {
            let sigma = 2.0 + 50.0 * 10f64.powf(-d.snr_db as f64 / 20.0);
            assert!((d.arrival_ms as f64 - d.arrival_s * 1000.0).abs() < 5.0 * sigma + 1.0, "GNSS clock: timing error only");
        }
        assert!(d.range_m < 14_000.0);
        // Ahead of the drone the pitch is higher, behind it lower.
        let ahead = st.vel[0] * (s.pos[0] - st.pos[0]) + st.vel[1] * (s.pos[1] - st.pos[1]) + st.vel[2] * (s.pos[2] - st.pos[2]);
        let shift = d.freq_hz as f64 / th.f0_hz - 1.0;
        if ahead.abs() > 0.5 * d.range_m as f64 * th.speed_ms {
            assert_eq!(shift > 0.0, ahead > 0.0, "Doppler sign");
        }
        assert!(d.class_p[0] > d.class_p[1], "sounds like a drone");
    }
}

#[test]
fn detections_are_published_when_the_sound_arrives_and_runs_repeat() {
    let run = |secs: i64| {
        let mut sim = Sim::new(cfg(), T0 - 19 * 60).unwrap();
        let mut out = Vec::new();
        for ts in T0..T0 + secs {
            let sec = sim.second(ts, None);
            for d in &sec.detections {
                let due = sim.epoch + (d.arrival_s / sim.cfg.compression).floor() as i64;
                assert!(due <= ts, "not published before the sound arrives");
                assert!(due >= ts - 1 || ts == T0, "published in the second it arrives");
            }
            out.push((sec.detections.len(), sec.truth.len(), sec.health.len()));
        }
        out
    };
    let a = run(8);
    assert_eq!(a, run(8), "the same seed simulates the same seconds");
    let dets: usize = a.iter().map(|x| x.0).sum();
    assert!(dets > 8 * 500, "{dets} detections in 8 s mid-wave");
    let health: usize = a.iter().map(|x| x.2).sum();
    assert!((8 * 300..8 * 500).contains(&health), "{health} heartbeats (one per sensor per minute)");
}

#[test]
fn records_encode_to_the_schemas() {
    let mut sim = Sim::new(cfg(), T0 - 19 * 60).unwrap();
    let sec = sim.second(T0, None);
    let schemas: Vec<(Schema, i32)> = [DETECTION_SCHEMA, HEALTH_SCHEMA, TRUTH_SCHEMA]
        .iter()
        .enumerate()
        .map(|(i, s)| (Schema::parse_str(s).unwrap(), i as i32 + 1))
        .collect();
    let recs = encode_second(&sim, &schemas, T0, &sec).unwrap();
    let mut seen = [0usize; 3];
    for (ix, key, payload) in &recs {
        seen[*ix] += 1;
        assert_eq!(payload[0], 0, "Confluent magic byte");
        assert_eq!(i32::from_be_bytes(payload[1..5].try_into().unwrap()), *ix as i32 + 1);
        let v = from_avro_datum(&schemas[*ix].0, &mut &payload[5..], None).unwrap();
        let Value::Record(fields) = v else { panic!("record") };
        let Value::String(id) = &fields[0].1 else { panic!("id first") };
        assert_eq!(id, key, "keyed by its id");
    }
    assert!(seen.iter().all(|&n| n > 0), "every topic has records: {seen:?}");
}

#[test]
fn every_threat_that_ends_gets_a_last_record() {
    // Two real minutes at the peak: threats are destroyed (and some reach their
    // targets); each ending is published once, after its last in-flight record.
    let mut sim = Sim::new(cfg(), T0 - 13 * 60).unwrap();
    let (mut ended, mut seen) = (0usize, std::collections::HashSet::new());
    for ts in T0..T0 + 120 {
        let sec = sim.second(ts, None);
        for t in &sec.truth {
            if matches!(t.st.phase, Phase::Destroyed | Phase::Impact) {
                ended += 1;
                assert!(seen.insert((t.wave, t.ti)), "one last record per threat");
            }
        }
    }
    assert!(ended > 20, "{ended} threats ended in two minutes at the peak");
}
