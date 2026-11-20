//! HawkEye: a SIMULATED swarm of thermal-sensor drones over coastal Carlsbad,
//! California (`--scenario hawkeye`; flex-local-demo/HAWKEYE-PLAN.md).
//!
//! 10,000 drones fly survey lanes at 150 m and 36 m/s across the ≈ 50 km² strip
//! (swarm.rs), each with a cheap downward-looking thermal sensor (sensor.rs),
//! over a world of people, vehicles, trains, rooftop units and scripted anomalies
//! built from OpenStreetMap (scenario.rs, world.rs) under a compressed day/night
//! cycle (clock.rs). Every second it publishes, as Confluent-framed Avro:
//!
//! - `hawkeye.drone.telemetry` — every drone's position and state (key drone_id),
//! - `hawkeye.thermal.readings` — every surveying drone's reported pose and the
//!   heat peaks its sensor detected; no target ids or positions (key drone_id),
//! - `hawkeye.truth.targets` — every warm source that is out, for scoring
//!   (key target_id).
//!
//! The drones only report what their sensors read; locating the heat is the L2
//! FlexStream job's work (`thermal_triangulate`). `--dry-run-secs N` simulates N
//! seconds without Kafka and prints what the swarm saw.

mod clock;
mod scenario;
mod sensor;
mod swarm;
mod world;

use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use apache_avro::types::Value;
use apache_avro::Schema;
use rand::rngs::StdRng;
use rand::SeedableRng;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use tracing::{info, warn};

use flexstream_kafka_client::OAuthContext;

use crate::{build_producer, register_schema, Args};
use clock::{Clock, Moment};
use scenario::Scenario;
use sensor::{Peak, SourceIndex};
use swarm::{Pose, Status, Swarm};
use world::{Class, World};

pub(crate) use crate::hash01;

const TELEMETRY_SCHEMA: &str = include_str!("../../../schemas/hawkeye_drone_telemetry.avsc");
const READING_SCHEMA: &str = include_str!("../../../schemas/hawkeye_thermal_reading.avsc");
const TRUTH_SCHEMA: &str = include_str!("../../../schemas/hawkeye_truth_target.avsc");

/// An encoded record: (topic index, key, Confluent-framed Avro).
type Record = (usize, String, Vec<u8>);

/// SplitMix64 of a seed and a key.
pub(crate) fn hash_u64(seed: u64, key: u64) -> u64 {
    let mut z = seed ^ key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The simulation: scenario, swarm, world and the per-second source index.
struct Sim {
    sc: Scenario,
    swarm: Swarm,
    world: World,
    index: SourceIndex,
    clock: Clock,
    seed: u64,
}

/// One drone's second: its pose and (if surveying) what its sensor reported.
struct DroneSecond {
    pose: Pose,
    reported: Pose,
    peaks: Option<Vec<Peak>>,
    /// Telemetry lost on a degraded link.
    telemetry_lost: bool,
}

impl Sim {
    fn new(args: &Args, start_ts: i64) -> Result<Sim> {
        let t0 = Instant::now();
        let sc = Scenario::load()?;
        let clock = Clock {
            start_ts,
            start_hour: args.hawkeye_start_hour.rem_euclid(24.0),
            cycle_s: args.hawkeye_cycle_minutes * 60.0,
        };
        let (ilat, ilon) = swarm::interference_latlon();
        let swarm = Swarm::new(args.hawkeye_drones, &sc.area, sc.to_local(ilat, ilon), args.seed);
        let world = World::new(&sc, args.hawkeye_people, args.hawkeye_vehicles, clock, args.seed);
        let index = SourceIndex::new(&sc);
        info!(
            area = %sc.name, drones = swarm.len(), lanes = swarm.lanes(),
            spacing_m = format!("{:.0}", swarm.spacing()),
            people = args.hawkeye_people, vehicles = args.hawkeye_vehicles,
            rail_km = format!("{:.1}", sc.rail.len() / 1000.0),
            secs = format!("{:.1}", t0.elapsed().as_secs_f64()),
            "HawkEye scenario ready (SIMULATION) — {}", sc.credits
        );
        Ok(Sim { sc, swarm, world, index, clock, seed: args.seed })
    }

    /// Step the world to `ts` and fly every drone, in parallel.
    fn second(&mut self, ts: i64, stats: Option<&mut Vec<u32>>) -> (Moment, Vec<DroneSecond>) {
        let m = self.clock.at(ts);
        self.world.step(&self.sc, &m);
        self.index.rebuild(&self.world.sources);
        let t = (ts - self.clock.start_ts) as f64;
        let n = self.swarm.len();
        let threads = std::thread::available_parallelism().map(|p| p.get()).unwrap_or(2).clamp(1, 4);
        let chunk = n.div_ceil(threads);
        let want_seen = stats.is_some();
        let (sc, swarm, world, index, seed) = (&self.sc, &self.swarm, &self.world, &self.index, self.seed);
        let parts: Vec<(Vec<DroneSecond>, Vec<u32>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|k| {
                    scope.spawn(move || {
                        let mut out = Vec::with_capacity(chunk);
                        let mut seen = Vec::new();
                        for i in (k * chunk)..((k + 1) * chunk).min(n) {
                            let mut rng = StdRng::seed_from_u64(hash_u64(seed ^ ts as u64, i as u64));
                            let pose = swarm.pose(i, t, &m);
                            let reported = swarm.reported(i, t, &pose, &mut rng);
                            let lost_link = pose.status == Status::LinkDegraded;
                            let peaks = match pose.status {
                                Status::Survey => Some(()),
                                Status::LinkDegraded if hash01(seed, (ts as u64) << 20 | i as u64) > 0.8 => Some(()),
                                _ => None,
                            }
                            .map(|_| {
                                sensor::read(sc, index, &world.sources, &pose, &m, &mut rng,
                                             want_seen.then_some(&mut seen))
                            });
                            out.push(DroneSecond {
                                pose,
                                reported,
                                peaks,
                                telemetry_lost: lost_link && hash01(seed ^ 1, (ts as u64) << 20 | i as u64) < 0.5,
                            });
                        }
                        (out, seen)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().expect("drone thread panicked")).collect()
        });
        let mut drones = Vec::with_capacity(n);
        let mut all_seen = Vec::new();
        for (d, s) in parts {
            drones.extend(d);
            all_seen.extend(s);
        }
        if let Some(stats) = stats {
            *stats = all_seen;
        }
        (m, drones)
    }

    fn drone_id(i: usize) -> String {
        format!("hx-{i:05}")
    }
}

pub async fn run(args: Args, max_bytes: u64) -> Result<()> {
    let now_secs = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64();
    let start_ts = now_secs().ceil() as i64;
    let mut sim = Sim::new(&args, start_ts)?;
    if args.dry_run_secs > 0 {
        return dry_run(&mut sim, start_ts, args.dry_run_secs, args.dry_run_dump.as_deref());
    }

    let topics = [
        (&args.hawkeye_topic_telemetry, TELEMETRY_SCHEMA),
        (&args.hawkeye_topic_readings, READING_SCHEMA),
        (&args.hawkeye_topic_truth, TRUTH_SCHEMA),
    ];
    let mut schemas = Vec::new();
    for (topic, json) in topics {
        let schema = Schema::parse_str(json).with_context(|| format!("parse {topic} schema"))?;
        let id = register_schema(&args.registry, topic, json)
            .await
            .with_context(|| format!("register {topic}-value"))?;
        info!(schema_id = id, subject = %format!("{topic}-value"), "schema registered");
        schemas.push((schema, id));
    }
    let producer = build_producer(&args.bootstrap)?;

    let start = Instant::now();
    let mut next = start_ts;
    let (mut sent, mut bytes) = ([0u64; 3], 0u64);
    let (mut peaks_total, mut readings_total) = (0u64, 0u64);
    let mut last_log = Instant::now();
    'seconds: loop {
        let wait = next as f64 - now_secs();
        if wait > 0.0 {
            tokio::time::sleep(Duration::from_secs_f64(wait)).await;
        }
        let ts = next;
        let (m, drones) = sim.second(ts, None);

        // Encode in parallel chunks, send in order.
        let encoded = encode_second(&sim, &schemas, ts, &m, &drones)?;
        for (topic_ix, key, payload) in encoded {
            let topic = topics[topic_ix].0;
            send(&producer, topic, &key, &payload).await?;
            sent[topic_ix] += 1;
            bytes += payload.len() as u64;
            if max_bytes > 0 && bytes >= max_bytes {
                info!("reached --max-bytes cap, stopping");
                break 'seconds;
            }
        }
        for d in &drones {
            if let Some(p) = &d.peaks {
                readings_total += 1;
                peaks_total += p.len() as u64;
            }
        }
        if args.duration_secs > 0 && start.elapsed().as_secs() >= args.duration_secs {
            info!("reached --duration-secs, stopping");
            break;
        }
        next += 1;
        if now_secs() > next as f64 {
            warn!(ts, "second took longer than one second to simulate and send — producer is falling behind");
        }
        if last_log.elapsed() >= Duration::from_secs(10) {
            let secs = start.elapsed().as_secs_f64().max(0.001);
            info!(
                scenario_time = %fmt_hour(m.hour), sun_elev = format!("{:.0}°", m.sun_elev_deg),
                telemetry = sent[0], readings = sent[1], truth = sent[2],
                rate = format!("{:.0}/s", (sent[0] + sent[1] + sent[2]) as f64 / secs),
                peaks_per_reading = format!("{:.2}", peaks_total as f64 / readings_total.max(1) as f64),
                sources = sim.world.sources.len(),
                mb = format!("{:.0}", bytes as f64 / 1e6),
                "producing (SIMULATION)"
            );
            last_log = Instant::now();
        }
    }
    info!("flushing outstanding messages...");
    producer.flush(Timeout::After(Duration::from_secs(30))).context("flush failed")?;
    info!(telemetry = sent[0], readings = sent[1], truth = sent[2],
          total_mb = format!("{:.1}", bytes as f64 / 1e6), "HawkEye producer finished");
    Ok(())
}

/// Enqueue one record, waiting out a full local queue.
pub(crate) async fn send(producer: &FutureProducer<OAuthContext>, topic: &str, key: &str, payload: &[u8]) -> Result<()> {
    loop {
        let record = FutureRecord::to(topic).key(key).payload(payload);
        match producer.send_result(record) {
            Ok(_delivery) => return Ok(()),
            Err((rdkafka::error::KafkaError::MessageProduction(
                rdkafka::types::RDKafkaErrorCode::QueueFull,
            ), _)) => tokio::time::sleep(Duration::from_millis(20)).await,
            Err((e, _)) => return Err(anyhow::anyhow!("kafka send to {topic} failed: {e}")),
        }
    }
}

/// Every record for second `ts`.
fn encode_second(
    sim: &Sim,
    schemas: &[(Schema, i32)],
    ts: i64,
    m: &Moment,
    drones: &[DroneSecond],
) -> Result<Vec<Record>> {
    let threads = std::thread::available_parallelism().map(|p| p.get()).unwrap_or(2).clamp(1, 4);
    let chunk = drones.len().div_ceil(threads).max(1);
    let parts: Vec<Result<Vec<Record>>> = std::thread::scope(|scope| {
        let handles: Vec<_> = drones
            .chunks(chunk)
            .enumerate()
            .map(|(k, ds)| {
                scope.spawn(move || {
                    let mut out = Vec::with_capacity(ds.len() * 2);
                    for (j, d) in ds.iter().enumerate() {
                        let i = k * chunk + j;
                        let id = Sim::drone_id(i);
                        if !d.telemetry_lost {
                            let v = telemetry_value(&sim.sc, &id, ts, m, d);
                            out.push((0, id.clone(), frame(&schemas[0], v)?));
                        }
                        if let Some(peaks) = &d.peaks {
                            let v = reading_value(&sim.sc, &id, ts, m, &d.reported, peaks);
                            out.push((1, id, frame(&schemas[1], v)?));
                        }
                    }
                    Ok(out)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().expect("encode thread panicked")).collect()
    });
    let mut out = Vec::new();
    for p in parts {
        out.extend(p?);
    }
    for s in &sim.world.sources {
        let (lat, lon) = sim.sc.to_latlon(s.pos);
        let v = Value::Record(vec![
            ("target_id".into(), Value::String(s.id.to_string())),
            ("event_ts".into(), Value::Long(ts)),
            ("class".into(), Value::String(s.class.as_str().into())),
            ("lat".into(), Value::Double(lat)),
            ("lon".into(), Value::Double(lon)),
            ("height_m".into(), Value::Float(s.z as f32)),
            ("heading_deg".into(), Value::Float(s.heading_deg as f32)),
            ("speed_ms".into(), Value::Float(s.speed as f32)),
            ("delta_t_c".into(), Value::Float(s.delta_c as f32)),
            ("area_m2".into(), Value::Float(s.area_m2 as f32)),
            ("anomaly".into(), Value::String(s.anomaly.into())),
        ]);
        out.push((2, s.id.to_string(), frame(&schemas[2], v)?));
    }
    Ok(out)
}

fn telemetry_value(sc: &Scenario, id: &str, ts: i64, m: &Moment, d: &DroneSecond) -> Value {
    let r = &d.reported;
    let (lat, lon) = sc.to_latlon(r.pos);
    // The sensor runs warm in the sun and in the afternoon air.
    let sensor_temp = 28.0 + 0.6 * m.ambient_c + 4.0 * m.sun_elev_deg.max(0.0).to_radians().sin();
    Value::Record(vec![
        ("drone_id".into(), Value::String(id.into())),
        ("event_ts".into(), Value::Long(ts)),
        ("lat".into(), Value::Double(lat)),
        ("lon".into(), Value::Double(lon)),
        ("alt_m".into(), Value::Float(r.alt as f32)),
        ("heading_deg".into(), Value::Float(r.heading_deg as f32)),
        ("ground_speed_ms".into(), Value::Float(swarm::SPEED_MS as f32)),
        ("status".into(), Value::String(d.pose.status.as_str().into())),
        ("lane".into(), Value::Int(d.pose.lane as i32)),
        ("battery_pct".into(), Value::Float(d.pose.battery_pct as f32)),
        ("link_quality".into(), Value::Float(d.pose.link_quality as f32)),
        ("sensor_temp_c".into(), Value::Float(sensor_temp as f32)),
        ("scenario_hour".into(), Value::Float(m.hour as f32)),
        ("sun_elev_deg".into(), Value::Float(m.sun_elev_deg as f32)),
        ("ambient_c".into(), Value::Float(m.ambient_c as f32)),
    ])
}

fn reading_value(sc: &Scenario, id: &str, ts: i64, m: &Moment, r: &Pose, peaks: &[Peak]) -> Value {
    let (lat, lon) = sc.to_latlon(r.pos);
    let arr = |f: fn(&Peak) -> f32| Value::Array(peaks.iter().map(|p| Value::Float(f(p))).collect());
    Value::Record(vec![
        ("drone_id".into(), Value::String(id.into())),
        ("event_ts".into(), Value::Long(ts)),
        ("lat".into(), Value::Double(lat)),
        ("lon".into(), Value::Double(lon)),
        ("alt_m".into(), Value::Float(r.alt as f32)),
        ("heading_deg".into(), Value::Float(r.heading_deg as f32)),
        ("pitch_deg".into(), Value::Float(r.pitch_deg as f32)),
        ("roll_deg".into(), Value::Float(r.roll_deg as f32)),
        ("scenario_hour".into(), Value::Float(m.hour as f32)),
        ("sun_elev_deg".into(), Value::Float(m.sun_elev_deg as f32)),
        ("peak_az_deg".into(), arr(|p| p.az_deg)),
        ("peak_off_nadir_deg".into(), arr(|p| p.off_nadir_deg)),
        ("peak_intensity_c".into(), arr(|p| p.intensity_c)),
        ("peak_width_px".into(), arr(|p| p.width_px)),
    ])
}

/// Confluent wire format: magic byte 0 + 4-byte big-endian schema id + Avro body.
pub(crate) fn frame((schema, id): &(Schema, i32), v: Value) -> Result<Vec<u8>> {
    let datum = apache_avro::to_avro_datum(schema, v).context("avro encode failed")?;
    let mut payload = Vec::with_capacity(5 + datum.len());
    payload.push(0u8);
    payload.extend_from_slice(&id.to_be_bytes());
    payload.extend_from_slice(&datum);
    Ok(payload)
}

fn fmt_hour(h: f64) -> String {
    let mins = (h * 60.0).round() as i64 % (24 * 60);
    format!("{:02}:{:02}", mins / 60, mins % 60)
}

/// Simulate `secs` seconds without Kafka: what was out, how many drones saw each
/// source, peaks per reading, simulation speed — and optionally a JSON snapshot
/// of the last second for a preview.
fn dry_run(sim: &mut Sim, start_ts: i64, secs: u64, dump: Option<&str>) -> Result<()> {
    let mut per_class: HashMap<&'static str, (u64, u64, u64)> = HashMap::new(); // out, seen, views
    let mut anomalies: HashMap<&'static str, (u64, u64)> = HashMap::new(); // seconds out, seconds seen
    let (mut readings, mut peaks, mut sim_s) = (0u64, 0u64, 0f64);
    let mut status: HashMap<&'static str, u64> = HashMap::new();
    let mut views_hist = [0u64; 8]; // 0, 1, 2, 3–4, 5–7, 8–11, 12–15, 16+
    let mut seen = Vec::new();
    let mut last = None;
    for k in 0..secs as i64 {
        let ts = start_ts + k;
        let t0 = Instant::now();
        let (m, drones) = sim.second(ts, Some(&mut seen));
        sim_s += t0.elapsed().as_secs_f64();
        let mut views = vec![0u32; sim.world.sources.len()];
        for &s in &seen {
            views[s as usize] += 1;
        }
        for (s, &v) in sim.world.sources.iter().zip(&views) {
            let e = per_class.entry(s.class.as_str()).or_default();
            e.0 += 1;
            e.1 += (v > 0) as u64;
            e.2 += v as u64;
            if !s.anomaly.is_empty() {
                let a = anomalies.entry(s.anomaly).or_default();
                a.0 += 1;
                a.1 += (v >= 2) as u64;
            }
            if matches!(s.class, Class::Person | Class::Vehicle) {
                let b = match v { 0 => 0, 1 => 1, 2 => 2, 3..=4 => 3, 5..=7 => 4, 8..=11 => 5, 12..=15 => 6, _ => 7 };
                views_hist[b] += 1;
            }
        }
        for d in &drones {
            *status.entry(d.pose.status.as_str()).or_default() += 1;
            if let Some(p) = &d.peaks {
                readings += 1;
                peaks += p.len() as u64;
            }
        }
        if k == secs as i64 - 1 {
            last = Some((m, drones, views));
        }
    }
    let (m, drones, views) = last.context("no seconds simulated")?;
    println!("HawkEye dry run (SIMULATION): {secs} s from {} (sun {:.0}°), {} drones",
             fmt_hour(sim.clock.hour_at(start_ts)), m.sun_elev_deg, drones.len());
    println!("  simulate: {:.0} ms per second (all drones, {} threads max)", sim_s / secs as f64 * 1e3, 4);
    println!("  readings: {:.0}/s, {:.2} peaks per reading", readings as f64 / secs as f64, peaks as f64 / readings.max(1) as f64);
    let mut st: Vec<_> = status.into_iter().collect();
    st.sort();
    println!("  drone status (drone-seconds): {st:?}");
    let mut pc: Vec<_> = per_class.into_iter().collect();
    pc.sort();
    for (class, (out, seen, v)) in pc {
        println!("  {class:15} out {:6.0}/s  seen by ≥1 drone {:5.1}%  mean views when seen {:5.1}",
                 out as f64 / secs as f64, 100.0 * seen as f64 / out.max(1) as f64, v as f64 / seen.max(1) as f64);
    }
    let total: u64 = views_hist.iter().sum();
    let labels = ["0", "1", "2", "3-4", "5-7", "8-11", "12-15", "16+"];
    let hist: Vec<String> = labels.iter().zip(views_hist).map(|(l, n)| format!("{l}:{:.0}%", 100.0 * n as f64 / total.max(1) as f64)).collect();
    println!("  views per person/vehicle-second: {}", hist.join(" "));
    let mut an: Vec<_> = anomalies.into_iter().collect();
    an.sort();
    for (a, (out, seen)) in an {
        println!("  anomaly {a:15} out {out:5} s, seen by ≥2 drones {:5.1}%", 100.0 * seen as f64 / out.max(1) as f64);
    }

    if let Some(path) = dump {
        let sc = &sim.sc;
        let ll = |p: scenario::P2| { let (a, b) = sc.to_latlon(p); [a, b] };
        let snapshot = serde_json::json!({
            "simulation": "HawkEye (SIMULATION)",
            "scenario_hour": m.hour, "sun_elev_deg": m.sun_elev_deg,
            "area": sc.area.iter().map(|&p| ll(p)).collect::<Vec<_>>(),
            "rail": sc.rail.pts.iter().map(|&p| ll(p)).collect::<Vec<_>>(),
            "drones": drones.iter().map(|d| {
                let p = ll(d.pose.pos);
                serde_json::json!([p[0], p[1], d.pose.status.as_str(), d.peaks.as_ref().map(|p| p.len()).unwrap_or(0)])
            }).collect::<Vec<_>>(),
            "sources": sim.world.sources.iter().zip(&views).map(|(s, v)| {
                let p = ll(s.pos);
                serde_json::json!([p[0], p[1], s.class.as_str(), (s.delta_c * 10.0).round() / 10.0, v, s.anomaly])
            }).collect::<Vec<_>>(),
        });
        std::fs::write(path, serde_json::to_vec(&snapshot)?).with_context(|| format!("write {path}"))?;
        println!("  snapshot → {path}");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
