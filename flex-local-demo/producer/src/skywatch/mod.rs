//! Skywatch: a SIMULATED nationwide network of low-cost acoustic sensors hearing an
//! attack wave of drones, decoys and cruise missiles (`--scenario skywatch`;
//! flex-local-demo/SKYWATCH-PLAN.md).
//!
//! ≈ 25,000 fictional sensors (world.rs, from the committed skywatch/world.json.gz)
//! hear ≈ 640 threats per wave (threats.rs) flying from five abstract launch areas to
//! eight cities; the wave repeats every `--skywatch-wave-hours` simulated hours, and
//! simulated time runs `--skywatch-compression` times faster than real time. Each
//! threat makes a reference sound event every `--skywatch-emission-secs` simulated
//! seconds; every sensor in earshot may hear it (acoustic.rs), seconds later — the
//! detection is published in the real second the sound arrives. Every real second it
//! publishes, as Confluent-framed Avro:
//!
//! - `skywatch.sensor.detections` — every detection: sensor, arrival time (its clock),
//!   level, frequency, classifier; no threat ids or positions (key sensor_id),
//! - `skywatch.sensor.health` — one heartbeat per working sensor per minute,
//! - `skywatch.truth.threats` — every threat's true state, for scoring (key threat_id).
//!
//! Locating the threats from the arrival times is the FlexStream job's work
//! (`acoustic_locate`, S3). `--dry-run-secs N` simulates N seconds without Kafka and
//! prints what the network heard.

mod acoustic;
mod threats;
mod world;

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use apache_avro::types::Value;
use apache_avro::Schema;
use rand::rngs::StdRng;
use rand::SeedableRng;
use rdkafka::util::Timeout;
use rdkafka::producer::Producer;
use tracing::{info, warn};

use crate::hawkeye::{frame, send};
use crate::{build_producer, register_schema, Args};
use acoustic::{Detection, RangeStats, SensorState};
use threats::{Class, State, Threat};
use world::World;

pub(crate) use crate::hash01;
pub(crate) use crate::hawkeye::hash_u64;

const DETECTION_SCHEMA: &str = include_str!("../../../schemas/skywatch_detection.avsc");
const HEALTH_SCHEMA: &str = include_str!("../../../schemas/skywatch_sensor_health.avsc");
const TRUTH_SCHEMA: &str = include_str!("../../../schemas/skywatch_truth_threat.avsc");

/// The scenario's knobs (from the command line).
#[derive(Clone, Copy, Debug)]
pub struct Cfg {
    pub threats: usize,
    /// Simulated seconds per real second.
    pub compression: f64,
    /// Simulated seconds per wave.
    pub wave_s: f64,
    /// Simulated seconds between a threat's sound events.
    pub emission_s: f64,
    pub seed: u64,
}

/// One threat's truth record.
struct Truth {
    wave: u32,
    ti: u32,
    sim_ts: f64,
    st: State,
}

/// What one real second publishes.
struct Second {
    detections: Vec<Detection>,
    truth: Vec<Truth>,
    health: Vec<u32>,
}

/// Counters for the dry run.
#[derive(Default)]
struct DryStats {
    /// Per class, over the network (inside the boundary): threat-seconds, sound
    /// events, events by sensors that heard them (0, 1, 2, 3, 4, 5–6, 7–9, 10+),
    /// detections.
    per_class: HashMap<Class, (u64, u64, [u64; 8], u64)>,
    /// Threat-seconds outside the network (before the border, over the sea).
    outside: u64,
    ranges: RangeStats,
    false_alarms: u64,
    detections: u64,
    truth: u64,
    health: u64,
    in_air: Vec<usize>,
    /// Threats over the network, per second.
    over: Vec<usize>,
    delay_real_s: Vec<f32>,
}

struct Sim {
    world: World,
    sensors: Vec<SensorState>,
    false_table: (Vec<f64>, f64),
    cfg: Cfg,
    /// Real epoch second of simulated time 0.
    epoch: i64,
    /// Waves in play (the previous, current and next: long routes launch early).
    waves: BTreeMap<u32, Vec<Threat>>,
    /// Detections waiting for their sound to arrive, by real second.
    pending: BTreeMap<i64, Vec<Detection>>,
    scratch: Vec<(u32, f64)>,
}

impl Sim {
    fn new(cfg: Cfg, epoch: i64) -> Result<Sim> {
        let t0 = Instant::now();
        let world = World::load()?;
        let sensors = acoustic::sensor_states(&world, cfg.seed);
        let false_table = acoustic::false_alarm_table(&world, &sensors);
        let dead = sensors.iter().filter(|s| s.dead).count();
        let no_gnss = sensors.iter().filter(|s| !s.gnss_ok()).count();
        info!(
            sensors = world.sensors.len(), dead, no_gnss, targets = world.targets.len(),
            threats_per_wave = cfg.threats, compression = cfg.compression,
            wave_hours = cfg.wave_s / 3600.0, secs = format!("{:.1}", t0.elapsed().as_secs_f64()),
            "Skywatch world ready (SIMULATION)"
        );
        Ok(Sim { world, sensors, false_table, cfg, epoch, waves: BTreeMap::new(), pending: BTreeMap::new(), scratch: Vec::new() })
    }

    fn sim_t(&self, ts: i64) -> f64 {
        (ts - self.epoch) as f64 * self.cfg.compression
    }

    /// Generate the waves around simulated time `t`; drop finished ones.
    fn ensure_waves(&mut self, t: f64) {
        let w = (t / self.cfg.wave_s).floor().max(0.0) as u32;
        for k in w.saturating_sub(1)..=w + 1 {
            if !self.waves.contains_key(&k) {
                let wave = threats::wave(&self.world, k, self.cfg.threats, self.cfg.wave_s, self.cfg.seed);
                self.waves.insert(k, wave);
            }
        }
        self.waves.retain(|&k, _| k + 1 >= w);
    }

    /// Simulate real second `ts`.
    fn second(&mut self, ts: i64, mut stats: Option<&mut DryStats>) -> Second {
        let (t0, t1) = (self.sim_t(ts), self.sim_t(ts + 1));
        self.ensure_waves(t0);
        let (cfg, epoch) = (self.cfg, self.epoch);
        let e = cfg.emission_s;
        let mut heard = Vec::new();
        let mut truth = Vec::new();
        let (mut in_air, mut over) = (0, 0);
        let waves = std::mem::take(&mut self.waves);
        for (&w, wave) in &waves {
            let ws = w as f64 * cfg.wave_s;
            for (ti, th) in wave.iter().enumerate() {
                let (launch, end) = (ws + th.launch_s, ws + th.end_s());
                if end < t0 || launch >= t1 {
                    continue;
                }
                // Sound events in [t0, t1).
                let first = ((t0 - launch) / e - th.emit_phase_s).ceil().max(0.0) as u64;
                for k in first.. {
                    let te = launch + (k as f64 + th.emit_phase_s) * e;
                    if te >= t1 {
                        break;
                    }
                    let Some(st) = th.at(te - ws) else { continue };
                    let mut rng = StdRng::seed_from_u64(hash_u64(cfg.seed, (w as u64) << 40 | (ti as u64) << 20 | k));
                    let before = heard.len();
                    acoustic::hear(&self.world, &self.sensors, w, ti as u32, th, &st, te, &mut rng,
                                   &mut self.scratch, &mut heard, stats.as_deref_mut().map(|s| &mut s.ranges));
                    if let Some(s) = stats.as_deref_mut().filter(|_| self.world.inside(st.lat, st.lon)) {
                        let n = heard.len() - before;
                        let c = s.per_class.entry(th.class).or_default();
                        c.1 += 1;
                        c.2[match n { 0..=4 => n, 5..=6 => 5, 7..=9 => 6, _ => 7 }] += 1;
                        c.3 += n as u64;
                    }
                }
                // Truth: its state at the start of the second — and, if it ends within
                // the second, how it ended (after: the last record of the second wins).
                if let Some(st) = th.at(t0 - ws) {
                    in_air += 1;
                    if let Some(s) = stats.as_deref_mut() {
                        if self.world.inside(st.lat, st.lon) {
                            over += 1;
                            s.per_class.entry(th.class).or_default().0 += 1;
                        } else {
                            s.outside += 1;
                        }
                    }
                    truth.push(Truth { wave: w, ti: ti as u32, sim_ts: t0, st });
                }
                if end >= t0 && end < t1 {
                    truth.push(Truth { wave: w, ti: ti as u32, sim_ts: end, st: th.final_state() });
                }
            }
        }
        self.waves = waves;
        acoustic::false_alarms(&self.world, &self.sensors, &self.false_table, t0, t1, cfg.seed, &mut heard);
        for d in heard {
            let due = epoch + (d.arrival_s / cfg.compression).floor() as i64;
            self.pending.entry(due.max(ts)).or_default().push(d);
        }
        let mut detections = Vec::new();
        while let Some(entry) = self.pending.first_entry() {
            if *entry.key() > ts {
                break;
            }
            detections.extend(entry.remove());
        }
        let slot = ts.rem_euclid(60) as u64;
        let health: Vec<u32> = (0..self.sensors.len() as u32)
            .filter(|&i| !self.sensors[i as usize].dead && hash_u64(cfg.seed ^ 0x4EA1, i as u64) % 60 == slot)
            .collect();
        if let Some(s) = stats {
            s.in_air.push(in_air);
            s.over.push(over);
            s.truth += truth.len() as u64;
            s.health += health.len() as u64;
            for d in &detections {
                s.detections += 1;
                if d.threat.is_none() {
                    s.false_alarms += 1;
                } else if s.delay_real_s.len() < 200_000 {
                    let emitted = d.arrival_s - d.range_m as f64 / acoustic::SOUND_MS;
                    s.delay_real_s.push(((d.arrival_s - emitted) / cfg.compression) as f32);
                }
            }
        }
        Second { detections, truth, health }
    }

    fn threat(&self, wave: u32, ti: u32) -> Option<&Threat> {
        self.waves.get(&wave).and_then(|w| w.get(ti as usize))
    }

    /// Wave number and simulated hours into it, at real second `ts`.
    fn wave_clock(&self, ts: i64) -> (u32, f64) {
        let t = self.sim_t(ts).max(0.0);
        ((t / self.cfg.wave_s).floor() as u32, (t % self.cfg.wave_s) / 3600.0)
    }
}

fn cfg_of(args: &Args) -> Result<Cfg> {
    anyhow::ensure!(args.skywatch_compression > 0.0, "--skywatch-compression must be > 0");
    anyhow::ensure!(args.skywatch_wave_hours > 0.0, "--skywatch-wave-hours must be > 0");
    anyhow::ensure!(args.skywatch_emission_secs > 0.0, "--skywatch-emission-secs must be > 0");
    Ok(Cfg {
        threats: args.skywatch_threats,
        compression: args.skywatch_compression,
        wave_s: args.skywatch_wave_hours * 3600.0,
        emission_s: args.skywatch_emission_secs,
        seed: args.seed,
    })
}

pub async fn run(args: Args, max_bytes: u64) -> Result<()> {
    let now_secs = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64();
    let start_ts = now_secs().ceil() as i64;
    let cfg = cfg_of(&args)?;
    // Start `--skywatch-start-minutes` (real minutes) into the first wave.
    let epoch = start_ts - (args.skywatch_start_minutes * 60.0).round() as i64;
    let mut sim = Sim::new(cfg, epoch)?;
    if args.dry_run_secs > 0 {
        return dry_run(&mut sim, start_ts, args.dry_run_secs, args.dry_run_dump.as_deref(), args.dry_run_replay.as_deref());
    }

    let topics = [
        (&args.skywatch_topic_detections, DETECTION_SCHEMA),
        (&args.skywatch_topic_health, HEALTH_SCHEMA),
        (&args.skywatch_topic_truth, TRUTH_SCHEMA),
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
    let mut last_log = Instant::now();
    'seconds: loop {
        let wait = next as f64 - now_secs();
        if wait > 0.0 {
            tokio::time::sleep(Duration::from_secs_f64(wait)).await;
        }
        let ts = next;
        let sec = sim.second(ts, None);
        for (topic_ix, key, payload) in encode_second(&sim, &schemas, ts, &sec)? {
            send(&producer, topics[topic_ix].0, &key, &payload).await?;
            sent[topic_ix] += 1;
            bytes += payload.len() as u64;
            if max_bytes > 0 && bytes >= max_bytes {
                info!("reached --max-bytes cap, stopping");
                break 'seconds;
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
            let (wave, hours) = sim.wave_clock(ts);
            info!(
                wave, wave_clock = %fmt_hours(hours), in_air = sec.truth.len(),
                detections = sent[0], health = sent[1], truth = sent[2],
                detections_per_s = format!("{:.0}", sent[0] as f64 / secs),
                mb = format!("{:.0}", bytes as f64 / 1e6),
                "producing (SIMULATION)"
            );
            last_log = Instant::now();
        }
    }
    info!("flushing outstanding messages...");
    producer.flush(Timeout::After(Duration::from_secs(30))).context("flush failed")?;
    info!(detections = sent[0], health = sent[1], truth = sent[2],
          total_mb = format!("{:.1}", bytes as f64 / 1e6), "Skywatch producer finished");
    Ok(())
}

/// Every record for second `ts`: (topic index, key, Confluent-framed Avro).
fn encode_second(sim: &Sim, schemas: &[(Schema, i32)], ts: i64, sec: &Second) -> Result<Vec<(usize, String, Vec<u8>)>> {
    let mut out = Vec::with_capacity(sec.detections.len() + sec.truth.len() + sec.health.len());
    for d in &sec.detections {
        let s = &sim.world.sensors[d.sensor as usize];
        let v = Value::Record(vec![
            ("sensor_id".into(), Value::String(s.id.clone())),
            ("event_ts".into(), Value::Long(ts)),
            ("arrival_ms".into(), Value::Long(d.arrival_ms)),
            ("lat".into(), Value::Double(s.lat + sim.sensors[d.sensor as usize].survey.0)),
            ("lon".into(), Value::Double(s.lon + sim.sensors[d.sensor as usize].survey.1)),
            ("level_db".into(), Value::Float(d.level_db)),
            ("snr_db".into(), Value::Float(d.snr_db)),
            ("freq_hz".into(), Value::Float(d.freq_hz)),
            ("class_drone".into(), Value::Float(d.class_p[0])),
            ("class_missile".into(), Value::Float(d.class_p[1])),
            ("class_other".into(), Value::Float(d.class_p[2])),
        ]);
        out.push((0, s.id.clone(), frame(&schemas[0], v)?));
    }
    let hours = (ts - sim.epoch) as f64 / 3600.0;
    for &i in &sec.health {
        let s = &sim.world.sensors[i as usize];
        let ss = &sim.sensors[i as usize];
        let battery = (ss.battery0_pct - 0.4 * hours).clamp(1.0, 100.0);
        let noise = s.noise_db + (hash01(sim.cfg.seed ^ 0x401E, (i as u64) << 32 | ts as u64) - 0.5) * 3.0;
        let status = if !ss.gnss_ok() { "no_gnss" } else if battery < 15.0 { "low_battery" } else { "ok" };
        let v = Value::Record(vec![
            ("sensor_id".into(), Value::String(s.id.clone())),
            ("event_ts".into(), Value::Long(ts)),
            ("lat".into(), Value::Double(s.lat + ss.survey.0)),
            ("lon".into(), Value::Double(s.lon + ss.survey.1)),
            ("env".into(), Value::String(s.env.as_str().into())),
            ("battery_pct".into(), Value::Float(battery as f32)),
            ("noise_db".into(), Value::Float(noise as f32)),
            ("gnss_ok".into(), Value::Boolean(ss.gnss_ok())),
            ("status".into(), Value::String(status.into())),
        ]);
        out.push((1, s.id.clone(), frame(&schemas[1], v)?));
    }
    for t in &sec.truth {
        let Some(th) = sim.threat(t.wave, t.ti) else { continue };
        let st = &t.st;
        let v = Value::Record(vec![
            ("threat_id".into(), Value::String(th.id.clone())),
            ("event_ts".into(), Value::Long(ts)),
            ("sim_ts".into(), Value::Double(t.sim_ts)),
            ("wave".into(), Value::Int(t.wave as i32)),
            ("class".into(), Value::String(th.class.as_str().into())),
            ("direction".into(), Value::String(sim.world.launch_areas[th.direction].name.clone())),
            ("target".into(), Value::String(sim.world.targets[th.target].name.clone())),
            ("lat".into(), Value::Double(st.lat)),
            ("lon".into(), Value::Double(st.lon)),
            ("alt_m".into(), Value::Float(st.alt_m as f32)),
            ("speed_kmh".into(), Value::Float(if st.phase.as_str() == "destroyed" || st.phase.as_str() == "impact" { 0.0 } else { (th.speed_ms * 3.6) as f32 })),
            ("heading_deg".into(), Value::Float(st.heading_deg as f32)),
            ("phase".into(), Value::String(st.phase.as_str().into())),
        ]);
        out.push((2, th.id.clone(), frame(&schemas[2], v)?));
    }
    Ok(out)
}

fn fmt_hours(h: f64) -> String {
    let mins = (h * 60.0).round() as i64;
    format!("{}:{:02}", mins / 60, mins % 60)
}

/// One second's records as NDJSON lines (the replay file): detections as published
/// (plus the threat they came from, for diagnostics) and truth (plus whether the
/// threat is over the network).
fn replay_lines(sim: &Sim, ts: i64, sec: &Second, out: &mut impl std::io::Write) -> Result<()> {
    for d in &sec.detections {
        let s = &sim.world.sensors[d.sensor as usize];
        let ss = &sim.sensors[d.sensor as usize];
        let threat = d.threat.and_then(|(w, i)| sim.threat(w, i)).map(|t| t.id.as_str()).unwrap_or("");
        let line = serde_json::json!({
            "t": "d", "sensor_id": s.id, "event_ts": ts, "arrival_ms": d.arrival_ms,
            "lat": s.lat + ss.survey.0, "lon": s.lon + ss.survey.1,
            "level_db": d.level_db, "snr_db": d.snr_db, "freq_hz": d.freq_hz,
            "class_drone": d.class_p[0], "class_missile": d.class_p[1], "class_other": d.class_p[2],
            "threat": threat,
        });
        writeln!(out, "{line}")?;
    }
    for t in &sec.truth {
        let Some(th) = sim.threat(t.wave, t.ti) else { continue };
        let line = serde_json::json!({
            "t": "truth", "threat_id": th.id, "event_ts": ts, "sim_ts": t.sim_ts,
            "class": th.class.as_str(), "lat": t.st.lat, "lon": t.st.lon, "alt_m": t.st.alt_m,
            "speed_ms": th.speed_ms, "phase": t.st.phase.as_str(), "inside": sim.world.inside(t.st.lat, t.st.lon),
            "target": sim.world.targets[th.target].name,
        });
        writeln!(out, "{line}")?;
    }
    Ok(())
}

/// Simulate `secs` real seconds without Kafka (as fast as it runs) and summarise
/// what the network heard — optionally with a JSON snapshot of the last second and
/// a replay file of every record.
fn dry_run(sim: &mut Sim, start_ts: i64, secs: u64, dump: Option<&str>, replay: Option<&str>) -> Result<()> {
    let mut st = DryStats::default();
    let mut sim_s = 0.0;
    let mut last = None;
    let mut replay_out = replay
        .map(|p| -> Result<_> {
            let f = std::fs::File::create(p).with_context(|| format!("create {p}"))?;
            Ok(std::io::BufWriter::new(flate2::write::GzEncoder::new(f, flate2::Compression::fast())))
        })
        .transpose()?;
    for k in 0..secs as i64 {
        let ts = start_ts + k;
        let t0 = Instant::now();
        let sec = sim.second(ts, Some(&mut st));
        sim_s += t0.elapsed().as_secs_f64();
        if let Some(out) = replay_out.as_mut() {
            replay_lines(sim, ts, &sec, out)?;
        }
        if k == secs as i64 - 1 {
            last = Some(sec);
        }
    }
    let n = secs as f64;
    let (w0, h0) = sim.wave_clock(start_ts);
    let (w1, h1) = sim.wave_clock(start_ts + secs as i64);
    println!("Skywatch dry run (SIMULATION): {secs} s, wave {w0} {} → wave {w1} {} ({}× compression)",
             fmt_hours(h0), fmt_hours(h1), sim.cfg.compression);
    println!("  simulate: {:.1} ms per second", sim_s / n * 1e3);
    let air_max = st.in_air.iter().copied().max().unwrap_or(0);
    let air_mean = st.in_air.iter().sum::<usize>() as f64 / n;
    println!("  threats in the air: mean {air_mean:.0}, max {air_max}; {:.0}% of threat-seconds outside the network",
             100.0 * st.outside as f64 / st.in_air.iter().sum::<usize>().max(1) as f64);
    // Timeline: in the air every ~12 simulated minutes.
    let step = ((720.0 / sim.cfg.compression).round() as usize).max(1);
    if st.in_air.len() > step {
        let line: Vec<String> = (0..st.in_air.len()).step_by(step).map(|k| {
            let (_, h) = sim.wave_clock(start_ts + k as i64);
            format!("{} {}/{}", fmt_hours(h), st.over[k], st.in_air[k])
        }).collect();
        println!("  over the network / in the air (wave clock): {}", line.join(", "));
    }
    println!("  per real second: detections {:.0} ({:.0} false alarms), truth {:.0}, health {:.0}",
             st.detections as f64 / n, st.false_alarms as f64 / n, st.truth as f64 / n, st.health as f64 / n);
    let mut classes: Vec<_> = st.per_class.iter().collect();
    classes.sort_by_key(|(c, _)| **c);
    let labels = ["0", "1", "2", "3", "4", "5-6", "7-9", "10+"];
    for (c, (secs_air, events, hist, dets)) in classes {
        let ev = (*events).max(1) as f64;
        let locatable: u64 = hist[3..].iter().sum();
        let h: Vec<String> = labels.iter().zip(hist).map(|(l, v)| format!("{l}:{:.0}%", 100.0 * *v as f64 / ev)).collect();
        println!("  {:8} over the network {:5.0}/s  sound events {:5.0}/s  sensors per event: mean {:4.1}, ≥3 {:5.1}%  [{}]",
                 c.as_str(), *secs_air as f64 / n, ev / n, *dets as f64 / ev, 100.0 * locatable as f64 / ev, h.join(" "));
    }
    // 50 % detection range by class and environment (ground distance).
    let mut keys: Vec<_> = st.ranges.keys().copied().collect();
    keys.sort();
    for key in keys {
        let bins = &st.ranges[&key];
        let p: Vec<f64> = bins.iter().map(|(h, c)| if *c > 30 { *h as f64 / *c as f64 } else { f64::NAN }).collect();
        let r50 = (0..p.len() - 1)
            .find(|&i| p[i] >= 0.5 && p[i + 1] < 0.5)
            .map(|i| i as f64 + 0.5 + (p[i] - 0.5) / (p[i] - p[i + 1]))
            .map(|r| format!("{r:.1} km"))
            .unwrap_or_else(|| "—".into());
        let cand: u64 = bins.iter().map(|b| b.1).sum();
        println!("  50% range {:8} {:6}: {r50:>7}  ({cand} sensor-events)", key.0.as_str(), key.1);
    }
    if !st.delay_real_s.is_empty() {
        let mut d = st.delay_real_s.clone();
        d.sort_by(|a, b| a.total_cmp(b));
        println!("  sound delay (real s): median {:.1}, 95% {:.1}, max {:.1}",
                 d[d.len() / 2], d[d.len() * 95 / 100], d[d.len() - 1]);
    }

    if let Some(out) = replay_out {
        out.into_inner().map_err(|e| anyhow::anyhow!("flush replay: {e}"))?.finish()?;
        println!("  replay → {}", replay.unwrap_or_default());
    }
    if let Some(path) = dump {
        let sec = last.context("no seconds simulated")?;
        let ts = start_ts + secs as i64 - 1;
        let t = sim.sim_t(ts);
        let mut threats_json = Vec::new();
        for (&w, wave) in &sim.waves {
            let ws = w as f64 * sim.cfg.wave_s;
            for th in wave {
                if let Some(s) = th.at(t - ws) {
                    threats_json.push(serde_json::json!([th.id, th.class.as_str(), s.lat, s.lon, s.alt_m.round(),
                                                         s.phase.as_str(), sim.world.targets[th.target].name]));
                }
            }
        }
        let dets: Vec<_> = sec.detections.iter().map(|d| {
            let s = &sim.world.sensors[d.sensor as usize];
            let id = d.threat.and_then(|(w, i)| sim.threat(w, i)).map(|th| th.id.clone()).unwrap_or_default();
            serde_json::json!([s.lat, s.lon, id, d.snr_db.round()])
        }).collect();
        let snapshot = serde_json::json!({
            "simulation": "Skywatch (SIMULATION)",
            "wave_clock_h": sim.wave_clock(ts).1,
            "threats": threats_json,
            "detections": dets,
            "dead_sensors": sim.sensors.iter().zip(&sim.world.sensors).filter(|(ss, _)| ss.dead)
                .map(|(_, s)| [s.lat, s.lon]).collect::<Vec<_>>(),
        });
        std::fs::write(path, serde_json::to_vec(&snapshot)?).with_context(|| format!("write {path}"))?;
        println!("  snapshot → {path}");
    }
    Ok(())
}

#[cfg(test)]
mod tests;
