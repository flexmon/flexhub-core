//! flex-local-demo data producer.
//!
//! Simulates a swarm of airborne weather sensors deployed into a hurricane and
//! publishes their telemetry (schema v3) to Kafka as Confluent-framed Avro,
//! registering the schema with the Schema Registry on startup. It exists to feed
//! flexstream in the local demo.
//!
//! The storm. It forms off the coast of El Salvador and tracks west-north-west
//! to just south-east of Hawaii, intensifying from Category 1 to Category 5 on
//! the way. A real storm takes about eight days over that track; the demo
//! compresses it into `--storm-transit-minutes` (default 60, the length of a
//! producer run). The eye's position, peak wind, central pressure and radius of
//! maximum wind (RMW) are functions of track progress only.
//!
//! The swarm. Each sensor is launched from one of five ports (the Hawaii site
//! launches a second wave half-way through), flies into the storm and then
//! swarms like a bee: it dives from the outer storm into the eye or eyewall,
//! races around the wall, is flung back out and dives in again, every 1–3
//! minutes, spiralling counter-clockwise with the circulation.  Distances are
//! measured in RMWs, so the swarm tightens with the storm, and every sensor
//! keeps passing through every band — outer, rainband, eyewall and eye.
//! Sensors fly in one of three altitude bands (the sensor model).
//!
//! Each record is one sensor's position (the only geometry) and what it
//! measures there, from a parametric storm model: sea-level pressure (Holland
//! profile), wind speed and direction (counter-clockwise, with inflow), air
//! temperature (lapse rate plus a warm core), humidity and rain rate (eyewall
//! peak plus spiral rainbands). `samples_total` is a CUMULATIVE counter that
//! resets to 0 on a sensor reboot, so the downstream flexstream `lag` stage can
//! derive an aggregatable `samples` delta with correct reset handling.
//!
//! Cadence: every sensor reports exactly once per report interval (default
//! 10 s), at a fixed second within it — sensor `i` reports at second
//! `i mod interval` — stamped with the second it reports. Each sensor therefore
//! has exactly one record per epoch of the downstream GeoFlex (GFB) dataset, and
//! the load is spread evenly across the interval. Throughput is
//! DEVICES / interval (100,000 sensors every 10 s = 600k records/min).
//!
//! A hard `--max-bytes` guardrail (default 1 GiB) stops the producer cleanly so it
//! can never fill a laptop disk.
//!
//! `--scenario hawkeye` runs the other demo scenario instead: HawkEye, a simulated
//! swarm of thermal-sensor drones over coastal Carlsbad (src/hawkeye).
//! `--scenario skywatch` runs Skywatch: a simulated nationwide network of acoustic
//! sensors hearing an attack wave of drones and cruise missiles (src/skywatch).

use std::f64::consts::PI;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use apache_avro::types::Value;
use apache_avro::Schema;
use clap::Parser;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use tracing::{info, warn};

use flexstream_kafka_client::{
    build_future_producer_from, KafkaConnection, KafkaConnectionConfig, KafkaProducerConfig,
    OAuthContext,
};

mod hawkeye;
mod skywatch;

/// The Avro schema is baked into the binary — single source of truth, no runtime mount.
const SCHEMA_JSON: &str = include_str!("../../schemas/iot_telemetry.avsc");

const SENSOR_STATUS_SYMBOLS: [&str; 3] = ["OK", "WARN", "FAULT"];

/// Housekeeping definitions for the nested `sensors[]` array
/// (name, unit, baseline, swing).
const SENSOR_DEFS: &[(&str, &str, f64, f64)] = &[
    ("cpu_temp", "c", 45.0, 8.0),
    ("link_snr", "db", 18.0, 6.0),
    ("gps_sats", "count", 11.0, 3.0),
    ("storage_used", "pct", 40.0, 25.0),
    ("pitot_heater", "w", 12.0, 3.0),
    ("imu_vibration", "g", 0.3, 0.2),
];

/// Launch sites: (id, lat, lng, first launch, last launch), launch times in
/// minutes after the producer starts. The mainland ports launch at once; Hilo
/// launches a second wave that meets the storm head-on half-way through.
const LAUNCH_SITES: &[(&str, f64, f64, f64, f64)] = &[
    ("puntarenas", 9.97, -84.83, 0.0, 10.0),
    ("puerto-quetzal", 13.92, -90.79, 0.0, 10.0),
    ("acapulco", 16.85, -99.90, 0.0, 10.0),
    ("manzanillo", 19.05, -104.32, 0.0, 10.0),
    ("hilo", 19.72, -155.08, 30.0, 40.0),
];

/// Sensor models — the altitude band each flies in: (id, min ft, max ft, wind factor).
/// The wind factor scales the storm's gradient wind to the band's level.
const SENSOR_MODELS: &[(&str, f64, f64, f64)] = &[
    ("low-level", 1_000.0, 3_000.0, 0.90),
    ("mid-level", 5_000.0, 10_000.0, 1.00),
    ("upper-level", 12_000.0, 20_000.0, 0.85),
];

/// Swarm leg endpoints, distance from the eye in RMWs: (min, max).  A dive
/// bottoms out in the eye or eyewall and a fling tops out in the rainbands or
/// outer storm, so every leg crosses the wind maximum.
/// Bands: eye < 0.5, eyewall 0.5–1.5, rainband 1.5–5, outer 5–12 (outside beyond).
const DIVE_RMW: (f64, f64) = (0.15, 1.8);
const FLING_RMW: (f64, f64) = (3.5, 9.5);

/// Track: from off El Salvador to south-east of Hawaii.
const TRACK_START: (f64, f64) = (11.5, -90.0);
const TRACK_END: (f64, f64) = (18.6, -153.5);

const ENV_PRESSURE_HPA: f64 = 1010.0;
const SEA_SURFACE_TEMP_C: f64 = 28.0;
const KM_PER_DEG_LAT: f64 = 111.32;

#[derive(Parser, Debug)]
#[command(name = "flex-demo-producer", about = "Hurricane sensor swarm Avro telemetry generator")]
struct Args {
    /// Kafka bootstrap servers (internal compose address).
    #[arg(long, env = "KAFKA_BOOTSTRAP", default_value = "redpanda:9092")]
    bootstrap: String,

    /// Confluent-compatible Schema Registry URL.
    #[arg(long, env = "SCHEMA_REGISTRY", default_value = "http://redpanda:8081")]
    registry: String,

    /// Kafka topic to produce to.
    #[arg(long, env = "TOPIC", default_value = "iot.telemetry")]
    topic: String,

    /// Seconds between reports from each sensor. Every sensor reports once
    /// per interval, at second `i mod interval` within it.
    #[arg(long, env = "REPORT_INTERVAL_SECS", default_value_t = 10)]
    report_interval_secs: u64,

    /// Number of sensors in the swarm.
    #[arg(long, env = "DEVICES", default_value_t = 100000)]
    devices: usize,

    /// Minutes the storm takes from El Salvador to Hawaii (Category 1 to 5).
    /// After that it holds at Category 5 at the end of its track.
    #[arg(long, env = "STORM_TRANSIT_MINUTES", default_value_t = 60.0)]
    storm_transit_minutes: f64,

    /// Housekeeping readings per record (1..=6).
    #[arg(long, env = "SENSORS_PER", default_value_t = 6)]
    sensors_per: usize,

    /// Stop after emitting this many bytes of Avro payload. Accepts K/M/G suffix.
    /// "0" disables the cap. Guardrail so the demo can't fill a disk.
    #[arg(long, env = "MAX_PRODUCE_BYTES", default_value = "1G")]
    max_bytes: String,

    /// Optional wall-clock stop after N seconds (0 = no limit).
    #[arg(long, default_value_t = 0)]
    duration_secs: u64,

    /// RNG seed for a reproducible swarm.
    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Scenario: "hurricane" (the weather-sensor swarm above), "hawkeye" (the
    /// simulated thermal-sensor drone swarm, src/hawkeye) or "skywatch" (the
    /// simulated acoustic drone-detection network, src/skywatch).
    #[arg(long, env = "SCENARIO", default_value = "hurricane")]
    scenario: String,

    /// HawkEye: drones in the swarm (lane spacing follows: ≈ 70 m for 10,000).
    #[arg(long, env = "HAWKEYE_DRONES", default_value_t = 10_000)]
    hawkeye_drones: usize,

    /// HawkEye: people in the scenario (how many are outdoors follows the time of day).
    #[arg(long, env = "HAWKEYE_PEOPLE", default_value_t = 3_000)]
    hawkeye_people: usize,

    /// HawkEye: vehicles on the roads (plus parked cars in the lots).
    #[arg(long, env = "HAWKEYE_VEHICLES", default_value_t = 800)]
    hawkeye_vehicles: usize,

    /// HawkEye: real minutes per simulated 24 h day/night cycle.
    #[arg(long, env = "HAWKEYE_CYCLE_MINUTES", default_value_t = 48.0)]
    hawkeye_cycle_minutes: f64,

    /// HawkEye: simulated local time at start, hours (17.5 = 17:30, dusk).
    #[arg(long, env = "HAWKEYE_START_HOUR", default_value_t = 17.5)]
    hawkeye_start_hour: f64,

    #[arg(long, env = "HAWKEYE_TOPIC_TELEMETRY", default_value = "hawkeye.drone.telemetry")]
    hawkeye_topic_telemetry: String,

    #[arg(long, env = "HAWKEYE_TOPIC_READINGS", default_value = "hawkeye.thermal.readings")]
    hawkeye_topic_readings: String,

    #[arg(long, env = "HAWKEYE_TOPIC_TRUTH", default_value = "hawkeye.truth.targets")]
    hawkeye_topic_truth: String,

    /// Skywatch: threats per attack wave (≈ 1/16 cruise missiles, 1/6 decoys).
    #[arg(long, env = "SKYWATCH_THREATS", default_value_t = 640)]
    skywatch_threats: usize,

    /// Skywatch: simulated seconds per real second.
    #[arg(long, env = "SKYWATCH_COMPRESSION", default_value_t = 10.0)]
    skywatch_compression: f64,

    /// Skywatch: simulated hours per attack wave (the wave repeats; long routes
    /// launch before their wave starts, so waves overlap).
    #[arg(long, env = "SKYWATCH_WAVE_HOURS", default_value_t = 4.0)]
    skywatch_wave_hours: f64,

    /// Skywatch: simulated seconds between a threat's reference sound events.
    #[arg(long, env = "SKYWATCH_EMISSION_SECS", default_value_t = 5.0)]
    skywatch_emission_secs: f64,

    /// Skywatch: start this many real minutes into the first wave (≈ 19 at 10×:
    /// the arrivals).
    #[arg(long, env = "SKYWATCH_START_MINUTES", default_value_t = 0.0)]
    skywatch_start_minutes: f64,

    #[arg(long, env = "SKYWATCH_TOPIC_DETECTIONS", default_value = "skywatch.sensor.detections")]
    skywatch_topic_detections: String,

    #[arg(long, env = "SKYWATCH_TOPIC_HEALTH", default_value = "skywatch.sensor.health")]
    skywatch_topic_health: String,

    #[arg(long, env = "SKYWATCH_TOPIC_TRUTH", default_value = "skywatch.truth.threats")]
    skywatch_topic_truth: String,

    /// HawkEye / Skywatch: simulate this many seconds without Kafka, print what
    /// the swarm / network saw, and exit.
    #[arg(long, default_value_t = 0)]
    dry_run_secs: u64,

    /// HawkEye / Skywatch dry run: write a JSON snapshot of the last second here.
    #[arg(long)]
    dry_run_dump: Option<String>,

    /// Skywatch dry run: write every detection and truth record, as published, to
    /// this gzipped NDJSON file — the FlexStream `acoustic_locate` replay test's input.
    #[arg(long)]
    dry_run_replay: Option<String>,

}

/// The storm at one instant.
struct Storm {
    lat: f64,
    lng: f64,
    vmax_ms: f64,      // peak (eyewall) wind
    pc_hpa: f64,       // central pressure
    rmw_km: f64,       // radius of maximum wind
    category: i64,     // Saffir-Simpson
    progress: f64,     // 0 at genesis, 1 at the end of the track
}

impl Storm {
    /// The storm at track progress `s` in [0, 1].
    fn at(s: f64) -> Self {
        let s = s.clamp(0.0, 1.0);
        // West-north-west, holding south early and gaining latitude late.
        let lat = TRACK_START.0 + (TRACK_END.0 - TRACK_START.0) * s + 1.2 * (PI * s).sin();
        let lng = TRACK_START.1 + (TRACK_END.1 - TRACK_START.1) * s;
        let vmax_ms = 34.0 + 42.0 * s;
        Storm {
            lat,
            lng,
            vmax_ms,
            pc_hpa: 985.0 - 70.0 * s,
            rmw_km: 55.0 - 35.0 * s,
            category: saffir_simpson(vmax_ms),
            progress: s,
        }
    }
}

/// Saffir-Simpson category from 1-minute sustained wind (m/s); 1 below Category 2.
fn saffir_simpson(v_ms: f64) -> i64 {
    match v_ms {
        v if v >= 70.0 => 5,
        v if v >= 58.0 => 4,
        v if v >= 50.0 => 3,
        v if v >= 43.0 => 2,
        _ => 1,
    }
}

/// Band name from distance to the eye in RMWs. Stations reach 10 RMWs; beyond
/// 12 a sensor is outside the storm's circulation (parked, or still en route).
fn storm_band(x: f64) -> &'static str {
    match x {
        x if x < 0.5 => "eye",
        x if x < 1.5 => "eyewall",
        x if x < 5.0 => "rainband",
        x if x <= 12.0 => "outer",
        _ => "outside",
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Mission {
    Standby,
    Deploying,
    Tracking,
}

impl Mission {
    fn as_str(self) -> &'static str {
        match self {
            Mission::Standby => "standby",
            Mission::Deploying => "deploying",
            Mission::Tracking => "tracking",
        }
    }
}

/// Mutable per-sensor simulation state.
struct Sensor {
    sensor_id: String,
    launch_site: usize,     // index into LAUNCH_SITES
    sensor_model: usize,    // index into SENSOR_MODELS
    firmware: String,

    // Swarm trajectory, relative to the eye: an endless chain of legs, each a
    // dive from the outer storm into the eye or eyewall (DIVE_RMW) or a fling
    // back out (FLING_RMW).  Leg endpoints come from a per-sensor hash of the
    // leg index, so a path is a pure function of time that never repeats, and
    // no two sensors are in step.
    seed: u64,             // hash seed for leg endpoints
    leg_s: f64,            // duration of one leg (seconds)
    leg_offset: f64,       // legs already flown at start_ts (spreads the swarm)
    theta0_deg: f64,       // bearing from the eye at leg 0 (degrees)
    swirl_deg: f64,        // mean counter-clockwise bearing change per leg

    // Altitude trajectory: two harmonics (periods t_alt_s and t_alt_s × φ) so
    // sensors climb and descend in irregular, overlapping waves.
    alt_center_ft: f64,    // centre of the altitude oscillation
    alt_amp_ft: f64,       // primary harmonic amplitude; secondary is 0.55×
    t_alt_s: f64,          // primary altitude-oscillation period (seconds)
    phi_alt: f64,          // primary altitude phase offset (radians)

    launch_ts: i64,
    deploy_speed_kms: f64, // km/s while deploying
    lat: f64,              // parked near the launch site until launch
    lng: f64,
    alt_ft: f64,           // current altitude (set by advance)
    heading_deg: f64,
    mission: Mission,
    battery_pct: f64,
    samples: i64,          // cumulative counter
    reports_to_reset: i32, // countdown to the next reboot
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();
    let max_bytes = parse_bytes(&args.max_bytes).context("invalid --max-bytes")?;
    match args.scenario.as_str() {
        "hurricane" => {}
        "hawkeye" => {
            anyhow::ensure!(args.hawkeye_cycle_minutes > 0.0, "--hawkeye-cycle-minutes must be > 0");
            info!(drones = args.hawkeye_drones, cycle_minutes = args.hawkeye_cycle_minutes,
                  max_bytes, "starting flex-demo-producer: HawkEye (SIMULATION)");
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            return rt.block_on(hawkeye::run(args, max_bytes));
        }
        "skywatch" => {
            info!(threats = args.skywatch_threats, compression = args.skywatch_compression,
                  max_bytes, "starting flex-demo-producer: Skywatch (SIMULATION)");
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            return rt.block_on(skywatch::run(args, max_bytes));
        }
        other => anyhow::bail!("unknown --scenario {other:?} (hurricane | hawkeye | skywatch)"),
    }
    anyhow::ensure!(args.report_interval_secs > 0, "--report-interval-secs must be > 0");
    anyhow::ensure!(args.storm_transit_minutes > 0.0, "--storm-transit-minutes must be > 0");

    info!(
        bootstrap = %args.bootstrap, registry = %args.registry, topic = %args.topic,
        sensors = args.devices, report_interval_secs = args.report_interval_secs,
        records_per_min = args.devices as u64 * 60 / args.report_interval_secs,
        storm_transit_minutes = args.storm_transit_minutes,
        max_bytes, "starting flex-demo-producer"
    );

    // A small multi-threaded runtime is plenty; the producer is I/O bound on Kafka.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    rt.block_on(run(args, max_bytes))
}

async fn run(args: Args, max_bytes: u64) -> Result<()> {
    let schema = Schema::parse_str(SCHEMA_JSON).context("failed to parse embedded Avro schema")?;

    // 1. Register the schema under "<topic>-value" (TopicNameStrategy) and keep its id.
    let schema_id = register_schema(&args.registry, &args.topic, SCHEMA_JSON)
        .await
        .context("schema registration failed")?;
    info!(schema_id, subject = %format!("{}-value", args.topic), "schema registered");

    // 2. Build a PLAINTEXT producer using the repo's own Kafka client builder.
    let producer = build_producer(&args.bootstrap)?;

    // 3. Build the swarm. The storm forms when the first second is emitted.
    let now_secs = || SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64();
    let start_ts = now_secs().ceil() as i64;
    let transit_s = args.storm_transit_minutes * 60.0;
    let mut rng = StdRng::seed_from_u64(args.seed);
    let mut swarm = build_swarm(&mut rng, &args, start_ts);
    info!(count = swarm.len(), start_ts, "sensor swarm ready");

    // 4. Produce, one second at a time, until the byte cap or duration is hit.
    //    In second `ts` the sensors whose index ≡ ts (mod interval) report,
    //    stamped `ts` — so each sensor reports once per interval, and every
    //    second carries 1/interval of the swarm.
    let sensors_per = args.sensors_per.clamp(1, SENSOR_DEFS.len());
    let interval = args.report_interval_secs as i64;
    let start = Instant::now();
    let mut emitted: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut last_log = Instant::now();
    let mut last_category = 0;
    let mut next_round = start_ts;

    'rounds: loop {
        // Wait for the second's wall-clock start.
        let wait = next_round as f64 - now_secs();
        if wait > 0.0 {
            tokio::time::sleep(Duration::from_secs_f64(wait)).await;
        }
        let round_ts = next_round;
        let phase = round_ts.rem_euclid(interval) as usize;
        let storm = Storm::at((round_ts - start_ts) as f64 / transit_s);
        if storm.category != last_category {
            info!(category = storm.category, lat = format!("{:.2}", storm.lat),
                  lng = format!("{:.2}", storm.lng), pc_hpa = format!("{:.0}", storm.pc_hpa),
                  "storm category");
            last_category = storm.category;
        }

        for sensor in swarm.iter_mut().skip(phase).step_by(interval as usize) {
            let payload = encode_record(&schema, schema_id, sensor, &storm, sensors_per,
                                        round_ts, start_ts, interval as f64, &mut rng)?;
            let record_bytes = payload.len() as u64;

            // Fire-and-forget enqueue; retry on a full local queue.
            loop {
                let record = FutureRecord::to(&args.topic).key(&sensor.sensor_id).payload(&payload);
                match producer.send_result(record) {
                    Ok(_delivery) => break, // dropping the DeliveryFuture is fine for the demo
                    Err((rdkafka::error::KafkaError::MessageProduction(
                        rdkafka::types::RDKafkaErrorCode::QueueFull,
                    ), _)) => {
                        // Local queue is full — let librdkafka drain, then retry.
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err((e, _)) => return Err(anyhow::anyhow!("kafka send failed: {e}")),
                }
            }

            emitted += 1;
            total_bytes += record_bytes;

            // Guardrails.
            if max_bytes > 0 && total_bytes >= max_bytes {
                info!("reached --max-bytes cap, stopping");
                break 'rounds;
            }
            if args.duration_secs > 0 && start.elapsed().as_secs() >= args.duration_secs {
                info!("reached --duration-secs, stopping");
                break 'rounds;
            }
        }

        next_round += 1;
        if now_secs() > next_round as f64 {
            warn!(round_ts, "second took longer than one second to emit — producer is falling behind");
        }

        // Progress line ~ every 5s.
        if last_log.elapsed() >= Duration::from_secs(5) {
            let secs = start.elapsed().as_secs_f64().max(0.001);
            info!(
                emitted,
                mb = format!("{:.1}", total_bytes as f64 / 1e6),
                rate = format!("{:.0}/s", emitted as f64 / secs),
                storm_progress = format!("{:.0}%", storm.progress * 100.0),
                "producing"
            );
            last_log = Instant::now();
        }
    }

    info!("flushing outstanding messages...");
    producer
        .flush(Timeout::After(Duration::from_secs(30)))
        .context("flush failed")?;

    let secs = start.elapsed().as_secs_f64().max(0.001);
    info!(
        emitted,
        total_mb = format!("{:.1}", total_bytes as f64 / 1e6),
        avg_rate = format!("{:.0}/s", emitted as f64 / secs),
        elapsed_s = format!("{:.1}", secs),
        "producer finished"
    );
    Ok(())
}

/// Build a PLAINTEXT `FutureProducer` via the repo's Kafka client (no SASL/OAuth).
fn build_producer(bootstrap: &str) -> Result<FutureProducer<OAuthContext>> {
    let conn_cfg = KafkaConnectionConfig {
        bootstrap_servers: bootstrap.to_string(),
        security_protocol: "PLAINTEXT".to_string(),
        sasl_mechanism: None,
        ..Default::default()
    };
    let mut conn = KafkaConnection {
        bootstrap_servers: bootstrap.to_string(),
        connection_config: conn_cfg,
        schema_registry_url: None,
        oauth: None,
        value_schema_json: None,
    };
    let producer_cfg = KafkaProducerConfig {
        linger_ms: 100,
        ..Default::default()
    };
    build_future_producer_from(&mut conn, &producer_cfg).context("failed to build Kafka producer")
}

/// POST the schema to the registry under `<topic>-value`, returning the schema id.
async fn register_schema(registry: &str, topic: &str, schema_json: &str) -> Result<i32> {
    let subject = format!("{topic}-value");
    let url = format!("{}/subjects/{}/versions", registry.trim_end_matches('/'), subject);
    let body = serde_json::json!({ "schema": schema_json, "schemaType": "AVRO" });

    let client = reqwest::Client::new();
    // Registry may take a moment to come up; retry briefly.
    let mut last_err = None;
    for attempt in 1..=10 {
        match client
            .post(&url)
            .header("Content-Type", "application/vnd.schemaregistry.v1+json")
            .json(&body)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                let v: serde_json::Value = resp.json().await?;
                let id = v.get("id").and_then(|x| x.as_i64())
                    .context("registry response missing 'id'")? as i32;
                return Ok(id);
            }
            Ok(resp) => {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                last_err = Some(anyhow::anyhow!("registry HTTP {status}: {text}"));
            }
            Err(e) => last_err = Some(e.into()),
        }
        warn!(attempt, "schema registry not ready, retrying in 3s");
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("schema registration failed")))
}

/// Construct the swarm: sensors spread across launch sites, models and stations.
fn build_swarm(rng: &mut StdRng, args: &Args, start_ts: i64) -> Vec<Sensor> {
    (0..args.devices)
        .map(|i| {
            let launch_site = i % LAUNCH_SITES.len();
            let (_, site_lat, site_lng, first_min, last_min) = LAUNCH_SITES[launch_site];
            let sensor_model = (i / LAUNCH_SITES.len()) % SENSOR_MODELS.len();
            let (_, min_ft, max_ft, _) = SENSOR_MODELS[sensor_model];

            // Swarm legs: 1–3 min each, so a dive-and-fling cycle takes 2–6 min —
            // visible live, and a frantic swarm in a 60× replay.  The offset puts
            // each sensor at a random point of its cycle; the swirl turns it
            // 50–130° counter-clockwise around the eye per leg.
            let leg_s = rng.gen_range(60.0_f64..180.0);
            let leg_offset = rng.gen_range(0.0..2.0);
            let swirl_deg = rng.gen_range(50.0..130.0);

            // Altitude: primary amplitude up to 85% of half-band; the secondary
            // harmonic adds another ~0.55× so sensors sweep nearly the full band and
            // overlap with neighbours above and below.
            let band_half = (max_ft - min_ft) / 2.0;
            let alt_center_ft = (min_ft + max_ft) / 2.0;
            let alt_amp_ft = rng.gen_range(0.5..0.85) * band_half;
            let t_alt_s = rng.gen_range(120.0_f64..480.0); // 2–8 min per cycle
            let phi_alt = rng.gen_range(0.0..2.0 * PI);

            let (lat, lng) =
                offset(site_lat, site_lng, rng.gen_range(-3.0..3.0), rng.gen_range(-3.0..3.0));
            Sensor {
                sensor_id: format!("sn-{i:06}"),
                launch_site,
                sensor_model,
                firmware: format!("fw-3.{}", i % 4),
                seed: rng.gen(),
                leg_s,
                leg_offset,
                theta0_deg: rng.gen_range(0.0..360.0),
                swirl_deg,
                alt_center_ft,
                alt_amp_ft,
                t_alt_s,
                phi_alt,
                launch_ts: start_ts + (rng.gen_range(first_min..last_min) * 60.0) as i64,
                deploy_speed_kms: rng.gen_range(6.0..9.0), // outruns the swarm legs
                lat,
                lng,
                alt_ft: 0.0,
                heading_deg: rng.gen_range(0.0..360.0),
                mission: Mission::Standby,
                battery_pct: rng.gen_range(95.0..100.0),
                samples: rng.gen_range(0..5_000),
                reports_to_reset: rng.gen_range(120..480),
            }
        })
        .collect()
}

/// Offset (lat, lng) by `north_km`/`east_km` (equirectangular; fine at storm scale).
fn offset(lat: f64, lng: f64, north_km: f64, east_km: f64) -> (f64, f64) {
    (lat + north_km / KM_PER_DEG_LAT,
     lng + east_km / (KM_PER_DEG_LAT * lat.to_radians().cos()))
}

/// (north_km, east_km) from point a to point b (equirectangular).
fn displacement(a: (f64, f64), b: (f64, f64)) -> (f64, f64) {
    let mean_lat = ((a.0 + b.0) / 2.0).to_radians();
    ((b.0 - a.0) * KM_PER_DEG_LAT, (b.1 - a.1) * KM_PER_DEG_LAT * mean_lat.cos())
}

/// Bearing of a (north, east) vector, degrees clockwise from north.
fn bearing(north: f64, east: f64) -> f64 {
    east.atan2(north).to_degrees().rem_euclid(360.0)
}

/// Uniform in [0, 1) from a seed and a key (SplitMix64 finaliser).
fn hash01(seed: u64, key: u64) -> f64 {
    let mut z = seed ^ key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
}

/// Endpoint `k` of a sensor's swarm legs, relative to the eye: (RMWs, bearing
/// in degrees).  Even endpoints are out in the storm (FLING_RMW), odd ones in
/// the eye or eyewall (DIVE_RMW); the bearing turns counter-clockwise by
/// `swirl_deg` per leg, ±35°.
fn leg_endpoint(s: &Sensor, k: i64) -> (f64, f64) {
    let (lo, hi) = if k.rem_euclid(2) == 0 { FLING_RMW } else { DIVE_RMW };
    let r = lo + (hi - lo) * hash01(s.seed, (2 * k) as u64);
    let jitter = 35.0 * (2.0 * hash01(s.seed, (2 * k + 1) as u64) - 1.0);
    (r, s.theta0_deg - s.swirl_deg * k as f64 + jitter)
}

/// A tracking sensor's position and altitude at wall-clock time `t`.
///
/// **Swarm legs**: the sensor flies an endless chain of legs between the outer
/// storm and the eye (see `leg_endpoint`), so every sensor keeps crossing the
/// whole radius and sees wind go from rainband breeze to eyewall peak and back.
/// A dive accelerates in, brakes at the wall (smoothstep) and races around it
/// for the last quarter of the leg; a fling hurls the sensor out fast and slows
/// it at the edge (ease-out).  The bearing sweeps
/// with the leg, so passes spiral counter-clockwise with the circulation, and a
/// small radial and angular buzz keeps the arcs from looking drawn.
///
/// **Altitude**: two harmonics (T_alt and T_alt·φ) produce irregular climbs and
/// descents that overlap across altitude bands.
fn sensor_position(s: &Sensor, storm: &Storm, t: f64, start_ts: i64) -> (f64, f64, f64) {
    let t_elapsed = t - start_ts as f64;

    // ── Swarm legs: where along which leg ────────────────────────────────────
    let legs = t_elapsed / s.leg_s + s.leg_offset;
    let k = legs.floor();
    let u = legs - k; // 0..1 along leg k
    let k = k as i64;
    let (r0, b0) = leg_endpoint(s, k);
    let (r1, b1) = leg_endpoint(s, k + 1);
    let ease = if k.rem_euclid(2) == 0 {
        let d = (u / 0.75).min(1.0); // dive: reach the wall by 3/4 of the leg,
        d * d * (3.0 - 2.0 * d) //      then race around it until the fling
    } else {
        1.0 - (1.0 - u).powi(3) // fling
    };
    let buzz = 2.0 * PI * legs;
    let r_rmw = ((r0 + (r1 - r0) * ease) * (1.0 + 0.05 * (2.3 * buzz + s.phi_alt).sin())).max(0.05);
    let bearing_deg = b0 + (b1 - b0) * u + 4.0 * (3.1 * buzz + 2.0 * s.phi_alt).sin();
    let r_km = r_rmw * storm.rmw_km;
    let theta = bearing_deg.to_radians();
    let (lat, lng) = offset(storm.lat, storm.lng, r_km * theta.cos(), r_km * theta.sin());

    // ── Altitude: two harmonics ──────────────────────────────────────────────
    // Primary T_alt, secondary T_alt·φ — produces irregular climb/descent.
    let pa1 = 2.0 * PI * t_elapsed / s.t_alt_s + s.phi_alt;
    let pa2 = 2.0 * PI * t_elapsed / (s.t_alt_s * 1.618_034) + s.phi_alt * 1.732_051;
    let alt_ft = (s.alt_center_ft + s.alt_amp_ft * (pa1.sin() + 0.55 * pa2.sin()))
        .max(200.0);

    (lat, lng, alt_ft)
}

/// Advance a sensor to `event_secs` (one report interval `dt` after its last
/// report): stay parked until launch, fly toward the initial tracking position,
/// then follow the oscillating trajectory.
fn advance(s: &mut Sensor, storm: &Storm, event_secs: i64, start_ts: i64, dt: f64) {
    let prev = (s.lat, s.lng);
    if s.mission == Mission::Standby && event_secs >= s.launch_ts {
        s.mission = Mission::Deploying;
    }
    match s.mission {
        Mission::Standby => return,
        Mission::Deploying => {
            let (tlat, tlng, talt) = sensor_position(s, storm, event_secs as f64, start_ts);
            let (dn, de) = displacement(prev, (tlat, tlng));
            let dist = dn.hypot(de);
            let step = s.deploy_speed_kms * dt;
            if dist <= step {
                s.lat = tlat;
                s.lng = tlng;
                s.alt_ft = talt;
                s.mission = Mission::Tracking;
            } else {
                (s.lat, s.lng) = offset(prev.0, prev.1, dn / dist * step, de / dist * step);
                s.alt_ft = s.alt_center_ft; // climb to band centre while deploying
            }
        }
        Mission::Tracking => {
            let (tlat, tlng, talt) = sensor_position(s, storm, event_secs as f64, start_ts);
            s.lat = tlat;
            s.lng = tlng;
            s.alt_ft = talt;
        }
    }
    let (dn, de) = displacement(prev, (s.lat, s.lng));
    if dn.hypot(de) > 0.01 {
        s.heading_deg = bearing(dn, de);
    }
}

/// What a sensor measures at its position: the parametric storm model.
struct Reading {
    range_km: f64,
    bearing_deg: f64,
    band: &'static str,
    pressure_hpa: f64,
    wind_ms: f64,
    wind_dir_deg: f64,
    air_temp_c: f64,
    rel_humidity_pct: f64,
    rain_mmh: f64,
}

fn measure(s: &Sensor, storm: &Storm, alt_ft: f64, rng: &mut StdRng) -> Reading {
    let (dn, de) = displacement((storm.lat, storm.lng), (s.lat, s.lng));
    let range_km = dn.hypot(de);
    let bearing_deg = bearing(dn, de);
    let x = (range_km / storm.rmw_km).max(1e-3); // distance in RMWs
    let aloft = (alt_ft / 20_000.0).clamp(0.0, 1.0);

    // Pressure: Holland (1980) profile, B = 1.5.
    let pressure_hpa = storm.pc_hpa
        + (ENV_PRESSURE_HPA - storm.pc_hpa) * (-(1.0 / x).powf(1.5)).exp()
        + rng.gen_range(-0.5..0.5);

    // Wind: rises through the eye to the eyewall peak, decays outside it.
    let gradient = if x < 1.0 { storm.vmax_ms * x.powf(1.5) } else { storm.vmax_ms * x.powf(-0.75) };
    let wind_ms = (gradient * SENSOR_MODELS[s.sensor_model].3 * rng.gen_range(0.92..1.08)).max(2.0);
    // Counter-clockwise circulation with 20° inflow: the wind blows FROM
    // 70° clockwise of the sensor's bearing from the eye.
    let wind_dir_deg = (bearing_deg + 70.0 + rng.gen_range(-5.0..5.0)).rem_euclid(360.0);

    // Temperature: sea surface less the lapse rate, plus the warm core aloft.
    let air_temp_c = SEA_SURFACE_TEMP_C - 1.98 * alt_ft / 1_000.0
        + (1.0 + 10.0 * aloft) * (-x * x).exp()
        + rng.gen_range(-0.3..0.3);

    // Rain: an eyewall ring, spiral rainbands, and a drier eye aloft.
    let theta = bearing_deg.to_radians();
    let eyewall = (-((x - 1.0) / 0.35).powi(2)).exp();
    let spiral = if (1.5..6.0).contains(&x) {
        (3.0 * theta + 2.5 * x.ln()).sin().max(0.0).powi(4) * (1.0 - (x - 1.5) / 4.5)
    } else {
        0.0
    };
    let rain_mmh = ((40.0 + 60.0 * storm.progress) * eyewall
        + 15.0 * (1.0 + storm.progress) * spiral
        + rng.gen_range(-0.5..0.5))
        .max(0.0);
    let rel_humidity_pct = (78.0 + 18.0 * eyewall + 10.0 * spiral
        - 25.0 * aloft * (-(x / 0.5).powi(2)).exp()
        + rng.gen_range(-2.0..2.0))
        .clamp(30.0, 100.0);

    Reading {
        range_km,
        bearing_deg,
        band: storm_band(x),
        pressure_hpa,
        wind_ms,
        wind_dir_deg,
        air_temp_c,
        rel_humidity_pct,
        rain_mmh,
    }
}

/// Advance a sensor to `event_secs` and encode one Confluent-framed Avro record
/// stamped with it.
#[allow(clippy::too_many_arguments)]
fn encode_record(
    schema: &Schema,
    schema_id: i32,
    s: &mut Sensor,
    storm: &Storm,
    sensors_per: usize,
    event_secs: i64,
    start_ts: i64,
    dt: f64,
    rng: &mut StdRng,
) -> Result<Vec<u8>> {
    advance(s, storm, event_secs, start_ts, dt);
    let airborne = s.mission != Mission::Standby;
    let alt_ft = if airborne { s.alt_ft + rng.gen_range(-30.0..30.0) } else { 0.0 };
    let r = measure(s, storm, alt_ft, rng);

    // Battery drains only in flight (~10% over an hour).
    if airborne {
        s.battery_pct = (s.battery_pct - rng.gen_range(0.02..0.04)).max(0.0);
    }

    // samples_total: cumulative counter (1 Hz sampling), reset on a reboot
    // every ~20–80 minutes.
    s.reports_to_reset -= 1;
    if s.reports_to_reset <= 0 {
        s.samples = 0;
        s.reports_to_reset = rng.gen_range(120..480);
    } else {
        s.samples += rng.gen_range(9..12);
    }

    // ── nested sensors[] (housekeeping) ──
    let sensors: Vec<Value> = SENSOR_DEFS
        .iter()
        .take(sensors_per)
        .map(|(name, unit, base, swing)| {
            let value = base + rng.gen_range(-*swing..*swing);
            let status_idx: usize = if rng.gen_bool(0.02) {
                2 // FAULT
            } else if rng.gen_bool(0.06) {
                1 // WARN
            } else {
                0 // OK
            };
            Value::Record(vec![
                ("name".to_string(), Value::String((*name).to_string())),
                ("value".to_string(), Value::Double(value)),
                ("unit".to_string(), Value::String((*unit).to_string())),
                (
                    "status".to_string(),
                    Value::Enum(status_idx as u32, SENSOR_STATUS_SYMBOLS[status_idx].to_string()),
                ),
            ])
        })
        .collect();

    let record = Value::Record(vec![
        ("sensor_id".to_string(), Value::String(s.sensor_id.clone())),
        ("launch_site".to_string(), Value::String(LAUNCH_SITES[s.launch_site].0.to_string())),
        ("sensor_model".to_string(), Value::String(SENSOR_MODELS[s.sensor_model].0.to_string())),
        ("firmware".to_string(), Value::String(s.firmware.clone())),
        ("lat".to_string(), Value::Double(s.lat)),
        ("lng".to_string(), Value::Double(s.lng)),
        ("alt_ft".to_string(), Value::Double(alt_ft)),
        ("heading_deg".to_string(), Value::Double(s.heading_deg)),
        ("mission_state".to_string(), Value::String(s.mission.as_str().to_string())),
        ("storm_category".to_string(), Value::Long(storm.category)),
        ("storm_band".to_string(), Value::String(r.band.to_string())),
        ("range_to_eye_km".to_string(), Value::Double(r.range_km)),
        ("bearing_from_eye_deg".to_string(), Value::Double(r.bearing_deg)),
        ("sea_level_pressure_hpa".to_string(), Value::Double(r.pressure_hpa)),
        ("wind_speed_ms".to_string(), Value::Double(r.wind_ms)),
        ("wind_dir_deg".to_string(), Value::Double(r.wind_dir_deg)),
        ("air_temp_c".to_string(), Value::Double(r.air_temp_c)),
        ("rel_humidity_pct".to_string(), Value::Double(r.rel_humidity_pct)),
        ("rain_rate_mmh".to_string(), Value::Double(r.rain_mmh)),
        ("battery_pct".to_string(), Value::Double(s.battery_pct)),
        ("samples_total".to_string(), Value::Long(s.samples)),
        ("event_ts".to_string(), Value::Long(event_secs)),
        ("sensors".to_string(), Value::Array(sensors)),
    ]);

    let datum = apache_avro::to_avro_datum(schema, record)
        .context("avro encode failed")?;

    // Confluent wire format: magic byte 0 + 4-byte big-endian schema id + Avro body.
    let mut payload = Vec::with_capacity(5 + datum.len());
    payload.push(0u8);
    payload.extend_from_slice(&schema_id.to_be_bytes());
    payload.extend_from_slice(&datum);
    Ok(payload)
}

/// Parse a byte size with optional K/M/G (binary) suffix. "0" = unlimited.
fn parse_bytes(s: &str) -> Result<u64> {
    let s = s.trim();
    if s == "0" {
        return Ok(0);
    }
    let (num, mult) = match s.chars().last() {
        Some('G') | Some('g') => (&s[..s.len() - 1], 1u64 << 30),
        Some('M') | Some('m') => (&s[..s.len() - 1], 1u64 << 20),
        Some('K') | Some('k') => (&s[..s.len() - 1], 1u64 << 10),
        _ => (s, 1u64),
    };
    let n: f64 = num.trim().parse().context("byte size")?;
    Ok((n * mult as f64) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    const START: i64 = 1_790_000_000;

    fn swarm(n: usize) -> (Vec<Sensor>, StdRng) {
        let mut rng = StdRng::seed_from_u64(1);
        let args = Args::parse_from(["flex-demo-producer", "--devices", &n.to_string()]);
        (build_swarm(&mut rng, &args, START), rng)
    }

    #[test]
    fn byte_parsing() {
        assert_eq!(parse_bytes("1G").unwrap(), 1u64 << 30);
        assert_eq!(parse_bytes("512M").unwrap(), 512 * (1u64 << 20));
        assert_eq!(parse_bytes("0").unwrap(), 0);
    }

    #[test]
    fn schema_parses_and_encodes() {
        let schema = Schema::parse_str(SCHEMA_JSON).unwrap();
        let (mut fleet, mut rng) = swarm(3);
        let storm = Storm::at(0.0);
        let payload =
            encode_record(&schema, 7, &mut fleet[0], &storm, 6, START, START, 10.0, &mut rng).unwrap();
        assert_eq!(payload[0], 0u8);                       // magic byte
        assert_eq!(&payload[1..5], &7i32.to_be_bytes());   // schema id
        assert!(payload.len() > 5);
    }

    #[test]
    fn storm_intensifies_from_cat1_to_cat5_along_the_track() {
        let start = Storm::at(0.0);
        let end = Storm::at(1.0);
        assert_eq!((start.category, end.category), (1, 5));
        assert!((start.lat - 11.5).abs() < 1e-9 && (start.lng + 90.0).abs() < 1e-9);
        assert!(end.lng < -150.0 && end.pc_hpa < 920.0 && end.rmw_km < start.rmw_km);
        let cats: Vec<i64> = (0..=20).map(|i| Storm::at(i as f64 / 20.0).category).collect();
        assert!(cats.windows(2).all(|w| w[0] <= w[1]), "category never weakens: {cats:?}");
    }

    #[test]
    fn eye_has_lowest_pressure_and_eyewall_the_strongest_wind() {
        let (mut fleet, mut rng) = swarm(1);
        let storm = Storm::at(0.5);
        let mut at = |x: f64| {
            (fleet[0].lat, fleet[0].lng) = offset(storm.lat, storm.lng, x * storm.rmw_km, 0.0);
            measure(&fleet[0], &storm, 5_000.0, &mut rng)
        };
        let (eye, wall, outer) = (at(0.1), at(1.0), at(8.0));
        assert_eq!((eye.band, wall.band, outer.band), ("eye", "eyewall", "outer"));
        assert_eq!(at(40.0).band, "outside");
        assert!(eye.pressure_hpa < wall.pressure_hpa && wall.pressure_hpa < outer.pressure_hpa);
        assert!(wall.wind_ms > eye.wind_ms && wall.wind_ms > outer.wind_ms);
        assert!(wall.rain_mmh > outer.rain_mmh);
    }

    /// Deploy fleet[i] and return it with the time it went on station.
    fn tracking(fleet: &mut [Sensor], i: usize, transit: f64) -> i64 {
        let s = &mut fleet[i];
        let mut t = START;
        while s.mission != Mission::Tracking {
            t += 10;
            assert!(t - START < 1800, "sensor never reached the swarm");
            let storm = Storm::at((t - START) as f64 / transit);
            advance(s, &storm, t, START, 10.0);
        }
        t
    }

    /// Distance from the eye in RMWs.
    fn rmw_from_eye(s: &Sensor, storm: &Storm) -> f64 {
        let (dn, de) = displacement((storm.lat, storm.lng), (s.lat, s.lng));
        dn.hypot(de) / storm.rmw_km
    }

    #[test]
    fn sensors_deploy_then_swarm_inside_the_storm() {
        let (mut fleet, _) = swarm(5);
        let transit = 3600.0;
        let mut t = tracking(&mut fleet, 1, transit); // puerto-quetzal, launches in minutes 0–10
        let s = &mut fleet[1];
        // The ±5% buzz and the storm's drift between samples stay inside these bounds.
        let alt_combined = s.alt_amp_ft * 1.55;
        let alt_min = (s.alt_center_ft - alt_combined).max(200.0);
        let alt_max = s.alt_center_ft + alt_combined;
        for _ in 0..360 {
            t += 10;
            let storm = Storm::at((t - START) as f64 / transit);
            advance(s, &storm, t, START, 10.0);
            let x = rmw_from_eye(s, &storm);
            assert!(x <= FLING_RMW.1 * 1.1, "r={x:.2} RMW beyond the outer storm");
            assert!(s.alt_ft >= alt_min * 0.95 && s.alt_ft <= alt_max * 1.05,
                    "alt_ft={:.0} outside [{alt_min:.0}, {alt_max:.0}]", s.alt_ft);
        }
    }

    #[test]
    fn each_sensor_keeps_diving_to_the_eyewall_and_flinging_out() {
        let (mut fleet, mut rng) = swarm(10);
        let transit = 3600.0;
        for i in [0, 2, 7] {
            let mut t = tracking(&mut fleet, i, transit);
            let s = &mut fleet[i];
            let legs = 12;
            let steps = (legs as f64 * s.leg_s / 10.0).ceil() as i64;
            let (mut lo, mut hi) = (f64::INFINITY, f64::NEG_INFINITY);
            let (mut wind_lo, mut wind_hi) = (f64::INFINITY, f64::NEG_INFINITY);
            let mut crossings = 0;
            let mut inside = None;
            for _ in 0..steps {
                t += 10;
                let storm = Storm::at((t - START) as f64 / transit);
                advance(s, &storm, t, START, 10.0);
                let x = rmw_from_eye(s, &storm);
                (lo, hi) = (lo.min(x), hi.max(x));
                let wind = measure(s, &storm, s.alt_ft, &mut rng).wind_ms;
                (wind_lo, wind_hi) = (wind_lo.min(wind), wind_hi.max(wind));
                let now_inside = x < 2.5;
                if inside.is_some_and(|was| was != now_inside) {
                    crossings += 1;
                }
                inside = Some(now_inside);
            }
            // Every leg crosses 2.5 RMW once: in on a dive, out on a fling.
            assert!(crossings >= legs - 2, "sensor {i}: only {crossings} crossings of 2.5 RMW in {legs} legs");
            assert!(lo < DIVE_RMW.1 * 1.06, "sensor {i}: never dived to the eyewall (min {lo:.2} RMW)");
            assert!(hi > FLING_RMW.0 * 0.94, "sensor {i}: never flung out (max {hi:.2} RMW)");
            assert!(wind_hi > 3.0 * wind_lo, "sensor {i}: wind only {wind_lo:.0}..{wind_hi:.0} m/s");
        }
    }

    #[test]
    fn swarm_fills_the_storm_at_every_moment() {
        let (fleet, _) = swarm(2000);
        let storm = Storm::at(0.5);
        for t in [START + 600, START + 1800, START + 3000] {
            let mut bins = [0usize; 4]; // < 1.5, 1.5–3.5, 3.5–6, ≥ 6 RMW
            for s in &fleet {
                let (lat, lng, _) = sensor_position(s, &storm, t as f64, START);
                let (dn, de) = displacement((storm.lat, storm.lng), (lat, lng));
                let x = dn.hypot(de) / storm.rmw_km;
                bins[[1.5, 3.5, 6.0].iter().filter(|&&b| x >= b).count()] += 1;
            }
            for (i, &n) in bins.iter().enumerate() {
                assert!(n > fleet.len() / 10, "t+{}s: radius bin {i} holds only {n} of {}: {bins:?}",
                        t - START, fleet.len());
            }
        }
    }
}

