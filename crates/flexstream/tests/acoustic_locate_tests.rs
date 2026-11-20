//! Tests for the `acoustic_locate` stage, driven by a small synthetic acoustic
//! network that follows the stage's input contract: sensors on a jittered 3.5 km
//! grid, sources flying straight lines and making a sound event every 5 s, each
//! sensor within earshot hearing it at emission + distance / c (exact spherical
//! geometry) with timing noise, a Doppler-shifted frequency and a classifier vote.
//! Time is compressed 10× (event_ts = the real second the sound arrives).
//!
//! Covered: 3D fix accuracy and a single track, missile / decoy / drone classes,
//! predicted target and time to it, slot and lateness handling, output shapes, and
//! config parsing through `StageConfig`. Dense streams of sources, false alarms and
//! drifted clocks are scored on realistic data by `acoustic_locate_replay`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use flexstream::engine::stage::{Stage, StageBatch, StageConfig, StageContext};
use flexstream::engine::stages::acoustic_locate::{
    contacts_schema, fixes_schema, tracks_schema, AcousticLocateConfig, AcousticLocateStage,
};

// ─── Synthetic network ────────────────────────────────────────────────────────

const LAT0: f64 = 49.5;
const LON0: f64 = 33.0;
const R: f64 = 6_371_008.8;
const C: f64 = 337.5;
const T0: i64 = 1_800_000_000;
const COMPRESSION: f64 = 10.0;

fn to_latlon(x: f64, y: f64) -> (f64, f64) {
    (LAT0 + (y / R).to_degrees(), LON0 + (x / (R * LAT0.to_radians().cos())).to_degrees())
}

fn to_xy(lat: f64, lon: f64) -> (f64, f64) {
    ((lon - LON0).to_radians() * R * LAT0.to_radians().cos(), (lat - LAT0).to_radians() * R)
}

fn ecef(lat: f64, lon: f64, alt: f64) -> [f64; 3] {
    let (la, lo) = (lat.to_radians(), lon.to_radians());
    let r = R + alt;
    [r * la.cos() * lo.cos(), r * la.cos() * lo.sin(), r * la.sin()]
}

fn dist(a: [f64; 3], b: [f64; 3]) -> f64 {
    ((a[0] - b[0]).powi(2) + (a[1] - b[1]).powi(2) + (a[2] - b[2]).powi(2)).sqrt()
}

struct Sensor {
    id: String,
    lat: f64,
    lon: f64,
    pos: [f64; 3],
    /// Clock error, seconds (a sensor that lost GNSS).
    clock: f64,
}

fn network(rng: &mut StdRng, half_km: f64) -> Vec<Sensor> {
    let mut out = Vec::new();
    let step = 3500.0;
    let n = (half_km * 1000.0 / step) as i32;
    for i in -n..=n {
        for j in -n..=n {
            let x = i as f64 * step + rng.gen_range(-800.0..800.0);
            let y = j as f64 * step + rng.gen_range(-800.0..800.0);
            let (lat, lon) = to_latlon(x, y);
            out.push(Sensor { id: format!("S{:04}", out.len()), lat, lon, pos: ecef(lat, lon, 4.0), clock: 0.0 });
        }
    }
    out
}

#[derive(Clone, Copy)]
struct Source {
    x: f64,
    y: f64,
    vx: f64,
    vy: f64,
    alt: f64,
    f0: f64,
    p_missile: f64,
    /// First sound event, seconds.
    phase: f64,
    /// Hearing range, metres.
    range: f64,
}

impl Source {
    fn drone(x: f64, y: f64, heading_deg: f64, speed: f64, alt: f64) -> Self {
        let h = heading_deg.to_radians();
        Self { x, y, vx: speed * h.sin(), vy: speed * h.cos(), alt, f0: 115.0, p_missile: 0.05, phase: 0.0, range: 7000.0 }
    }

    fn at(&self, t: f64) -> (f64, f64, f64) {
        (self.x + self.vx * t, self.y + self.vy * t, self.alt)
    }

    fn ecef_at(&self, t: f64) -> [f64; 3] {
        let (x, y, z) = self.at(t);
        let (lat, lon) = to_latlon(x, y);
        ecef(lat, lon, z)
    }
}

#[derive(Clone)]
struct Row {
    sensor: String,
    event_ts: i64,
    arrival_ms: i64,
    lat: f64,
    lon: f64,
    snr: f64,
    freq: f64,
    p_drone: f64,
    p_missile: f64,
}

/// Every detection of `sources` over `secs` simulated seconds (sound events every 5 s).
fn simulate(sensors: &[Sensor], sources: &[Source], secs: f64, rng: &mut StdRng) -> Vec<Row> {
    let mut rows = Vec::new();
    for src in sources {
        let mut te = src.phase;
        while te < secs {
            let p = src.ecef_at(te);
            let (px, py, _) = src.at(te);
            let v_next = src.ecef_at(te + 1.0);
            let vel = [v_next[0] - p[0], v_next[1] - p[1], v_next[2] - p[2]];
            for s in sensors {
                let (sx, sy) = to_xy(s.lat, s.lon);
                let ground = (sx - px).hypot(sy - py);
                let p_hear = if ground < src.range * 0.85 { 1.0 } else if ground < src.range { 0.5 } else { 0.0 };
                if rng.gen::<f64>() >= p_hear {
                    continue;
                }
                let d = dist(s.pos, p);
                let snr = 30.0 - 20.0 * (d / 1000.0).log10();
                let sigma = 0.002 + 0.05 * 10f64.powf(-snr / 20.0);
                let arrival = te + d / C + gauss(rng) * sigma + s.clock;
                let los = [(s.pos[0] - p[0]) / d, (s.pos[1] - p[1]) / d, (s.pos[2] - p[2]) / d];
                let v_rad = vel[0] * los[0] + vel[1] * los[1] + vel[2] * los[2];
                rows.push(Row {
                    sensor: s.id.clone(),
                    event_ts: T0 + (arrival / COMPRESSION).floor() as i64,
                    arrival_ms: (arrival * 1000.0).round() as i64,
                    lat: s.lat,
                    lon: s.lon,
                    snr,
                    freq: src.f0 * C / (C - v_rad),
                    p_drone: 0.9 - src.p_missile * 0.8,
                    p_missile: src.p_missile,
                });
            }
            te += 5.0;
        }
    }
    rows
}

fn gauss(rng: &mut StdRng) -> f64 {
    let u: f64 = rng.gen::<f64>().max(1e-12);
    (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * rng.gen::<f64>()).cos()
}

fn batch(rows: &[Row]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sensor_id", DataType::Utf8, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("arrival_ms", DataType::Int64, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("snr_db", DataType::Float64, false),
        Field::new("freq_hz", DataType::Float64, false),
        Field::new("class_drone", DataType::Float64, false),
        Field::new("class_missile", DataType::Float64, false),
    ]));
    let f = |get: fn(&Row) -> f64| -> ArrayRef { Arc::new(Float64Array::from(rows.iter().map(get).collect::<Vec<_>>())) };
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.sensor.as_str()).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.event_ts).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.arrival_ms).collect::<Vec<_>>())),
            f(|r| r.lat),
            f(|r| r.lon),
            f(|r| r.snr),
            f(|r| r.freq),
            f(|r| r.p_drone),
            f(|r| r.p_missile),
        ],
    )
    .unwrap()
}

/// Feed the rows one real second at a time (then a far-future row to close every
/// slot); returns the named output batches.
async fn run(stage: &AcousticLocateStage, mut rows: Vec<Row>) -> Vec<StageBatch> {
    let ctx = StageContext::test_default();
    stage.init(&ctx).await.unwrap();
    rows.sort_by_key(|r| (r.event_ts, r.arrival_ms));
    let mut out = Vec::new();
    let mut i = 0;
    while i < rows.len() {
        let ts = rows[i].event_ts;
        let j = rows[i..].iter().position(|r| r.event_ts != ts).map_or(rows.len(), |k| i + k);
        out.extend(stage.process(StageBatch::new(batch(&rows[i..j]), ts), &ctx).await.unwrap());
        i = j;
    }
    let last = rows.last().map_or(T0, |r| r.event_ts);
    let mut flush = rows[0].clone();
    flush.event_ts = last + 100;
    flush.arrival_ms = (last + 100 - T0) * 10_000;
    out.extend(stage.process(StageBatch::new(batch(&[flush]), last + 100), &ctx).await.unwrap());
    out
}

fn stage(yaml: &str) -> AcousticLocateStage {
    let cfg: AcousticLocateConfig = serde_yaml::from_str(yaml).unwrap();
    AcousticLocateStage::new(&cfg).unwrap()
}

fn table<'a>(out: &'a [StageBatch], name: &str) -> Vec<&'a RecordBatch> {
    out.iter().filter(|b| b.table_name.as_deref() == Some(name)).map(|b| &b.batch).collect()
}

fn f64s(b: &RecordBatch, name: &str) -> Vec<f64> {
    b.column_by_name(name).unwrap().as_any().downcast_ref::<Float64Array>().unwrap().iter().map(|v| v.unwrap_or(f64::NAN)).collect()
}

fn strs(b: &RecordBatch, name: &str) -> Vec<String> {
    let a = b.column_by_name(name).unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    (0..a.len()).map(|i| if a.is_null(i) { String::new() } else { a.value(i).to_string() }).collect()
}

fn i32s(b: &RecordBatch, name: &str) -> Vec<i32> {
    b.column_by_name(name).unwrap().as_any().downcast_ref::<Int32Array>().unwrap().values().to_vec()
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

const ALL: &str = "outputs: [tracks, contacts, fixes]\n";

// ─── Tests ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn fixes_locate_a_drone_in_3d() {
    let mut rng = StdRng::seed_from_u64(1);
    let sensors = network(&mut rng, 30.0);
    let src = Source::drone(-8000.0, -6000.0, 60.0, 50.0, 800.0);
    let rows = simulate(&sensors, &[src], 200.0, &mut rng);
    let out = run(&stage(ALL), rows).await;
    let (mut eh, mut ev, mut n) = (Vec::new(), Vec::new(), 0);
    for b in table(&out, "fixes") {
        let (t, lat, lon, alt) = (f64s(b, "sim_ts"), f64s(b, "lat"), f64s(b, "lon"), f64s(b, "alt_m"));
        for k in 0..b.num_rows() {
            let (x, y) = to_xy(lat[k], lon[k]);
            let (tx, ty, tz) = src.at(t[k]);
            eh.push((x - tx).hypot(y - ty));
            ev.push((alt[k] - tz).abs());
            n += 1;
        }
    }
    assert!(n >= 36, "{n} fixes of 40 sound events");
    assert!(median(eh.clone()) < 60.0, "median horizontal error {:.0} m", median(eh));
    assert!(median(ev.clone()) < 250.0, "median height error {:.0} m", median(ev));
    // One confirmed track, following the drone.
    let tracks = table(&out, "tracks");
    let ids: std::collections::BTreeSet<String> = tracks.iter().flat_map(|b| strs(b, "track_id")).collect();
    assert_eq!(ids.len(), 1, "one track: {ids:?}");
    let last = tracks.last().unwrap();
    let speed = f64s(last, "speed_kmh")[0];
    assert!((speed - 180.0).abs() < 25.0, "speed {speed:.0} km/h");
    let heading = f64s(last, "heading_deg")[0];
    assert!((heading - 60.0).abs() < 8.0, "heading {heading:.0}°");
    assert_eq!(strs(last, "class")[0], "drone");
}

#[tokio::test]
async fn classes_from_speed_vote_and_source_frequency() {
    let mut rng = StdRng::seed_from_u64(4);
    let sensors = network(&mut rng, 40.0);
    let drone = Source::drone(-20000.0, -20000.0, 0.0, 50.0, 900.0);
    let mut decoy = Source::drone(20000.0, -20000.0, 0.0, 45.0, 700.0);
    decoy.f0 = 160.0;
    let mut missile = Source::drone(-30000.0, 10000.0, 90.0, 230.0, 60.0);
    missile.p_missile = 0.85;
    missile.range = 11000.0;
    let rows = simulate(&sensors, &[drone, decoy, missile], 240.0, &mut rng);
    let out = run(&stage(ALL), rows).await;
    // The class of each track at its last row, by where it is.
    let mut seen = std::collections::HashMap::new();
    for b in table(&out, "tracks") {
        let (ids, cls, lon) = (strs(b, "track_id"), strs(b, "class"), f64s(b, "lon"));
        for k in 0..b.num_rows() {
            seen.insert(ids[k].clone(), (cls[k].clone(), lon[k]));
        }
    }
    let classes: std::collections::BTreeSet<String> = seen.values().map(|v| v.0.clone()).collect();
    assert!(classes.contains("drone") && classes.contains("decoy") && classes.contains("missile"), "{seen:?}");
    for (cls, lon) in seen.values() {
        let (x, _) = to_xy(LAT0, *lon);
        match cls.as_str() {
            "drone" => assert!(x < 0.0, "the drone flies in the west"),
            "decoy" => assert!(x > 0.0, "the decoy flies in the east"),
            _ => {}
        }
    }
}

#[tokio::test]
async fn predicts_the_target_and_the_time_to_reach_it() {
    let mut rng = StdRng::seed_from_u64(5);
    let sensors = network(&mut rng, 30.0);
    let src = Source::drone(-15000.0, -15000.0, 45.0, 50.0, 800.0);
    let (alat, alon) = to_latlon(40000.0, 40000.0); // ahead, on its course
    let (blat, blon) = to_latlon(-40000.0, 40000.0); // off to the side
    let yaml = format!(
        "outputs: [tracks]\ntargets: [{{ name: Alpha, lat: {alat}, lon: {alon} }}, {{ name: Bravo, lat: {blat}, lon: {blon} }}]\n"
    );
    let out = run(&stage(&yaml), simulate(&sensors, &[src], 200.0, &mut rng)).await;
    let last = &out.last().unwrap().batch;
    assert_eq!(strs(last, "predicted_target")[0], "Alpha");
    let (t, eta) = (f64s(last, "sim_ts")[0], f64s(last, "eta_s")[0]);
    let (x, y, _) = src.at(t);
    let expect = (40000.0 - x).hypot(40000.0 - y) / 50.0;
    assert!((eta - expect).abs() / expect < 0.15, "eta {eta:.0} s, expected {expect:.0}");
}

#[tokio::test]
async fn slots_wait_for_lateness_and_late_rows_are_dropped() {
    let mut rng = StdRng::seed_from_u64(6);
    let sensors = network(&mut rng, 20.0);
    let src = Source::drone(-5000.0, 0.0, 90.0, 50.0, 500.0);
    let mut rows = simulate(&sensors, &[src], 120.0, &mut rng);
    rows.sort_by_key(|r| (r.event_ts, r.arrival_ms));
    let st = stage("outputs: [fixes]\nlateness: 8s\n");
    let ctx = StageContext::test_default();
    let first = rows[0].event_ts;
    // Nothing closes until a row 8 s past the first slot's end has arrived.
    let early: Vec<Row> = rows.iter().filter(|r| r.event_ts < first + 9).cloned().collect();
    let out = st.process(StageBatch::new(batch(&early), first), &ctx).await.unwrap();
    assert!(out.is_empty(), "no slot is ready yet");
    let next: Vec<Row> = rows.iter().filter(|r| r.event_ts == first + 9).cloned().collect();
    let out = st.process(StageBatch::new(batch(&next), first + 9), &ctx).await.unwrap();
    assert_eq!(out.len(), 1, "the first slot closes");
    assert_eq!(out[0].epoch, first);
    // A row for the closed slot is dropped (and counted as a warning).
    let late = vec![rows[0].clone()];
    let before = ctx.metrics.warnings_total.with_label_values(&["acoustic_locate_late"]).get();
    st.process(StageBatch::new(batch(&late), first), &ctx).await.unwrap();
    assert_eq!(ctx.metrics.warnings_total.with_label_values(&["acoustic_locate_late"]).get(), before + 1);
}

#[tokio::test]
async fn outputs_have_their_schemas() {
    let mut rng = StdRng::seed_from_u64(7);
    let sensors = network(&mut rng, 25.0);
    let out = run(&stage(ALL), simulate(&sensors, &[Source::drone(-6000.0, 0.0, 90.0, 50.0, 700.0)], 120.0, &mut rng)).await;
    for (name, schema) in [("tracks", tracks_schema()), ("contacts", contacts_schema()), ("fixes", fixes_schema())] {
        let t = table(&out, name);
        assert!(!t.is_empty(), "{name} emitted");
        for b in t {
            assert_eq!(b.schema(), schema, "{name} schema");
        }
    }
    let c = table(&out, "contacts");
    let hues: Vec<i32> = c.iter().flat_map(|b| i32s(b, "track_hue")).collect();
    assert!(hues.iter().all(|&h| (0..=12).contains(&h)), "a track colour 1..12, or 0 for a released sensor");
    // A single output is unnamed.
    let single = run(&stage("outputs: [tracks]\n"), simulate(&sensors, &[Source::drone(-6000.0, 0.0, 90.0, 50.0, 700.0)], 120.0, &mut rng)).await;
    assert!(single.iter().all(|b| b.table_name.is_none()));
}

#[tokio::test]
async fn halos_and_tracks_clear_when_a_source_is_gone() {
    let mut rng = StdRng::seed_from_u64(8);
    let sensors = network(&mut rng, 35.0);
    // A flies for two minutes and falls silent; B appears later elsewhere, so slots
    // keep closing after A is gone.
    let a = Source::drone(-20000.0, -10000.0, 90.0, 50.0, 700.0);
    let mut rows = simulate(&sensors, &[a], 120.0, &mut rng);
    let mut b = Source::drone(10000.0, 15000.0, 180.0, 50.0, 700.0);
    b.phase = 200.0;
    rows.extend(simulate(&sensors, &[b], 420.0, &mut rng));
    let out = run(&stage("outputs: [tracks, contacts]\n"), rows).await;
    // A's track (the first one) ends with one `dropped` row, after its last shown row.
    let mut a_rows: Vec<(i64, String)> = Vec::new();
    for t in out.iter().filter(|x| x.table_name.as_deref() == Some("tracks")) {
        let (id, st) = (strs(&t.batch, "track_id"), strs(&t.batch, "state"));
        for k in 0..t.batch.num_rows() {
            if id[k] == "K00000" {
                a_rows.push((t.epoch, st[k].clone()));
            }
        }
    }
    assert!(a_rows.len() > 5, "A was tracked");
    let dropped: Vec<&(i64, String)> = a_rows.iter().filter(|r| r.1 == "dropped").collect();
    assert_eq!(dropped.len(), 1, "one dropped row: {a_rows:?}");
    assert_eq!(a_rows.last().unwrap().1, "dropped", "and it is the last");
    // Every sensor that located A is released (hue 0) after its last contact.
    let mut last_hue: std::collections::HashMap<String, i32> = std::collections::HashMap::new();
    let mut released = 0;
    for c in out.iter().filter(|x| x.table_name.as_deref() == Some("contacts")) {
        let (sid, hue) = (strs(&c.batch, "sensor_id"), i32s(&c.batch, "track_hue"));
        for k in 0..c.batch.num_rows() {
            if hue[k] == 0 {
                released += 1;
                assert!(last_hue.get(&sid[k]).is_some_and(|&h| h > 0), "a release follows a contact");
            }
            last_hue.insert(sid[k].clone(), hue[k]);
        }
    }
    assert!(released > 0, "sensors are released");
    assert!(last_hue.values().all(|&h| h == 0), "no sensor is left lit once the sources are gone");
}

#[test]
fn config_parses_through_stage_config() {
    let yaml = "type: acoustic_locate\nlateness: 9s\nsound_speed_ms: 340\noutputs: [tracks, contacts]\ntrack: { coast_s: 25 }\ntargets: [{ name: A, lat: 1.0, lon: 2.0 }]\n";
    let sc: StageConfig = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(sc.type_name(), "acoustic_locate");
    let StageConfig::AcousticLocate { config } = sc else { panic!("wrong variant") };
    assert_eq!(config.lateness, "9s");
    assert_eq!(config.sound_speed_ms, 340.0);
    assert_eq!(config.track.coast_s, 25.0);
    assert_eq!(config.track.confirm_fixes, 2, "defaults fill the rest");
    assert!(AcousticLocateStage::new(&config).is_ok());
    let bad: AcousticLocateConfig = serde_yaml::from_str("min_sensors: 4\n").unwrap();
    assert!(AcousticLocateStage::new(&bad).is_err(), "four sensors fit any arrivals: no check");
}
