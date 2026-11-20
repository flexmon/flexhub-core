//! Replay of a Skywatch simulator dry run (flex-local-demo, SIMULATION) through the
//! `acoustic_locate` stage, scored against the simulator's ground truth.
//!
//!   producer --scenario skywatch --skywatch-start-minutes 15 --dry-run-secs 180 \
//!            --dry-run-replay /tmp/skywatch-replay.ndjson.gz
//!   SKYWATCH_REPLAY=/tmp/skywatch-replay.ndjson.gz \
//!     cargo test -p flexstream --release --test acoustic_locate_replay -- --nocapture
//!
//! Skipped when `SKYWATCH_REPLAY` is unset. Scores (threats over the network only):
//! fix error (horizontal) against the true position at the fix's emission time; the
//! share of threat-seconds with a confirmed track within 1.5 km; time from a threat
//! entering the network (with 120 simulated seconds of the replay left) to the first
//! track shown (tentative or confirmed) and to its confirmed track; and false tracks
//! (no threat within 3 km). Targets (S3): median fix error ≤ 500 m, 90 % ≤ 1.5 km;
//! median time to a track shown ≤ 30 simulated seconds, to a confirmed one ≤ 60;
//! threat-seconds over the network with a confirmed track within 1.5 km ≥ 75 %.

use std::collections::{BTreeMap, HashMap};
use std::io::BufRead;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::acoustic_locate::{AcousticLocateConfig, AcousticLocateStage};

const R: f64 = 6_371_008.8;

fn ground(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let h = ((p2 - p1) / 2.0).sin().powi(2) + p1.cos() * p2.cos() * ((lon2 - lon1).to_radians() / 2.0).sin().powi(2);
    2.0 * R * h.sqrt().min(1.0).asin()
}

struct Det {
    sensor: String,
    event_ts: i64,
    arrival_ms: i64,
    lat: f64,
    lon: f64,
    level: f64,
    snr: f64,
    freq: f64,
    p_drone: f64,
    p_missile: f64,
}

/// A threat's true track: (sim_ts, lat, lon, alt, inside).
type Truth = Vec<(f64, f64, f64, f64, bool)>;

fn at(tr: &Truth, t: f64) -> Option<(f64, f64, f64, bool)> {
    let k = tr.partition_point(|p| p.0 < t);
    if k == 0 || k >= tr.len() {
        return None;
    }
    let (a, b) = (tr[k - 1], tr[k]);
    if b.0 - a.0 > 15.0 {
        return None;
    }
    let f = (t - a.0) / (b.0 - a.0);
    Some((a.1 + (b.1 - a.1) * f, a.2 + (b.2 - a.2) * f, a.3 + (b.3 - a.3) * f, a.4 && b.4))
}

fn batch(rows: &[Det]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sensor_id", DataType::Utf8, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("arrival_ms", DataType::Int64, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("level_db", DataType::Float64, false),
        Field::new("snr_db", DataType::Float64, false),
        Field::new("freq_hz", DataType::Float64, false),
        Field::new("class_drone", DataType::Float64, false),
        Field::new("class_missile", DataType::Float64, false),
    ]));
    let f = |get: fn(&Det) -> f64| -> ArrayRef { Arc::new(Float64Array::from(rows.iter().map(get).collect::<Vec<_>>())) };
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.sensor.as_str()).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.event_ts).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.arrival_ms).collect::<Vec<_>>())),
            f(|r| r.lat),
            f(|r| r.lon),
            f(|r| r.level),
            f(|r| r.snr),
            f(|r| r.freq),
            f(|r| r.p_drone),
            f(|r| r.p_missile),
        ],
    )
    .unwrap()
}

fn pct(v: &mut [f64], q: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(f64::total_cmp);
    v[((v.len() as f64 - 1.0) * q).round() as usize]
}

#[tokio::test]
async fn replay_scores_against_truth() {
    let Ok(path) = std::env::var("SKYWATCH_REPLAY") else {
        eprintln!("SKYWATCH_REPLAY unset: skipping the Skywatch replay");
        return;
    };
    // ── read ──
    let file = std::fs::File::open(&path).expect("replay file");
    let reader = std::io::BufReader::new(flate2::read::GzDecoder::new(file));
    let mut by_ts: BTreeMap<i64, Vec<Det>> = BTreeMap::new();
    let mut truth: HashMap<String, Truth> = HashMap::new();
    let mut class: HashMap<String, String> = HashMap::new();
    for line in reader.lines() {
        let line = line.unwrap();
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        if v["t"] == "d" {
            let d = Det {
                sensor: v["sensor_id"].as_str().unwrap().to_string(),
                event_ts: v["event_ts"].as_i64().unwrap(),
                arrival_ms: v["arrival_ms"].as_i64().unwrap(),
                lat: v["lat"].as_f64().unwrap(),
                lon: v["lon"].as_f64().unwrap(),
                level: v["level_db"].as_f64().unwrap(),
                snr: v["snr_db"].as_f64().unwrap(),
                freq: v["freq_hz"].as_f64().unwrap(),
                p_drone: v["class_drone"].as_f64().unwrap(),
                p_missile: v["class_missile"].as_f64().unwrap(),
            };
            by_ts.entry(d.event_ts).or_default().push(d);
        } else {
            let id = v["threat_id"].as_str().unwrap().to_string();
            class.insert(id.clone(), v["class"].as_str().unwrap().to_string());
            truth.entry(id).or_default().push((
                v["sim_ts"].as_f64().unwrap(),
                v["lat"].as_f64().unwrap(),
                v["lon"].as_f64().unwrap(),
                v["alt_m"].as_f64().unwrap(),
                v["inside"].as_bool().unwrap(),
            ));
        }
    }
    for t in truth.values_mut() {
        t.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
    let n_det: usize = by_ts.values().map(Vec::len).sum();
    eprintln!("replay: {} s, {n_det} detections, {} threats", by_ts.len(), truth.len());

    // ── run ──
    let yaml = std::env::var("SKYWATCH_LOCATE_YAML").unwrap_or_else(|_| "outputs: [tracks, fixes]\n".to_string());
    let cfg: AcousticLocateConfig = serde_yaml::from_str(&yaml).unwrap();
    let stage = AcousticLocateStage::new(&cfg).unwrap();
    let ctx = StageContext::test_default();
    let t_run = std::time::Instant::now();
    let mut out = Vec::new();
    let last = *by_ts.keys().last().unwrap();
    for (ts, rows) in &by_ts {
        out.extend(stage.process(StageBatch::new(batch(rows), *ts), &ctx).await.unwrap());
    }
    let mut flush = by_ts.values().next().unwrap()[0].clone_for(last + 60);
    flush.arrival_ms += 1_000_000;
    out.extend(stage.process(StageBatch::new(batch(&[flush]), last + 60), &ctx).await.unwrap());
    let secs = t_run.elapsed().as_secs_f64();
    eprintln!("stage: {:.0} ms per real second of detections", secs * 1000.0 / by_ts.len() as f64);

    // ── score fixes ──
    let col_f = |b: &RecordBatch, n: &str| -> Vec<f64> { b.column_by_name(n).unwrap().as_any().downcast_ref::<Float64Array>().unwrap().values().to_vec() };
    let col_s = |b: &RecordBatch, n: &str| -> Vec<String> {
        let a = b.column_by_name(n).unwrap().as_any().downcast_ref::<StringArray>().unwrap();
        (0..a.len()).map(|i| if a.is_null(i) { String::new() } else { a.value(i).to_string() }).collect()
    };
    let (mut err_h, mut err_v, mut far) = (Vec::new(), Vec::new(), 0usize);
    let mut n_fix = 0;
    let mut breakdown: BTreeMap<(bool, i32), (usize, usize)> = BTreeMap::new();
    for b in out.iter().filter(|b| b.table_name.as_deref() == Some("fixes")) {
        let (t, lat, lon, alt) = (col_f(&b.batch, "sim_ts"), col_f(&b.batch, "lat"), col_f(&b.batch, "lon"), col_f(&b.batch, "alt_m"));
        let sensors = b.batch.column_by_name("sensors").unwrap().as_any().downcast_ref::<arrow::array::Int32Array>().unwrap().clone();
        let followed = b.batch.column_by_name("followed").unwrap().as_any().downcast_ref::<arrow::array::BooleanArray>().unwrap().clone();
        for k in 0..b.batch.num_rows() {
            n_fix += 1;
            let key = (followed.value(k), sensors.value(k).min(10));
            let e = breakdown.entry(key).or_insert((0usize, 0usize));
            e.0 += 1;
            let near = truth.values().any(|tr| at(tr, t[k]).is_some_and(|p| ground(lat[k], lon[k], p.0, p.1) < 3000.0));
            if !near {
                e.1 += 1;
            }
            let best = truth
                .values()
                .filter_map(|tr| at(tr, t[k]).map(|p| (ground(lat[k], lon[k], p.0, p.1), (alt[k] - p.2).abs())))
                .min_by(|a, b| a.0.total_cmp(&b.0));
            match best {
                Some((h, v)) if h < 3000.0 => {
                    err_h.push(h);
                    err_v.push(v);
                }
                _ => far += 1,
            }
        }
    }
    // ── score tracks ──
    let mut covered: HashMap<String, (usize, usize)> = HashMap::new(); // threat → (seconds inside, seconds tracked)
    let mut first_inside: HashMap<String, f64> = HashMap::new();
    let mut first_tracked: HashMap<String, f64> = HashMap::new();
    let mut first_fixed: HashMap<String, f64> = HashMap::new();
    let (mut track_rows, mut false_rows) = (0usize, 0usize);
    let mut tracks_seen = std::collections::BTreeSet::new();
    let mut false_tracks = std::collections::BTreeSet::new();
    let mut by_slot: BTreeMap<i64, Vec<(f64, f64, f64, String)>> = BTreeMap::new();
    let mut track_err: Vec<f64> = Vec::new();
    let mut false_by: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    let mut tentative: BTreeMap<i64, Vec<(f64, f64, f64)>> = BTreeMap::new();
    for b in out.iter().filter(|b| b.table_name.as_deref() == Some("tracks")) {
        let (t, lat, lon, id) = (col_f(&b.batch, "sim_ts"), col_f(&b.batch, "lat"), col_f(&b.batch, "lon"), col_s(&b.batch, "track_id"));
        let (state_s, age, fixes) = (col_s(&b.batch, "state"), col_f(&b.batch, "age_s"), b.batch.column_by_name("fixes").unwrap().as_any().downcast_ref::<arrow::array::Int32Array>().unwrap().clone());
        for k in 0..b.batch.num_rows() {
            if state_s[k] == "dropped" {
                continue; // a hide marker, not a position
            }
            if state_s[k] == "tentative" {
                tentative.entry(b.epoch).or_default().push((t[k], lat[k], lon[k]));
                continue;
            }
            by_slot.entry(b.epoch).or_default().push((t[k], lat[k], lon[k], id[k].clone()));
            let near = truth.values().any(|tr| at(tr, t[k]).is_some_and(|p| ground(lat[k], lon[k], p.0, p.1) < 3000.0));
            let key = format!("{} age {} fixes {}", state_s[k], if age[k] < 10.0 { "<10" } else if age[k] < 20.0 { "10-20" } else { "20+" }, if fixes.value(k) < 6 { "<6" } else { "6+" });
            let e = false_by.entry(key).or_default();
            e.0 += 1;
            e.1 += (!near) as usize;
        }
    }
    for (k, (all, f)) in &false_by {
        eprintln!("  rows {k:32} {all:6}, false {f:5} ({:.0}%)", 100.0 * *f as f64 / *all as f64);
    }
    let t_mid = {
        let ts: Vec<f64> = by_slot.values().map(|r| r[0].0).collect();
        (ts[0] + ts[ts.len() - 1]) / 2.0
    };
    let (mut late_in, mut late_tr) = (0usize, 0usize);
    // Upper bound: threat-seconds with any fix within 1.5 km and 10 s.
    let mut fix_pts: Vec<(f64, f64, f64)> = Vec::new();
    for b in out.iter().filter(|b| b.table_name.as_deref() == Some("fixes")) {
        let (t, lat, lon) = (col_f(&b.batch, "sim_ts"), col_f(&b.batch, "lat"), col_f(&b.batch, "lon"));
        for k in 0..b.batch.num_rows() {
            fix_pts.push((t[k], lat[k], lon[k]));
        }
    }
    fix_pts.sort_by(|a, b| a.0.total_cmp(&b.0));
    let (mut fx_in, mut fx_hit) = (0usize, 0usize);
    for rows in by_slot.values() {
        let t = rows[0].0;
        for (id, tr) in &truth {
            let Some((la, lo, _, inside)) = at(tr, t) else { continue };
            if !inside {
                continue;
            }
            first_inside.entry(id.clone()).or_insert(t);
            let e = covered.entry(id.clone()).or_default();
            e.0 += 1;
            let hit = rows.iter().any(|r| ground(r.1, r.2, la, lo) < 1500.0);
            if hit {
                e.1 += 1;
                first_tracked.entry(id.clone()).or_insert(t);
            }
            if t > t_mid {
                late_in += 1;
                late_tr += hit as usize;
            }
            fx_in += 1;
            let i0 = fix_pts.partition_point(|f| f.0 < t - 10.0);
            if fix_pts[i0..].iter().take_while(|f| f.0 <= t + 10.0).any(|f| {
                at(tr, f.0).is_some_and(|p| ground(f.1, f.2, p.0, p.1) < 1500.0)
            }) {
                fx_hit += 1;
                first_fixed.entry(id.clone()).or_insert(t);
            }
        }
        for r in rows {
            if let Some(e) = truth.values().filter_map(|tr| at(tr, r.0).map(|p| ground(r.1, r.2, p.0, p.1))).min_by(f64::total_cmp) {
                if e < 3000.0 {
                    track_err.push(e);
                }
            }
            track_rows += 1;
            tracks_seen.insert(r.3.clone());
            let near = truth.values().any(|tr| at(tr, r.0).is_some_and(|p| ground(r.1, r.2, p.0, p.1) < 3000.0));
            if !near {
                false_rows += 1;
                false_tracks.insert(r.3.clone());
            }
        }
    }
    // Diagnostics: per threat, the tracks its fixes joined and whether any was confirmed.
    {
        let confirmed: std::collections::BTreeSet<String> = tracks_seen.clone();
        let mut per: HashMap<String, (usize, usize, std::collections::BTreeSet<String>)> = HashMap::new();
        for b in out.iter().filter(|b| b.table_name.as_deref() == Some("fixes")) {
            let (t, lat, lon, tid) = (col_f(&b.batch, "sim_ts"), col_f(&b.batch, "lat"), col_f(&b.batch, "lon"), col_s(&b.batch, "track_id"));
            for k in 0..b.batch.num_rows() {
                let best = truth.iter().filter_map(|(id, tr)| at(tr, t[k]).map(|p| (ground(lat[k], lon[k], p.0, p.1), id))).min_by(|a, b| a.0.total_cmp(&b.0));
                if let Some((e, id)) = best.filter(|b| b.0 < 1500.0) {
                    let _ = e;
                    let entry = per.entry(id.clone()).or_default();
                    entry.0 += 1;
                    if tid[k].is_empty() { entry.1 += 1; } else { entry.2.insert(tid[k].clone()); }
                }
            }
        }
        let n = per.len();
        let with_conf = per.values().filter(|v| v.2.iter().any(|t| confirmed.contains(t))).count();
        let mut fixes_per: Vec<f64> = per.values().map(|v| v.0 as f64).collect();
        let mut tracks_per: Vec<f64> = per.values().map(|v| v.2.len() as f64).collect();
        let unjoined: usize = per.values().map(|v| v.1).sum();
        let total: usize = per.values().map(|v| v.0).sum();
        eprintln!("diag: {n} threats with fixes; {with_conf} joined a confirmed track; fixes per threat median {:.0}; tracks per threat median {:.0}; unjoined fixes {unjoined}/{total}",
                  pct(&mut fixes_per, 0.5), pct(&mut tracks_per, 0.5));
    }
    let inside_s: usize = covered.values().map(|c| c.0).sum();
    let tracked_s: usize = covered.values().map(|c| c.1).sum();
    // Time to track: threats that entered the network during the replay (not at its start).
    let t_start = by_slot.values().next().map_or(0.0, |r| r[0].0) + 30.0;
    let t_end = by_slot.values().last().map_or(0.0, |r| r[0].0) - 120.0;
    let mut ttt: Vec<f64> = first_inside
        .iter()
        .filter(|(_, &t)| t > t_start && t < t_end)
        .map(|(id, &t)| first_tracked.get(id).map_or(f64::INFINITY, |&ft| ft - t))
        .collect();
    let mut ttf: Vec<f64> = first_inside
        .iter()
        .filter(|(_, &t)| t > t_start && t < t_end)
        .map(|(id, &t)| first_fixed.get(id).map_or(f64::INFINITY, |&ft| ft - t))
        .collect();
    let med_ttf = pct(&mut ttf, 0.5);
    let never = ttt.iter().filter(|v| v.is_infinite()).count();
    let n_ttt = ttt.len();

    let med_h = pct(&mut err_h, 0.5);
    let p90_h = pct(&mut err_h, 0.9);
    let med_v = pct(&mut err_v, 0.5);
    let med_ttt = pct(&mut ttt, 0.5);
    // Time to the first track shown at all: a tentative or confirmed track within 1.5 km.
    let mut first_shown: HashMap<String, f64> = first_tracked.clone();
    let mut t_rows = 0usize;
    let mut t_false = 0usize;
    for rows in tentative.values() {
        for r in rows {
            t_rows += 1;
            let mut near = false;
            for (id, tr) in &truth {
                if let Some(p) = at(tr, r.0) {
                    if ground(r.1, r.2, p.0, p.1) < 1500.0 {
                        near = true;
                        let e = first_shown.entry(id.clone()).or_insert(r.0);
                        if r.0 < *e {
                            *e = r.0;
                        }
                    }
                }
            }
            t_false += (!near) as usize;
        }
    }
    let mut tts: Vec<f64> = first_inside
        .iter()
        .filter(|(_, &t)| t > t_start && t < t_end)
        .map(|(id, &t)| first_shown.get(id).map_or(f64::INFINITY, |&ft| ft - t))
        .collect();
    let med_tts = pct(&mut tts, 0.5);
    for ((f, n), (all, far)) in &breakdown {
        eprintln!("  fixes {} sensors {n:>2}{}: {all:6}, far {far:6} ({:.0}%)", if *f { "followed" } else { "blind   " }, if *n == 10 { "+" } else { " " }, 100.0 * *far as f64 / *all as f64);
    }
    eprintln!("fixes: {n_fix} ({far} not within 3 km of any threat); horizontal error median {med_h:.0} m, 90% {p90_h:.0} m; height error median {med_v:.0} m");
    let (te50, te90) = (pct(&mut track_err.clone(), 0.5), pct(&mut track_err, 0.9));
    eprintln!("track rows: error to the nearest threat (< 3 km) median {te50:.0} m, 90% {te90:.0} m");
    eprintln!("tracks: {} ids ({} false: no threat within 3 km), {track_rows} rows ({false_rows} false)", tracks_seen.len(), false_tracks.len());
    eprintln!("coverage: {:.0}% of threat-seconds over the network have a track within 1.5 km ({:.0}% in the second half; {:.0}% have a fix within 10 s)",
              100.0 * tracked_s as f64 / inside_s.max(1) as f64, 100.0 * late_tr as f64 / late_in.max(1) as f64, 100.0 * fx_hit as f64 / fx_in.max(1) as f64);
    eprintln!("time to track (threats entering the network): median {med_ttt:.0} s simulated ({n_ttt} threats, {never} never tracked); to a first fix {med_ttf:.0} s; to a first track shown (tentative or confirmed) {med_tts:.0} s");
    eprintln!("tentative rows: {t_rows} ({t_false} with no threat within 1.5 km)");
    let _ = class;
    let coverage = tracked_s as f64 / inside_s.max(1) as f64;
    assert!(med_h <= 500.0, "median fix error {med_h:.0} m > 500 m");
    assert!(p90_h <= 1500.0, "90% fix error {p90_h:.0} m > 1.5 km");
    assert!(med_tts <= 30.0, "median time to a first track shown {med_tts:.0} s > 30 s");
    assert!(med_ttt <= 60.0, "median time to a confirmed track {med_ttt:.0} s > 60 s");
    assert!(coverage >= 0.75, "coverage {:.0}% < 75%", 100.0 * coverage);
}

impl Det {
    fn clone_for(&self, ts: i64) -> Det {
        Det { sensor: self.sensor.clone(), event_ts: ts, arrival_ms: self.arrival_ms, lat: self.lat, lon: self.lon, level: self.level, snr: self.snr, freq: self.freq, p_drone: self.p_drone, p_missile: self.p_missile }
    }
}
