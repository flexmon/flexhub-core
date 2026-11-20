//! `track_behaviour` stage: synthetic tracks, one rule at a time.

use std::sync::Arc;

use arrow::array::{Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use flexstream::engine::stage::{Stage, StageBatch, StageConfig, StageContext};
use flexstream::engine::stages::track_behaviour::{
    alerts_batch, AlertRow, TrackBehaviourConfig, TrackBehaviourStage, ZoneIndex, ZoneSource,
};

const STEP: i64 = 600; // ten minutes between reports
const T0: i64 = 1_800_000_000;

#[derive(Clone, Debug)]
struct Rep {
    e: String,
    t: i64,
    lat: f64,
    lon: f64,
    sog: f64,
    nav: &'static str,
    ty: &'static str,
}

fn rep(e: &str, t: i64, lat: f64, lon: f64, sog: f64, nav: &'static str, ty: &'static str) -> Rep {
    Rep { e: e.into(), t, lat, lon, sog, nav, ty }
}

fn batch(rows: &[Rep]) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("mmsi", DataType::Utf8, false),
        Field::new("sim_ts", DataType::Int64, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("lat", DataType::Float64, false),
        Field::new("lon", DataType::Float64, false),
        Field::new("sog_kn", DataType::Float32, false),
        Field::new("nav_status", DataType::Utf8, false),
        Field::new("ship_type", DataType::Utf8, false),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.e.as_str()).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.t).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| T0 + (r.t - T0) / 60).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.lat).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(rows.iter().map(|r| r.lon).collect::<Vec<_>>())),
            Arc::new(arrow::array::Float32Array::from(rows.iter().map(|r| r.sog as f32).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|r| r.nav).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|r| r.ty).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

const BASE: &str = r#"
entity: mmsi
time_column: sim_ts
event_time_column: event_ts
speed: sog_kn
nav_status: nav_status
entity_type: ship_type
repeat: 30m
"#;

fn stage(rules: &str, zones: &str) -> TrackBehaviourStage {
    let cfg: TrackBehaviourConfig = serde_yaml::from_str(&format!("{BASE}\n{rules}")).expect("config parses");
    let mut idx = ZoneIndex::default();
    if !zones.is_empty() {
        let src: ZoneSource = serde_yaml::from_str("{ path: inline }").unwrap();
        idx.add_geojson(zones, &src).unwrap();
    }
    TrackBehaviourStage::with_zones(&cfg, idx).expect("stage builds")
}

/// Feed reports grouped by time step; collect every alert row.
fn feed(s: &TrackBehaviourStage, mut rows: Vec<Rep>) -> Vec<AlertRow> {
    rows.sort_by_key(|r| r.t);
    let mut out = Vec::new();
    let mut i = 0;
    while i < rows.len() {
        let t = rows[i].t;
        let j = rows[i..].iter().position(|r| r.t != t).map_or(rows.len(), |k| i + k);
        out.extend(s.run(&batch(&rows[i..j])).unwrap());
        i = j;
    }
    out
}

fn of<'a>(alerts: &'a [AlertRow], kind: &str, entity: &str) -> Vec<&'a AlertRow> {
    alerts.iter().filter(|a| a.kind == kind && a.entity == entity).collect()
}

/// A square zone polygon of `half` degrees round a point.
fn square(kind: &str, name: &str, lat: f64, lon: f64, half: f64) -> String {
    format!(
        r#"{{"type":"Feature","properties":{{"kind":"{kind}","name":"{name}"}},"geometry":{{"type":"Polygon","coordinates":[[[{a},{b}],[{c},{b}],[{c},{d}],[{a},{d}],[{a},{b}]]]}}}}"#,
        a = lon - half,
        b = lat - half,
        c = lon + half,
        d = lat + half
    )
}

fn collection(features: &[String]) -> String {
    format!(r#"{{"type":"FeatureCollection","features":[{}]}}"#, features.join(","))
}

/// A fleet steaming east along a lane at `lat`, one report each per STEP.
fn lane_traffic(prefix: &str, n: usize, lat: f64, lon0: f64, hours: i64, rng: &mut StdRng) -> Vec<Rep> {
    let mut rows = Vec::new();
    for v in 0..n {
        let start = rng.gen_range(0.0..3.0);
        for k in 0..(hours * 3600 / STEP) {
            let lon = lon0 + start + 0.0333 * k as f64; // ≈ 12 kn
            rows.push(rep(&format!("{prefix}{v}"), T0 + k * STEP, lat + rng.gen_range(-0.03..0.03), lon, 12.0, "under_way", "tanker"));
        }
    }
    rows
}

#[test]
fn a_ship_that_goes_dark_where_coverage_is_good_is_flagged_and_one_in_a_satellite_gap_is_not() {
    let s = stage("gap: { min_gap: 2h, full_gap: 6h }", "");
    let mut rng = StdRng::seed_from_u64(1);
    // Busy coastal waters: 60 ships milling about, reporting every ten minutes.
    let mut rows = Vec::new();
    for v in 0..60 {
        for k in 0..(48 * 6) {
            rows.push(rep(&format!("c{v}"), T0 + k * STEP, 25.0 + rng.gen_range(-0.4..0.4), 57.5 + rng.gen_range(-0.4..0.4), 10.0, "under_way", "tanker"));
        }
    }
    // Mid-ocean: 40 ships whose reports drop out for 3–6 h now and then.
    for v in 0..40 {
        let mut k = 0;
        while k < 48 * 6 {
            rows.push(rep(&format!("o{v}"), T0 + k * STEP, -30.0 + rng.gen_range(-0.4..0.4), -20.0 + rng.gen_range(-0.4..0.4), 12.0, "under_way", "bulk"));
            k += if rng.gen_bool(0.02) { rng.gen_range(18..36) } else { 1 };
        }
    }
    // The dark one: in the busy waters, silent from 24 h to 40 h.
    for k in 0..(48 * 6) {
        if !(144..240).contains(&k) {
            rows.push(rep("dark", T0 + k * STEP, 25.1, 57.6 + 0.001 * k as f64, 10.0, "under_way", "tanker"));
        }
    }
    let alerts = feed(&s, rows);
    let dark = of(&alerts, "dark_period", "dark");
    assert!(!dark.is_empty(), "the dark ship is flagged");
    let start = dark.iter().find(|a| a.phase == "start").expect("a start");
    assert!(start.time - (T0 + 143 * STEP) <= 4 * 3600, "flagged while still dark, within 4 h: {} h", (start.time - T0 - 143 * STEP) as f64 / 3600.0);
    assert!(start.time < T0 + 240 * STEP, "before it reappears");
    let end = dark.iter().find(|a| a.phase == "end").expect("ends when it reports again");
    assert!((end.duration_s - 97.0 * STEP as f64).abs() < 2.0 * STEP as f64, "duration {}", end.duration_s);
    assert!(end.score > 0.8, "score {}", end.score);
    let mid_ocean: Vec<_> = alerts.iter().filter(|a| a.kind == "dark_period" && a.entity.starts_with('o')).collect();
    assert!(mid_ocean.is_empty(), "satellite gaps mid-ocean are not dark periods: {:?}", mid_ocean.first());
    assert!(alerts.iter().all(|a| a.kind != "dark_period" || a.entity == "dark"));
}

#[test]
fn loitering_outside_an_anchorage_is_flagged_and_inside_one_is_not() {
    let zones = collection(&[square("anchorage", "Test anchorage", 10.0, 10.0, 0.1)]);
    let s = stage("loiter: { max_speed_kn: 2, radius_km: 5, min_duration: 6h, exclude_zones: [anchorage], exclude_nav: [moored] }", &zones);
    let mut rng = StdRng::seed_from_u64(2);
    let mut rows = Vec::new();
    for k in 0..(12 * 6) {
        let t = T0 + k * STEP;
        rows.push(rep("drifter", t, 5.0 + rng.gen_range(-0.005..0.005), 5.0 + rng.gen_range(-0.005..0.005), 0.4, "at_anchor", "bulk"));
        rows.push(rep("waiting", t, 10.0 + rng.gen_range(-0.005..0.005), 10.0, 0.3, "at_anchor", "bulk"));
        rows.push(rep("berthed", t, 20.0, 20.0, 0.0, "moored", "bulk"));
        rows.push(rep("sailing", t, 0.0, 0.0333 * k as f64, 12.0, "under_way", "bulk"));
    }
    let alerts = feed(&s, rows);
    let l = of(&alerts, "loiter", "drifter");
    let start = l.iter().find(|a| a.phase == "start").expect("the drifter loiters");
    assert!((start.time - T0) >= 6 * 3600 && (start.time - T0) <= 6 * 3600 + 2 * STEP, "after 6 h: {}", start.time - T0);
    assert!(start.reason.contains("at_anchor"), "{}", start.reason);
    assert!(l.iter().any(|a| a.phase == "active"), "heartbeats while it lasts");
    for e in ["waiting", "berthed", "sailing"] {
        assert!(of(&alerts, "loiter", e).is_empty(), "{e} does not loiter");
    }
}

#[test]
fn two_ships_side_by_side_at_sea_are_an_encounter_and_ships_in_a_transfer_area_are_not() {
    let zones = collection(&[square("sts", "Transfer area", -10.0, 0.0, 0.2)]);
    let s = stage(
        "encounter: { distance_km: 2, max_speed_kn: 3, min_duration: 2h, exclude_zones: [sts], include_types: [tanker] }\nstate_ttl: 6h",
        &zones,
    );
    let mut rows = Vec::new();
    for k in 0..(10 * 6) {
        let t = T0 + k * STEP;
        // Side by side from 1 h to 6 h, then apart.
        let (sep, sog) = if (6..36).contains(&k) { (0.003, 0.4) } else { (0.5 + 0.01 * k as f64, 12.0) };
        rows.push(rep("a", t, 1.0, -4.0, sog, "under_way", "tanker"));
        rows.push(rep("b", t, 1.0 + sep, -4.0, sog, "under_way", "tanker"));
        // In the transfer area, all along.
        rows.push(rep("c", t, -10.0, 0.0, 0.3, "under_way", "tanker"));
        rows.push(rep("d", t, -10.002, 0.0, 0.3, "under_way", "tanker"));
        // Two fishing boats close together (not a type the rule watches).
        rows.push(rep("f1", t, 30.0, 30.0, 1.0, "fishing", "fishing"));
        rows.push(rep("f2", t, 30.001, 30.0, 1.0, "fishing", "fishing"));
    }
    let alerts = feed(&s, rows);
    for (me, other) in [("a", "b"), ("b", "a")] {
        let e = of(&alerts, "encounter", me);
        let start = e.iter().find(|x| x.phase == "start").unwrap_or_else(|| panic!("{me} has an encounter"));
        assert_eq!(start.other_entity, other);
        assert!(start.time - T0 >= 8 * STEP && start.time - T0 <= 20 * STEP, "after ≈ 2 h together: {}", start.time - T0);
        assert!(e.iter().any(|x| x.phase == "end"), "{me}'s encounter ends when they part");
    }
    for e in ["c", "d", "f1", "f2"] {
        assert!(of(&alerts, "encounter", e).is_empty(), "{e}: no encounter");
    }
}

#[test]
fn a_fishing_boat_inside_a_protected_area_is_flagged_and_a_tanker_passing_through_is_not() {
    let zones = collection(&[square("protected", "Protected Area Foxtrot", -5.0, 60.0, 0.5)]);
    let s = stage("zone_rules: [{ kind: protected, types: [fishing], min_duration: 1h, alert: protected_area_loiter }]", &zones);
    let mut rows = Vec::new();
    for k in 0..(10 * 6) {
        let t = T0 + k * STEP;
        // In from 2 h to 7 h.
        let lon = if (12..42).contains(&k) { 60.0 + 0.001 * k as f64 } else { 62.0 };
        rows.push(rep("kestrel", t, -5.0, lon, 3.0, "fishing", "fishing"));
        rows.push(rep("passer", t, -5.0, 58.0 + 0.05 * k as f64, 12.0, "under_way", "tanker"));
    }
    let alerts = feed(&s, rows);
    let z = of(&alerts, "protected_area_loiter", "kestrel");
    let start = z.iter().find(|a| a.phase == "start").expect("flagged");
    assert_eq!(start.zone, "Protected Area Foxtrot");
    assert!(start.time - T0 >= 18 * STEP && start.time - T0 <= 19 * STEP, "after an hour inside: {}", start.time - T0);
    let end = z.iter().find(|a| a.phase == "end").expect("ends on leaving");
    assert_eq!(end.time, T0 + 42 * STEP);
    assert!(of(&alerts, "protected_area_loiter", "passer").is_empty());
}

#[test]
fn leaving_a_busy_lane_is_a_departure_and_sailing_a_quiet_lane_is_not() {
    let s = stage("lane: { cell_resolution: 4, half_life: 48h, min_speed_kn: 5, min_density: 5, max_ratio: 0.1, history: 12, min_cells: 2 }", "");
    let mut rng = StdRng::seed_from_u64(3);
    let mut rows = lane_traffic("l", 80, 0.0, 0.0, 30, &mut rng);
    // The departing ship follows the lane for 15 h, then turns 90° off it for 6 h.
    for k in 0..(30 * 6) {
        let (lat, lon) = if k < 90 { (0.0, 1.0 + 0.0333 * k as f64) } else { (0.0333 * (k - 90) as f64, 1.0 + 0.0333 * 90.0) };
        if lat < 3.0 {
            rows.push(rep("leaver", T0 + 6 * 3600 + k * STEP, lat, lon, 12.0, "under_way", "bulk"));
        }
    }
    // A lone ship on its own quiet lane far away.
    for k in 0..(30 * 6) {
        rows.push(rep("lonely", T0 + k * STEP, -40.0, 100.0 + 0.0333 * k as f64, 12.0, "under_way", "bulk"));
    }
    let alerts = feed(&s, rows);
    let d = of(&alerts, "lane_departure", "leaver");
    let start = d.iter().find(|a| a.phase == "start").expect("the leaver departs its lane");
    let turned = T0 + 6 * 3600 + 90 * STEP;
    assert!(start.time > turned && start.time - turned <= 4 * 3600, "within 4 h of turning: {} h", (start.time - turned) as f64 / 3600.0);
    assert!(of(&alerts, "lane_departure", "lonely").is_empty(), "a quiet lane is not a departure");
    let lane_false: Vec<_> = alerts.iter().filter(|a| a.kind == "lane_departure" && a.entity.starts_with('l') && a.entity != "lonely" && a.entity != "leaver").collect();
    assert!(lane_false.is_empty(), "the lane's own traffic: {:?}", lane_false.first());
}

#[test]
fn a_one_report_glitch_is_ignored_and_a_displaced_track_is_a_position_jump() {
    let s = stage("kinematics: { max_speed_kn: 50, confirm: 2 }\nloiter: { min_duration: 1h }", "");
    let mut rows = Vec::new();
    for k in 0..(12 * 6) {
        let t = T0 + k * STEP;
        let lon = 30.0 + 0.0333 * k as f64;
        // glitchy: one report 200 km off at 2 h.
        let g = if k == 12 { 2.0 } else { 0.0 };
        rows.push(rep("glitchy", t, 40.0 + g, lon, 12.0, "under_way", "tanker"));
        // spoofed: from 3 h to 8 h its reports sit 4° south of the truth.
        let off = if (18..48).contains(&k) { -4.0 } else { 0.0 };
        rows.push(rep("spoofed", t, 43.0 + off, lon, 12.0, "under_way", "tanker"));
    }
    let alerts = feed(&s, rows);
    assert!(of(&alerts, "position_jump", "glitchy").is_empty(), "a glitch is not raised");
    assert_eq!(s.glitches(), 1);
    let j = of(&alerts, "position_jump", "spoofed");
    let start = j.iter().find(|a| a.phase == "start").expect("the displaced track is raised");
    assert_eq!(start.time, T0 + 19 * STEP, "on the second displaced report");
    let end = j.iter().find(|a| a.phase == "end").expect("ends when the reports come back");
    assert_eq!(end.time, T0 + 48 * STEP);
    assert_eq!(j.iter().filter(|a| a.phase == "start").count(), 1, "and does not start again");
    assert!(alerts.iter().all(|a| a.kind != "loiter"), "the displaced reports never feed the other rules");
}

#[test]
fn an_identity_change_is_one_alert() {
    let s = stage("identity: { fields: [name, imo] }", "");
    let schema = Schema::new(vec![
        Field::new("mmsi", DataType::Utf8, false),
        Field::new("sim_ts", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("imo", DataType::Utf8, false),
    ]);
    let b = |rows: &[(&str, i64, &str, &str)]| {
        RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
                Arc::new(StringArray::from(rows.iter().map(|r| r.3).collect::<Vec<_>>())),
            ],
        )
        .unwrap()
    };
    let mut alerts = s.run(&b(&[("m", T0, "MERIDIAN PRIDE", "IMO1"), ("n", T0, "", "")])).unwrap();
    alerts.extend(s.run(&b(&[("m", T0 + 600, "MERIDIAN PRIDE", "IMO1"), ("n", T0 + 600, "NEW NAME", "IMO9")])).unwrap());
    alerts.extend(s.run(&b(&[("m", T0 + 1200, "NOVA HORIZON", "IMO2")])).unwrap());
    assert_eq!(alerts.len(), 1, "{alerts:?}");
    assert_eq!((alerts[0].entity.as_str(), alerts[0].kind.as_str()), ("m", "identity_change"));
    assert!(alerts[0].reason.contains("MERIDIAN PRIDE → NOVA HORIZON") && alerts[0].reason.contains("IMO1 → IMO2"));
}

#[tokio::test]
async fn the_stage_emits_an_alerts_table() {
    let s = stage("loiter: { min_duration: 1h }", "");
    let mut last = None;
    for k in 0..12 {
        let b = batch(&[rep("x", T0 + k * STEP, 1.0, 1.0, 0.1, "under_way", "bulk")]);
        if let Some(out) = s.process(StageBatch::new(b, 0), &StageContext::test_default()).await.unwrap().pop() {
            last = Some(out.batch);
        }
    }
    let b = last.expect("alerts came out");
    let names: Vec<_> = b.schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, ["alert_id", "entity", "entity_type", "kind", "phase", "score", "reason", "lat", "lon", "time", "event_ts", "other_entity", "zone", "duration_s"]);
    assert_eq!(alerts_batch(&[]).unwrap().num_rows(), 0);
}

#[test]
fn config_parses_in_a_pipeline_and_zones_load_points_and_polygons() {
    let yaml = r#"
- type: track_behaviour
  entity: mmsi
  time_column: sim_ts
  gap: { min_gap: 2h }
  zone_rules: [{ kind: protected, types: [fishing], alert: protected_area_loiter }]
"#;
    let stages: Vec<StageConfig> = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(stages[0].type_name(), "track_behaviour");

    let mut idx = ZoneIndex::default();
    let ports = r#"{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"name":"Port A"},"geometry":{"type":"Point","coordinates":[10.0,50.0]}}]}"#;
    let src: ZoneSource = serde_yaml::from_str("{ path: ports, kind: port, radius_km: 30 }").unwrap();
    idx.add_geojson(ports, &src).unwrap();
    idx.add_geojson(&collection(&[square("restricted", "Box", 0.0, 0.0, 1.0)]), &serde_yaml::from_str("{ path: x }").unwrap()).unwrap();
    assert_eq!(idx.at(50.1, 10.1).len(), 1, "≈ 13 km from the port");
    assert!(idx.at(50.5, 10.0).is_empty(), "≈ 55 km away");
    assert_eq!(idx.zones[idx.at(50.0, 10.0)[0] as usize].kind, "port");
    assert_eq!(idx.zones[idx.at(0.5, -0.5)[0] as usize].name, "Box");
    assert!(idx.at(1.5, 0.0).is_empty());
}


#[test]
fn with_charted_lanes_leaving_them_is_a_departure_even_before_any_traffic_is_learned() {
    let dir = std::env::temp_dir().join(format!("tb-lanes-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("lanes.geojson");
    std::fs::write(&path, r#"{"type":"FeatureCollection","features":[{"type":"Feature","properties":{},"geometry":{"type":"LineString","coordinates":[[0,0],[20,0]]}}]}"#).unwrap();
    let s = stage(&format!("lane: {{ reference: {}, min_cells: 2 }}", path.display()), "");
    let mut rows = Vec::new();
    for k in 0..(20 * 6) {
        let t = T0 + k * STEP;
        // On the charted lane, alone: never a departure.
        rows.push(rep("alone", t, 0.02, 0.0333 * k as f64, 12.0, "under_way", "bulk"));
        // Turns north off it after 5 h.
        let (lat, lon) = if k < 30 { (0.0, 0.0333 * k as f64) } else { (0.0333 * (k - 30) as f64, 1.0) };
        rows.push(rep("leaver", t, lat, lon, 12.0, "under_way", "bulk"));
    }
    let alerts = feed(&s, rows);
    assert!(of(&alerts, "lane_departure", "alone").is_empty());
    let start = of(&alerts, "lane_departure", "leaver").into_iter().find(|a| a.phase == "start").expect("departure");
    let off = start.time - (T0 + 30 * STEP);
    assert!(off > 0 && off <= 5 * 3600, "within 5 h of turning off (a cell's buffer, then two quiet cells): {} h", off as f64 / 3600.0);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn coverage_zones_gate_dark_periods_and_a_glitch_before_a_silence_is_not_a_jump() {
    let zones = collection(&[
        r#"{"type":"Feature","properties":{"kind":"coverage","name":"Shore"},"geometry":{"type":"Point","coordinates":[0.0,0.0]}}"#.to_string(),
    ]);
    let s = {
        let cfg: TrackBehaviourConfig = serde_yaml::from_str(&format!(
            "{BASE}\ngap: {{ min_gap: 2h, full_gap: 6h, coverage_zones: [coverage] }}\nkinematics: {{ max_speed_kn: 50 }}"
        ))
        .unwrap();
        let mut idx = ZoneIndex::default();
        idx.add_geojson(&zones, &serde_yaml::from_str("{ path: x, radius_km: 150 }").unwrap()).unwrap();
        TrackBehaviourStage::with_zones(&cfg, idx).unwrap()
    };
    let mut rows = Vec::new();
    for k in 0..(24 * 6) {
        let t = T0 + k * STEP;
        // Near the shore, silent 4 h from 6 h (nothing learned: the zone vouches).
        if !(36..60).contains(&k) {
            rows.push(rep("near", t, 0.3, 0.3 + 0.001 * k as f64, 10.0, "under_way", "tanker"));
        }
        // Far out, silent 8 h.
        if !(36..84).contains(&k) {
            rows.push(rep("far", t, 20.0, 20.0 + 0.001 * k as f64, 10.0, "under_way", "tanker"));
        }
        // A silence of 5 h, then a glitch, then normal again.
        if !(60..90).contains(&k) {
            let lat = if k == 90 { 11.5 } else { 12.0 };
            rows.push(rep("late_glitch", t, lat + 1.5 * f64::from(k == 90), 30.0 + 0.03 * k as f64, 10.0, "under_way", "tanker"));
        }
        // Its very first report is a glitch.
        rows.push(rep("first_glitch", t, if k == 0 { 13.5 } else { 15.0 }, 31.0 + 0.03 * k as f64, 10.0, "under_way", "tanker"));
        // A glitch, then a 5 h silence, then normal again.
        if k == 20 {
            rows.push(rep("glitch", t, 11.5, 30.0, 10.0, "under_way", "tanker"));
        } else if !(21..51).contains(&k) {
            rows.push(rep("glitch", t, 10.0, 30.0 + 0.03 * k as f64, 10.0, "under_way", "tanker"));
        }
    }
    let alerts = feed(&s, rows);
    let near = of(&alerts, "dark_period", "near");
    let start = near.iter().find(|a| a.phase == "start").expect("dark near the shore");
    assert!(start.time - (T0 + 35 * STEP) <= 3 * 3600, "within 3 h: {}", start.time - T0 - 35 * STEP);
    assert!(of(&alerts, "dark_period", "far").is_empty(), "outside the receiver network");
    assert!(of(&alerts, "position_jump", "glitch").is_empty(), "a glitch then a silence is not a displaced track");
    assert!(of(&alerts, "position_jump", "late_glitch").is_empty(), "nor a silence then a glitch");
    assert!(of(&alerts, "position_jump", "first_glitch").is_empty(), "nor a glitch as the first report");
}

#[test]
fn every_open_alert_restates_once_per_repeat_whichever_rule_raised_it() {
    // The lane rule only re-evaluates on entering a new cell (here: hours apart), yet
    // its alert must appear every `repeat` (30 min) while open.
    let dir = std::env::temp_dir().join(format!("tb-heartbeat-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("lanes.geojson");
    std::fs::write(&path, r#"{"type":"FeatureCollection","features":[{"type":"Feature","properties":{},"geometry":{"type":"LineString","coordinates":[[0,0],[20,0]]}}]}"#).unwrap();
    let s = stage(&format!("lane: {{ reference: {}, min_cells: 1 }}", path.display()), "");
    let mut rows = Vec::new();
    for k in 0..(12 * 6) {
        // Off the lanes from the start, crawling north at 5 kn: a new cell every few hours.
        rows.push(rep("crawler", T0 + k * STEP, 3.0 + 0.0014 * k as f64, 10.0, 5.0, "under_way", "bulk"));
        rows.push(rep("other", T0 + k * STEP, 0.0, 0.0333 * k as f64, 12.0, "under_way", "bulk"));
    }
    let alerts = feed(&s, rows);
    let mine: Vec<_> = of(&alerts, "lane_departure", "crawler");
    let start = mine.iter().find(|a| a.phase == "start").expect("a departure").time;
    let times: Vec<i64> = mine.iter().filter(|a| a.time > start).map(|a| a.time).collect();
    assert!(times.len() >= 15, "restated through the 11 h it stays open: {}", times.len());
    for w in times.windows(2) {
        assert!(w[1] - w[0] <= 30 * 60 + STEP, "a gap of {} s between restatements", w[1] - w[0]);
    }
    std::fs::remove_dir_all(&dir).ok();
}
