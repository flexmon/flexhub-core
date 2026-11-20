//! `anomaly_score` stage: synthetic series with known departures.

use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use flexstream::engine::stage::{Stage, StageBatch, StageConfig, StageContext};
use flexstream::engine::stages::anomaly_score::{test_score, AnomalyScoreConfig, AnomalyScoreStage, Ewm};

fn stage(yaml: &str) -> AnomalyScoreStage {
    let cfg: AnomalyScoreConfig = serde_yaml::from_str(yaml).expect("config parses");
    AnomalyScoreStage::new(&cfg).expect("stage builds")
}

/// One batch: (key, peer, t, x, skip).
fn batch(rows: &[(&str, &str, i64, f64, bool)]) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("ship", DataType::Utf8, false),
        Field::new("t", DataType::Int64, false),
        Field::new("x", DataType::Float32, true),
        Field::new("defrost", DataType::Boolean, false),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            Arc::new(arrow::array::Float32Array::from(rows.iter().map(|r| r.3 as f32).collect::<Vec<_>>())),
            Arc::new(BooleanArray::from(rows.iter().map(|r| r.4).collect::<Vec<_>>())),
        ],
    )
    .unwrap()
}

async fn run(s: &AnomalyScoreStage, b: RecordBatch) -> Option<RecordBatch> {
    s.process(StageBatch::new(b, 0), &StageContext::test_default()).await.unwrap().pop().map(|b| b.batch)
}

fn f64s(b: &RecordBatch, name: &str) -> Vec<Option<f64>> {
    let a = b.column_by_name(name).unwrap_or_else(|| panic!("no column {name}"));
    let a = a.as_any().downcast_ref::<Float64Array>().unwrap();
    (0..a.len()).map(|i| a.is_valid(i).then(|| a.value(i))).collect()
}

fn strs(b: &RecordBatch, name: &str) -> Vec<String> {
    let a = b.column_by_name(name).unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    (0..a.len()).map(|i| a.value(i).to_string()).collect()
}

#[test]
fn ewm_learns_mean_and_variance() {
    let mut e = Ewm::default();
    let mut rng = StdRng::seed_from_u64(1);
    for _ in 0..5000 {
        e.update(10.0 + rng.gen_range(-1.0..1.0), 0.01);
    }
    assert!((e.mean - 10.0).abs() < 0.1, "{}", e.mean);
    assert!((e.var.sqrt() - (1.0f64 / 3.0).sqrt()).abs() < 0.08, "{}", e.var.sqrt());
    assert!(e.z(10.0, 10, 1e-6).unwrap().abs() < 0.3);
    assert!(Ewm::default().z(1.0, 10, 1e-6).is_none(), "no history, no z");
    assert!((test_score(4.0, 4.0) - 0.5).abs() < 1e-12);
    assert!(test_score(8.0, 4.0) > 0.93 && test_score(1.0, 4.0) < 0.05);
}

#[tokio::test]
async fn a_spike_scores_and_normal_noise_does_not() {
    let s = stage("{ key: [id], time_column: t, metrics: [{ column: x, half_life: 6h }] }");
    let mut rng = StdRng::seed_from_u64(2);
    let mut flagged_normal = 0;
    for k in 0..200i64 {
        let x = 20.0 + rng.gen_range(-0.5..0.5);
        let out = run(&s, batch(&[("a", "s", k * 600, x, false)])).await.unwrap();
        if f64s(&out, "anomaly_score")[0].unwrap() >= 0.5 {
            flagged_normal += 1;
        }
    }
    assert_eq!(flagged_normal, 0, "uniform noise never reaches 4 σ");
    let out = run(&s, batch(&[("a", "s", 200 * 600, 26.0, false)])).await.unwrap();
    let z = f64s(&out, "x_z")[0].unwrap();
    assert!(z > 10.0, "z {z}");
    assert!(f64s(&out, "anomaly_score")[0].unwrap() > 0.99);
    assert!(strs(&out, "anomaly_reason")[0].starts_with("x:z=+"), "{:?}", strs(&out, "anomaly_reason"));
    // The spike was learned clipped: the next normal value is still normal.
    let out = run(&s, batch(&[("a", "s", 201 * 600, 20.0, false)])).await.unwrap();
    assert!(f64s(&out, "anomaly_score")[0].unwrap() < 0.5);
}

#[tokio::test]
async fn cusum_catches_a_slow_drift_that_z_misses() {
    let s = stage("{ key: [id], time_column: t, metrics: [{ column: x, half_life: 48h, cusum: { k: 0.5, h: 8 }, direction: down }] }");
    let mut rng = StdRng::seed_from_u64(3);
    let (mut first_cusum, mut max_z) = (None, 0.0f64);
    for k in 0..300i64 {
        // Steady for 100 h, then drifting down 0.02 per hour (≈ 0.07 σ per hour).
        let drift = if k > 100 { -0.02 * (k - 100) as f64 } else { 0.0 };
        let x = 5.0 + drift + rng.gen_range(-0.5..0.5);
        let out = run(&s, batch(&[("c", "s", k * 3600, x, false)])).await.unwrap();
        if let Some(z) = f64s(&out, "x_z")[0] {
            if k > 100 && first_cusum.is_none() {
                max_z = max_z.max(-z);
            }
        }
        if first_cusum.is_none() && strs(&out, "anomaly_reason")[0].contains("cusum_down") {
            first_cusum = Some(k);
        }
    }
    let k = first_cusum.expect("CUSUM fires on the drift");
    assert!(k > 100 && k < 200, "fired at {k} h");
    assert!(max_z < 4.0, "z never got there before the CUSUM did: {max_z:.1}");
}

#[tokio::test]
async fn a_unit_working_harder_than_its_peers_stands_out() {
    // 50 units on a ship; the ambient swings their duty together; unit 7 wears out.
    let s = stage("{ key: [id], time_column: t, metrics: [{ column: x, half_life: 24h, z_threshold: 4, peer: { key: [ship], half_life_samples: 100 }, direction: up }] }");
    let mut rng = StdRng::seed_from_u64(4);
    let mut first_peer = None;
    let mut false_peers = 0;
    for h in 0..96i64 {
        let weather = 40.0 + 15.0 * (h as f64 / 12.0).sin();
        let rows: Vec<(String, f64)> = (0..50)
            .map(|u| {
                let wear = if u == 7 && h > 48 { 2.0 * (h - 48) as f64 } else { 0.0 };
                (format!("u{u}"), (weather + wear + rng.gen_range(-3.0..3.0)).min(100.0))
            })
            .collect();
        let rs: Vec<(&str, &str, i64, f64, bool)> = rows.iter().map(|(id, x)| (id.as_str(), "ship1", h * 3600, *x, false)).collect();
        let out = run(&s, batch(&rs)).await.unwrap();
        let reasons = strs(&out, "anomaly_reason");
        for (u, r) in reasons.iter().enumerate() {
            if r.contains("peer_z") {
                if u == 7 {
                    first_peer.get_or_insert(h);
                } else {
                    false_peers += 1;
                }
            }
        }
    }
    let h = first_peer.expect("the worn unit stands out from its peers");
    assert!(h > 48 && h < 62, "at {h} h");
    assert_eq!(false_peers, 0, "the weather moves them all together: no peer flags");
}

#[tokio::test]
async fn skipped_rows_are_neither_scored_nor_learned_and_anomalous_mode_filters() {
    let s = stage("{ key: [id], time_column: t, emit: anomalous, metrics: [{ column: x, skip_when: [defrost] }] }");
    let mut rng = StdRng::seed_from_u64(5);
    for k in 0..100i64 {
        let defrost = k % 8 == 0;
        let x = if defrost { 15.0 } else { -18.0 + rng.gen_range(-0.3..0.3) };
        let out = run(&s, batch(&[("r", "s", k * 3600, x, defrost)])).await;
        assert!(out.is_none(), "nothing anomalous: defrost spikes are skipped (row {k})");
    }
    let out = run(&s, batch(&[("r", "s", 100 * 3600, -18.0, false), ("r", "s", 101 * 3600, -5.0, false)])).await.unwrap();
    assert_eq!(out.num_rows(), 1, "only the anomalous row goes downstream");
    assert!(f64s(&out, "x_z")[0].unwrap() > 4.0);
}

#[tokio::test]
async fn keys_are_independent_and_rows_are_ordered_by_time() {
    let s = stage("{ key: [id, ship], time_column: t, metrics: [{ column: x, min_history: 3, half_life_samples: 10 }] }");
    // Rows out of time order in one batch: scored in order, output in input order.
    let rows: Vec<(&str, &str, i64, f64, bool)> = vec![
        ("a", "s", 30, 10.0, false),
        ("a", "s", 10, 10.0, false),
        ("b", "s", 10, 100.0, false),
        ("a", "s", 20, 10.0, false),
        ("a", "s", 40, 11.0, false),
    ];
    let out = run(&s, batch(&rows)).await.unwrap();
    let z = f64s(&out, "x_z");
    assert!(z[1].is_none() && z[3].is_none() && z[0].is_none(), "the first three of key a have no history: {z:?}");
    assert!(z[2].is_none(), "key b is separate");
    assert!(z[4].unwrap() > 4.0, "a's fourth value is scored against a's baseline only");
    assert_eq!(s.keys_tracked(), 2);
}

#[test]
fn config_parses_in_a_pipeline() {
    let yaml = r#"
- type: anomaly_score
  key: [container_id]
  time_column: sim_ts
  metrics:
    - column: duty_pct
      half_life: 24h
      peer: { key: [mmsi, cargo_class] }
      direction: up
      skip_when: [defrost, "power=false"]
"#;
    let stages: Vec<StageConfig> = serde_yaml::from_str(yaml).unwrap();
    assert_eq!(stages[0].type_name(), "anomaly_score");
    let bad: AnomalyScoreConfig = serde_yaml::from_str("{ key: [id], metrics: [{ column: x, half_life: 1h }] }").unwrap();
    assert!(AnomalyScoreStage::new(&bad).is_err(), "a half_life needs a time column");
}

#[tokio::test]
async fn rows_after_a_settle_condition_are_skipped() {
    // A unit off (skipped) then pulling down hard for two readings: not anomalous.
    let s = stage("{ key: [id], time_column: t, metrics: [{ column: x, min_sd: 1, skip_when: [defrost], settle_when: [defrost], settle_rows: 2 }] }");
    let mut rng = StdRng::seed_from_u64(6);
    for k in 0..60i64 {
        let off = k == 40;
        let x = match k {
            41 | 42 => 100.0,
            _ => 40.0 + rng.gen_range(-2.0..2.0),
        };
        let out = run(&s, batch(&[("r", "s", k * 3600, x, off)])).await.unwrap();
        assert!(f64s(&out, "anomaly_score")[0].unwrap() < 0.5, "row {k}");
    }
    let out = run(&s, batch(&[("r", "s", 61 * 3600, 100.0, false)])).await.unwrap();
    assert!(f64s(&out, "anomaly_score")[0].unwrap() > 0.5, "settled: scored again");
}
