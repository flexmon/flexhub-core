use flexlog::rca::profiler::{build_statistical_profile, CascadeEntry};
use arrow::array::*;
use arrow::datatypes::*;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

fn make_correlated_batch(
    timestamps: Vec<i64>,
    hosts: Vec<&str>,
    severities: Vec<u8>,
    messages: Vec<&str>,
    sim_scores: Vec<f32>,
) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("timestamp_ns", DataType::Int64, true),
        Field::new("host", DataType::Utf8, true),
        Field::new("severity", DataType::UInt8, true),
        Field::new("message", DataType::Utf8, true),
        Field::new("sim_score", DataType::Float32, false),
    ]);

    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(StringArray::from(hosts)),
            Arc::new(UInt8Array::from(severities)),
            Arc::new(StringArray::from(messages)),
            Arc::new(Float32Array::from(sim_scores)),
        ],
    )
    .unwrap()
}

fn main() {
    let batch = make_correlated_batch(
        vec![1000, 2000],
        vec!["smac-dnv06-n3-alpha", "smac-dnv16-n3-alpha"],
        vec![3, 3],
        vec!["[event@1.1 severity=\"maj\"] SMAC detected Heartbeat failure", "[event@1.1 severity=\"maj\"] SMAC detected Heartbeat failure"],
        vec![0.9, 0.9],
    );

    let profile = build_statistical_profile(&batch, None, None);
    println!("Hosts: {:?}", profile.hosts);
    println!("Temporal Cascade: {:?}", profile.temporal_cascade);
}
