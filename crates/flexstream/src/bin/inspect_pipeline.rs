//! Data inspector — trace a single MAC through the pipeline.
//!
//! Shows the raw statpush message alongside the flattened RLQS/FLQS output,
//! so you can verify that the pipeline is producing correct results.
//!
//! Usage:
//!   cargo run --bin inspect-pipeline
//!   cargo run --bin inspect-pipeline -- --mac 1A:CB:CF:A4:D1:64 --epoch 5

use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::sync::Arc;

use dashmap::DashMap;

use flexstream::config::pipeline::*;
use flexstream::transform::json_flattener::JsonExtractPlan;
use flexstream::transform::lag::LagState;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let input_path = parse_str(&args, "--input", "testdata/statpush/all-messages.jsonl");
    let target_mac = parse_str(&args, "--mac", ""); // empty = first MAC
    let target_epoch = parse_usize(&args, "--epoch", 3); // which epoch to inspect in detail
    let show_all_epochs = args.iter().any(|a| a == "--all-epochs");

    // ─── Load messages ───
    let file = std::fs::File::open(input_path).expect("Failed to open input");
    let reader = BufReader::new(file);
    let messages: Vec<serde_json::Value> = reader
        .lines()
        .filter_map(|l| l.ok().and_then(|s| serde_json::from_str(&s).ok()))
        .collect();

    // Find the target MAC (use first if not specified)
    let first_mac = messages[0]["msid"].as_str().unwrap_or("").to_string();
    let mac = if target_mac.is_empty() { &first_mac } else { target_mac };

    // Filter messages for this MAC
    let mac_messages: Vec<&serde_json::Value> = messages
        .iter()
        .filter(|m| m["msid"].as_str().unwrap_or("") == mac)
        .collect();

    println!("╔═══════════════════════════════════════════════════════════╗");
    println!("║         FlexStream Pipeline Data Inspector               ║");
    println!("╠═══════════════════════════════════════════════════════════╣");
    println!("║  Tracing MAC: {:<43}║", mac);
    println!("║  Epochs:      {:<43}║", mac_messages.len());
    println!("║  Focus epoch: {:<43}║", target_epoch);
    println!("╚═══════════════════════════════════════════════════════════╝");

    // ════════════════════════════════════════════════════════════════
    // SECTION 1: RAW INPUT DATA
    // ════════════════════════════════════════════════════════════════
    println!();
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("  1. RAW INPUT MESSAGE (epoch {})                          ", target_epoch);
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

    if target_epoch < mac_messages.len() {
        let msg = mac_messages[target_epoch];

        // Top-level fields
        println!();
        println!("  ▸ Top-level fields:");
        println!("    msid:              {}", msg["msid"].as_str().unwrap_or(""));
        println!("    timestamp:         {}", msg["timestamp"].as_i64().unwrap_or(0));
        println!("    statpushVersion:   {}", msg["statpushVersion"]);
        println!("    protocolVersion:   {}", msg["protocolVersion"]);

        // Metadata MAP
        println!();
        println!("  ▸ Metadata MAP:");
        if let Some(meta) = msg["metadata"].as_object() {
            let mut keys: Vec<&String> = meta.keys().collect();
            keys.sort();
            for k in keys {
                println!("    {:20} = {}", k, meta[k].as_str().unwrap_or(""));
            }
        }

        // Data blob — rlQs
        let data_str = msg["data"].as_str().unwrap_or("{}");
        let data: serde_json::Value = serde_json::from_str(data_str).unwrap_or_default();

        println!();
        println!("  ▸ RL Queues (stats.rlQs) — {} elements:", 
            data["stats"]["rlQs"].as_array().map(|a| a.len()).unwrap_or(0));
        println!();
        print_queue_table(&data["stats"]["rlQs"], true);

        println!();
        println!("  ▸ FL Queues (stats.flQs) — {} elements:",
            data["stats"]["flQs"].as_array().map(|a| a.len()).unwrap_or(0));
        println!();
        print_queue_table(&data["stats"]["flQs"], false);
    }

    // ════════════════════════════════════════════════════════════════
    // SECTION 2: RUN THE PIPELINE AND SHOW OUTPUT
    // ════════════════════════════════════════════════════════════════
    println!();
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("  2. PIPELINE OUTPUT (after flatten + MAP + LAG)           ");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

    // Build plans
    let rlqs_plan = build_rlqs_plan();
    let flqs_plan = build_flqs_plan();
    let map_columns = build_map_columns();
    let rlqs_lag = LagState::new_shared(
        vec!["msid".to_string(), "sdfid".to_string()],
        vec![
            LagColumnSpec { source: "raw_packets".into(), output: "raw_packets_delta".into(), ..Default::default() },
            LagColumnSpec { source: "packets".into(), output: "packets_delta".into(), ..Default::default() },
            LagColumnSpec { source: "raw_bytes".into(), output: "raw_bytes_delta".into(), ..Default::default() },
            LagColumnSpec { source: "bytes_count".into(), output: "bytes_delta".into(), ..Default::default() },
            LagColumnSpec { source: "acc_bytes".into(), output: "acc_bytes_delta".into(), ..Default::default() },
        ],
        Arc::new(DashMap::new()),
        true,
    );
    let flqs_lag = LagState::new_shared(
        vec!["msid".to_string(), "sdfid".to_string()],
        vec![
            LagColumnSpec { source: "raw_packets".into(), output: "raw_packets_delta".into(), ..Default::default() },
            LagColumnSpec { source: "packets".into(), output: "packets_delta".into(), ..Default::default() },
            LagColumnSpec { source: "raw_bytes".into(), output: "raw_bytes_delta".into(), ..Default::default() },
            LagColumnSpec { source: "bytes_count".into(), output: "bytes_delta".into(), ..Default::default() },
            LagColumnSpec { source: "acc_bytes".into(), output: "acc_bytes_delta".into(), ..Default::default() },
        ],
        Arc::new(DashMap::new()),
        true,
    );

    // Process all epochs up to and including the target
    let process_to = if show_all_epochs { mac_messages.len() } else { target_epoch + 1 };

    let mut last_rlqs_batch: Option<RecordBatch> = None;
    let mut last_flqs_batch: Option<RecordBatch> = None;
    let mut prev_rlqs_batch: Option<RecordBatch> = None;
    let mut prev_flqs_batch: Option<RecordBatch> = None;

    for epoch in 0..process_to {
        if epoch >= mac_messages.len() { break; }
        let msg = mac_messages[epoch];

        // Extract fields
        let msid = msg["msid"].as_str().unwrap_or("").to_string();
        let timestamp = msg["timestamp"].as_i64().unwrap_or(0);
        let data_blob = msg["data"].as_str().unwrap_or("{}").to_string();
        let mut meta = HashMap::new();
        if let Some(metadata) = msg["metadata"].as_object() {
            for (k, v) in metadata {
                meta.insert(k.clone(), v.as_str().unwrap_or("").to_string());
            }
        }

        // MAP extract
        let mut map_arrays: Vec<Arc<dyn Array>> = Vec::new();
        let mut map_fields: Vec<Arc<Field>> = Vec::new();
        for col in &map_columns {
            let mut builder = StringBuilder::with_capacity(1, 64);
            match meta.get(&col.key) {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
            map_fields.push(Arc::new(Field::new(&col.output, DataType::Utf8, true)));
            map_arrays.push(Arc::new(builder.finish()));
        }

        let msid_arr: Arc<dyn Array> = Arc::new(StringArray::from(vec![msid.as_str()]));
        let ts_arr: Arc<dyn Array> = Arc::new(Int64Array::from(vec![timestamp]));
        let mut bc_arrays = vec![msid_arr, ts_arr];
        bc_arrays.extend(map_arrays.iter().cloned());
        let mut bc_fields: Vec<Arc<Field>> = vec![
            Arc::new(Field::new("msid", DataType::Utf8, true)),
            Arc::new(Field::new("record_ts", DataType::Int64, true)),
        ];
        bc_fields.extend(map_fields.iter().cloned());

        let data_refs = vec![data_blob.as_str()];

        // rlQs
        if let Ok(rlqs_batch) = rlqs_plan.extract_batch(&data_refs, &bc_arrays, &bc_fields) {
            if rlqs_batch.num_rows() > 0 {
                if let Ok(with_deltas) = rlqs_lag.apply(&rlqs_batch, 0) {
                    prev_rlqs_batch = last_rlqs_batch.take();
                    last_rlqs_batch = Some(with_deltas);
                }
            }
        }

        // flQs
        if let Ok(flqs_batch) = flqs_plan.extract_batch(&data_refs, &bc_arrays, &bc_fields) {
            if flqs_batch.num_rows() > 0 {
                if let Ok(with_deltas) = flqs_lag.apply(&flqs_batch, 0) {
                    prev_flqs_batch = last_flqs_batch.take();
                    last_flqs_batch = Some(with_deltas);
                }
            }
        }
    }

    // Print RLQS output
    println!();
    println!("  ▸ RLQS Flattened Output (epoch {}):", target_epoch);
    if let Some(ref batch) = last_rlqs_batch {
        print_record_batch_table(batch, &[
            "msid", "record_ts", "sdfid", "raw_packets", "raw_bytes",
            "packets", "bytes_count", "acc_bytes",
            "raw_packets_delta", "packets_delta", "raw_bytes_delta", "bytes_delta", "acc_bytes_delta",
        ]);
    }

    // Show epoch-over-epoch to verify deltas
    if let (Some(ref prev), Some(ref curr)) = (&prev_rlqs_batch, &last_rlqs_batch) {
        println!();
        println!("  ▸ RLQS Delta Verification (epoch {} → {}):", target_epoch - 1, target_epoch);
        println!("    Showing: current cumulative - previous cumulative = delta");
        println!();
        verify_deltas(prev, curr, &[
            ("raw_packets", "raw_packets_delta"),
            ("packets", "packets_delta"),
            ("raw_bytes", "raw_bytes_delta"),
            ("bytes_count", "bytes_delta"),
            ("acc_bytes", "acc_bytes_delta"),
        ]);
    }

    // Print FLQS output
    println!();
    println!("  ▸ FLQS Flattened Output (epoch {}):", target_epoch);
    if let Some(ref batch) = last_flqs_batch {
        print_record_batch_table(batch, &[
            "msid", "record_ts", "sdfid", "raw_packets", "raw_bytes",
            "packets", "bytes_count", "acc_bytes",
            "raw_packets_delta", "packets_delta", "raw_bytes_delta", "bytes_delta", "acc_bytes_delta",
        ]);
    }

    if let (Some(ref prev), Some(ref curr)) = (&prev_flqs_batch, &last_flqs_batch) {
        println!();
        println!("  ▸ FLQS Delta Verification (epoch {} → {}):", target_epoch - 1, target_epoch);
        println!("    Showing: current cumulative - previous cumulative = delta");
        println!();
        verify_deltas(prev, curr, &[
            ("raw_packets", "raw_packets_delta"),
            ("packets", "packets_delta"),
            ("raw_bytes", "raw_bytes_delta"),
            ("bytes_count", "bytes_delta"),
            ("acc_bytes", "acc_bytes_delta"),
        ]);
    }

    println!();
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    println!("  ✅ Inspection complete");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
}

// ─── Pretty Printers ───

fn print_queue_table(queues: &serde_json::Value, is_rl: bool) {
    if let Some(arr) = queues.as_array() {
        // Header
        print!("    {:>5} {:>8} {:>11} {:>10} {:>10} {:>10}",
            "sdfId", "cid", "rawPackets", "rawBytes", "txPkts", "txBytes");
        if is_rl {
            print!(" {:>12} {:>10}", "totalLatMs", "pkt<100ms");
        }
        println!();
        print!("    {:─>5} {:─>8} {:─>11} {:─>10} {:─>10} {:─>10}",
            "", "", "", "", "", "");
        if is_rl {
            print!(" {:─>12} {:─>10}", "", "");
        }
        println!();

        for q in arr {
            print!("    {:>5} {:>8} {:>11} {:>10} {:>10} {:>10}",
                q["sdfId"].as_i64().unwrap_or(0),
                q["cid"].as_i64().unwrap_or(0),
                format_num(q["rawPackets"].as_i64().unwrap_or(0)),
                format_num(q["rawBytes"].as_i64().unwrap_or(0)),
                format_num(q.get("txPackets").or(q.get("rxPackets"))
                    .and_then(|v| v.as_i64()).unwrap_or(0)),
                format_num(q.get("txBytes").or(q.get("rxBytes"))
                    .and_then(|v| v.as_i64()).unwrap_or(0)),
            );
            if is_rl {
                let ls = &q["latencyStats"];
                print!(" {:>12} {:>10}",
                    format_num(ls["totalLatencyMs"].as_i64().unwrap_or(0)),
                    format_num(ls["packetsUpTo100ms"].as_i64().unwrap_or(0)),
                );
            }
            println!();
        }
    }
}

fn print_record_batch_table(batch: &RecordBatch, columns: &[&str]) {
    let schema = batch.schema();

    // Header
    print!("    ");
    for col_name in columns {
        let width = col_width(col_name);
        print!("{:>width$} ", col_name, width = width);
    }
    println!();
    print!("    ");
    for col_name in columns {
        let width = col_width(col_name);
        print!("{:─>width$} ", "", width = width);
    }
    println!();

    // Rows
    for row in 0..batch.num_rows() {
        print!("    ");
        for col_name in columns {
            let width = col_width(col_name);
            if let Ok(idx) = schema.index_of(col_name) {
                let col = batch.column(idx);
                let val = format_array_value(col.as_ref(), row);
                print!("{:>width$} ", val, width = width);
            } else {
                print!("{:>width$} ", "—", width = width);
            }
        }
        println!();
    }
}

fn verify_deltas(prev: &RecordBatch, curr: &RecordBatch, cols: &[(&str, &str)]) {
    let schema = curr.schema();
    let prev_schema = prev.schema();

    // Header
    print!("    {:>5} ", "sdfId");
    for (source, _) in cols {
        let label = &source[..source.len().min(10)];
        print!("{:>12} {:>12} {:>12}  ", 
            format!("{}_prev", label),
            format!("{}_curr", label),
            "delta");
    }
    println!();

    for row in 0..curr.num_rows().min(5) {
        // Get sdfid
        let sdfid = if let Ok(idx) = schema.index_of("sdfid") {
            let arr = curr.column(idx).as_any().downcast_ref::<Int32Array>().unwrap();
            arr.value(row).to_string()
        } else {
            "?".to_string()
        };
        print!("    {:>5} ", sdfid);

        for (source_col, delta_col) in cols {
            // Previous value
            let prev_val = if let Ok(idx) = prev_schema.index_of(source_col) {
                get_i64_value(prev.column(idx).as_ref(), row)
            } else { 0 };

            // Current value
            let curr_val = if let Ok(idx) = schema.index_of(source_col) {
                get_i64_value(curr.column(idx).as_ref(), row)
            } else { 0 };

            // Delta from LAG
            let lag_delta = if let Ok(idx) = schema.index_of(delta_col) {
                get_i64_value(curr.column(idx).as_ref(), row)
            } else { 0 };

            // Computed delta for verification
            let computed_delta = curr_val - prev_val;
            let match_str = if lag_delta == computed_delta { "✓" } else { "✗" };

            print!("{:>12} {:>12} {:>12}{} ", 
                format_num(prev_val), format_num(curr_val), format_num(lag_delta), match_str);
        }
        println!();
    }
}

fn get_i64_value(arr: &dyn Array, row: usize) -> i64 {
    if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        a.value(row) as i64
    } else if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(row)
    } else {
        0
    }
}

fn format_array_value(arr: &dyn Array, row: usize) -> String {
    if arr.is_null(row) { return "NULL".to_string(); }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        let s = a.value(row);
        if s.len() > 10 { format!("{}…", &s[..10]) } else { s.to_string() }
    } else if let Some(a) = arr.as_any().downcast_ref::<Int32Array>() {
        format_num(a.value(row) as i64)
    } else if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        format_num(a.value(row))
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        format!("{:.0}", a.value(row))
    } else if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
        if a.value(row) { "true".into() } else { "false".into() }
    } else {
        "?".to_string()
    }
}

fn col_width(name: &str) -> usize {
    match name {
        "msid" => 12,
        "record_ts" => 12,
        _ if name.ends_with("_delta") => 14,
        _ if name.contains("bytes") => 12,
        _ => 10,
    }
}

fn format_num(n: i64) -> String {
    if n == 0 { return "0".to_string(); }
    let s = n.abs().to_string();
    let mut result = String::new();
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 { result.push(','); }
        result.push(c);
    }
    if n < 0 { result.push('-'); }
    result.chars().rev().collect()
}

// ─── Plan builders (same as test harness) ───

struct MapColumn { key: String, output: String }

fn build_map_columns() -> Vec<MapColumn> {
    vec![
        MapColumn { key: "an_id".into(), output: "an_id".into() },
        MapColumn { key: "beam_id".into(), output: "beam_id".into() },
        MapColumn { key: "realm".into(), output: "realm".into() },
        MapColumn { key: "satellite".into(), output: "satellite".into() },
        MapColumn { key: "satellite_id".into(), output: "satellite_id".into() },
        MapColumn { key: "smac_name".into(), output: "smac_name".into() },
        MapColumn { key: "terminal_type".into(), output: "terminal_type".into() },
        MapColumn { key: "waveform".into(), output: "waveform".into() },
    ]
}

fn build_rlqs_plan() -> JsonExtractPlan {
    JsonExtractPlan::compile("rlqs", "data", "$.stats.rlQs", &[
        JsonColumnSpec { path: "sdfId".into(), output: "sdfid".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "cid".into(), output: "cid".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "rawPackets".into(), output: "raw_packets".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "rawBytes".into(), output: "raw_bytes".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "txPackets".into(), output: "packets".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "txBytes".into(), output: "bytes_count".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "accBytes".into(), output: "acc_bytes".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "accPkts".into(), output: "acc_pkts".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "latencyStats.totalLatencyMs".into(), output: "total_latency_ms".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "latencyStats.packetsUpTo100ms".into(), output: "packets_upto_100ms".into(), field_type: "i32".into() },
    ])
}

fn build_flqs_plan() -> JsonExtractPlan {
    JsonExtractPlan::compile("flqs", "data", "$.stats.flQs", &[
        JsonColumnSpec { path: "sdfId".into(), output: "sdfid".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "cid".into(), output: "cid".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "rawPackets".into(), output: "raw_packets".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "rawBytes".into(), output: "raw_bytes".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "rxPackets".into(), output: "packets".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "rxBytes".into(), output: "bytes_count".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "accBytes".into(), output: "acc_bytes".into(), field_type: "i32".into() },
        JsonColumnSpec { path: "accPkts".into(), output: "acc_pkts".into(), field_type: "i32".into() },
    ])
}

fn parse_str<'a>(args: &'a [String], flag: &str, default: &'a str) -> &'a str {
    args.iter().position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .map(|s| s.as_str())
        .unwrap_or(default)
}

fn parse_usize(args: &[String], flag: &str, default: usize) -> usize {
    args.iter().position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}
