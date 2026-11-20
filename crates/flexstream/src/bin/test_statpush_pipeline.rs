//! Statpush MMLB pipeline test harness.
//!
//! Reads synthetic data from testdata/statpush/all-messages.jsonl and runs
//! the full Level 1 transform pipeline:
//!
//!   Message JSON → Parse → MAP extract → JSON unnest (rlQs, flQs)
//!                → LAG deltas → Derive columns → *Flex encode → Write
//!
//! Usage:
//!   cargo run --bin test-statpush-pipeline
//!
//! Or with custom input:
//!   cargo run --bin test-statpush-pipeline -- --input testdata/statpush/all-messages.jsonl

use arrow::array::*;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::sync::Arc;

use dashmap::DashMap;

use flexstream::config::pipeline::*;
use flexstream::sink::flex_encoder::{self};
use flexstream::transform::json_flattener::JsonExtractPlan;
use flexstream::transform::lag::LagState;

fn main() {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    let args: Vec<String> = std::env::args().collect();
    let input_path = args
        .iter()
        .position(|a| a == "--input")
        .and_then(|i| args.get(i + 1))
        .map(|s| s.as_str())
        .unwrap_or("testdata/statpush/all-messages.jsonl");

    let output_dir = args
        .iter()
        .position(|a| a == "--output")
        .and_then(|i| args.get(i + 1))
        .map(|s| s.as_str())
        .unwrap_or("testdata/statpush-output");

    std::fs::create_dir_all(output_dir).expect("Failed to create output dir");

    println!("╔═══════════════════════════════════════════════════════╗");
    println!("║   FlexStream — statpush.mmlb Pipeline Test Harness   ║");
    println!("╠═══════════════════════════════════════════════════════╣");
    println!("║  Input:   {:<43}║", input_path);
    println!("║  Output:  {:<43}║", output_dir);
    println!("╚═══════════════════════════════════════════════════════╝");
    println!();

    // ─── Phase 1: Load pipeline config ───
    println!("▸ Phase 1: Loading pipeline config...");
    let rlqs_plan = build_rlqs_plan();
    let flqs_plan = build_flqs_plan();
    let map_columns = build_map_columns();
    let rlqs_lag = LagState::new_shared(
        vec!["msid".to_string(), "sdfid".to_string()],
        vec![
            LagColumnSpec { source: "raw_packets".to_string(), output: "raw_packets_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "packets".to_string(), output: "packets_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "raw_bytes".to_string(), output: "raw_bytes_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "bytes_count".to_string(), output: "bytes_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "acc_bytes".to_string(), output: "acc_bytes_delta".to_string(), ..Default::default() },
        ],
        Arc::new(DashMap::new()),
        true,
    );
    let flqs_lag = LagState::new_shared(
        vec!["msid".to_string(), "sdfid".to_string()],
        vec![
            LagColumnSpec { source: "raw_packets".to_string(), output: "raw_packets_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "packets".to_string(), output: "packets_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "raw_bytes".to_string(), output: "raw_bytes_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "bytes_count".to_string(), output: "bytes_delta".to_string(), ..Default::default() },
            LagColumnSpec { source: "acc_bytes".to_string(), output: "acc_bytes_delta".to_string(), ..Default::default() },
        ],
        Arc::new(DashMap::new()),
        true,
    );
    println!("  ✓ RL queue plan: {} columns", rlqs_plan.columns.len());
    println!("  ✓ FL queue plan: {} columns", flqs_plan.columns.len());
    println!("  ✓ MAP extract: {} columns", map_columns.len());
    println!("  ✓ LAG state initialized (RL + FL)");
    println!();

    // ─── Phase 2: Read messages ───
    println!("▸ Phase 2: Reading messages from {}...", input_path);
    let file = std::fs::File::open(input_path).expect("Failed to open input file");
    let reader = BufReader::new(file);
    let messages: Vec<serde_json::Value> = reader
        .lines()
        .filter_map(|line| {
            let line = line.ok()?;
            serde_json::from_str(&line).ok()
        })
        .collect();
    println!("  ✓ {} messages loaded", messages.len());
    println!();

    // ─── Phase 3: Process in batches (simulating 10-message Kafka batches) ───
    println!("▸ Phase 3: Processing pipeline...");
    let batch_size = 10; // one epoch of 10 MACs
    let num_batches = (messages.len() + batch_size - 1) / batch_size;

    let mut total_rlqs_rows = 0u64;
    let mut total_flqs_rows = 0u64;
    let _total_rlqs_bytes = 0u64;
    let _total_flqs_bytes = 0u64;
    let mut rlqs_batches: Vec<RecordBatch> = Vec::new();
    let mut flqs_batches: Vec<RecordBatch> = Vec::new();

    for batch_idx in 0..num_batches {
        let start = batch_idx * batch_size;
        let end = std::cmp::min(start + batch_size, messages.len());
        let batch_messages = &messages[start..end];

        // ─── 3a: Extract top-level fields ───
        let mut msids = Vec::new();
        let mut timestamps = Vec::new();
        let mut data_blobs = Vec::new();
        let mut metadata_maps: Vec<HashMap<String, String>> = Vec::new();

        for msg in batch_messages {
            msids.push(msg["msid"].as_str().unwrap_or("").to_string());
            timestamps.push(msg["timestamp"].as_i64().unwrap_or(0));
            data_blobs.push(msg["data"].as_str().unwrap_or("{}").to_string());

            // Parse metadata MAP
            let mut meta = HashMap::new();
            if let Some(metadata) = msg["metadata"].as_object() {
                for (k, v) in metadata {
                    meta.insert(k.clone(), v.as_str().unwrap_or("").to_string());
                }
            }
            metadata_maps.push(meta);
        }

        // ─── 3b: MAP extract ───
        let mut map_arrays: Vec<Arc<dyn arrow::array::Array>> = Vec::new();
        let mut map_fields: Vec<Arc<Field>> = Vec::new();
        for col in &map_columns {
            let mut builder = StringBuilder::with_capacity(batch_messages.len(), 256);
            for meta in &metadata_maps {
                match meta.get(&col.key) {
                    Some(v) => builder.append_value(v),
                    None => builder.append_null(),
                }
            }
            map_fields.push(Arc::new(Field::new(&col.output, DataType::Utf8, true)));
            map_arrays.push(Arc::new(builder.finish()));
        }

        // Build broadcast arrays: msid + record_ts + MAP columns
        let msid_array: Arc<dyn arrow::array::Array> =
            Arc::new(StringArray::from(msids.iter().map(|s| s.as_str()).collect::<Vec<_>>()));
        let ts_array: Arc<dyn arrow::array::Array> =
            Arc::new(Int64Array::from(timestamps.clone()));

        let mut broadcast_arrays: Vec<Arc<dyn arrow::array::Array>> = vec![
            msid_array.clone(),
            ts_array.clone(),
        ];
        broadcast_arrays.extend(map_arrays.iter().cloned());

        let mut broadcast_fields: Vec<Arc<Field>> = vec![
            Arc::new(Field::new("msid", DataType::Utf8, true)),
            Arc::new(Field::new("record_ts", DataType::Int64, true)),
        ];
        broadcast_fields.extend(map_fields.iter().cloned());

        // ─── 3c: JSON unnest — rlQs ───
        let data_refs: Vec<&str> = data_blobs.iter().map(|s| s.as_str()).collect();
        match rlqs_plan.extract_batch(&data_refs, &broadcast_arrays, &broadcast_fields) {
            Ok(rlqs_batch) => {
                if rlqs_batch.num_rows() > 0 {
                    // ─── 3d: LAG deltas ───
                    match rlqs_lag.apply(&rlqs_batch, 0) {
                        Ok(rlqs_with_deltas) => {
                            total_rlqs_rows += rlqs_with_deltas.num_rows() as u64;
                            rlqs_batches.push(rlqs_with_deltas);
                        }
                        Err(e) => {
                            println!("  ✗ LAG error (rlqs): {}", e);
                        }
                    }
                }
            }
            Err(e) => println!("  ✗ JSON flatten error (rlqs): {}", e),
        }

        // ─── 3c: JSON unnest — flQs ───
        match flqs_plan.extract_batch(&data_refs, &broadcast_arrays, &broadcast_fields) {
            Ok(flqs_batch) => {
                if flqs_batch.num_rows() > 0 {
                    match flqs_lag.apply(&flqs_batch, 0) {
                        Ok(flqs_with_deltas) => {
                            total_flqs_rows += flqs_with_deltas.num_rows() as u64;
                            flqs_batches.push(flqs_with_deltas);
                        }
                        Err(e) => {
                            println!("  ✗ LAG error (flqs): {}", e);
                        }
                    }
                }
            }
            Err(e) => println!("  ✗ JSON flatten error (flqs): {}", e),
        }

        if (batch_idx + 1) % 10 == 0 || batch_idx == num_batches - 1 {
            println!(
                "  batch {:>3}/{} │ rlqs: {:>6} rows │ flqs: {:>6} rows │ LAG keys: rl={} fl={}",
                batch_idx + 1,
                num_batches,
                total_rlqs_rows,
                total_flqs_rows,
                rlqs_lag.key_count(),
                flqs_lag.key_count(),
            );
        }
    }
    println!();

    // ─── Phase 4: Encode to *Flex and write ───
    println!("▸ Phase 4: Encoding to MFB and writing...");

    let mut rlqs_total_mfb = 0u64;
    let mut flqs_total_mfb = 0u64;

    for (idx, batch) in rlqs_batches.iter().enumerate() {
        match flex_encoder::encode_record_batch(batch, None) {
            Ok(bytes) => {
                let filename = format!("{}/rlqs-{:04}.mfb", output_dir, idx);
                std::fs::write(&filename, &bytes).unwrap();
                rlqs_total_mfb += bytes.len() as u64;
            }
            Err(e) => println!("  ✗ Encode error (rlqs batch {}): {}", idx, e),
        }
    }

    for (idx, batch) in flqs_batches.iter().enumerate() {
        match flex_encoder::encode_record_batch(batch, None) {
            Ok(bytes) => {
                let filename = format!("{}/flqs-{:04}.mfb", output_dir, idx);
                std::fs::write(&filename, &bytes).unwrap();
                flqs_total_mfb += bytes.len() as u64;
            }
            Err(e) => println!("  ✗ Encode error (flqs batch {}): {}", idx, e),
        }
    }

    println!("  ✓ RLQS: {} shards, {} rows, {:.1} KB MFB",
        rlqs_batches.len(), total_rlqs_rows, rlqs_total_mfb as f64 / 1024.0);
    println!("  ✓ FLQS: {} shards, {} rows, {:.1} KB MFB",
        flqs_batches.len(), total_flqs_rows, flqs_total_mfb as f64 / 1024.0);
    println!();

    // ─── Phase 5: Validation ───
    println!("▸ Phase 5: Validation...");

    // Check row counts: 10 MACs × 60 epochs × 5 queues = 3000 rows per table
    let expected_rows = 3000;
    let rlqs_ok = total_rlqs_rows == expected_rows;
    let flqs_ok = total_flqs_rows == expected_rows;
    println!("  {} RLQS row count: {} (expected {})",
        if rlqs_ok { "✓" } else { "✗" }, total_rlqs_rows, expected_rows);
    println!("  {} FLQS row count: {} (expected {})",
        if flqs_ok { "✓" } else { "✗" }, total_flqs_rows, expected_rows);

    // Check LAG state size: 10 MACs × 5 queues = 50 unique keys per table
    let expected_keys = 50;
    let rl_keys_ok = rlqs_lag.key_count() == expected_keys;
    let fl_keys_ok = flqs_lag.key_count() == expected_keys;
    println!("  {} RLQS LAG keys: {} (expected {})",
        if rl_keys_ok { "✓" } else { "✗" }, rlqs_lag.key_count(), expected_keys);
    println!("  {} FLQS LAG keys: {} (expected {})",
        if fl_keys_ok { "✓" } else { "✗" }, flqs_lag.key_count(), expected_keys);

    // Check LAG state memory
    let rl_mem = rlqs_lag.estimated_memory_bytes();
    let fl_mem = flqs_lag.estimated_memory_bytes();
    println!("  ✓ LAG state memory: RL={:.1} KB, FL={:.1} KB",
        rl_mem as f64 / 1024.0, fl_mem as f64 / 1024.0);

    // Print sample output schema
    if let Some(first_rlqs) = rlqs_batches.first() {
        println!();
        println!("▸ RLQS Output Schema ({} columns):", first_rlqs.schema().fields().len());
        for (i, field) in first_rlqs.schema().fields().iter().enumerate() {
            println!("    {:>2}. {:30} {:?}", i + 1, field.name(), field.data_type());
        }
    }

    if let Some(first_flqs) = flqs_batches.first() {
        println!();
        println!("▸ FLQS Output Schema ({} columns):", first_flqs.schema().fields().len());
        for (i, field) in first_flqs.schema().fields().iter().enumerate() {
            println!("    {:>2}. {:30} {:?}", i + 1, field.name(), field.data_type());
        }
    }

    // Print sample delta values from the last batch
    if let Some(last_rlqs) = rlqs_batches.last() {
        println!();
        println!("▸ Sample RLQS deltas (last batch, first 5 rows):");
        let schema = last_rlqs.schema();

        // Find delta columns
        let delta_cols: Vec<(&str, usize)> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name().ends_with("_delta"))
            .map(|(i, f)| (f.name().as_str(), i))
            .collect();

        if !delta_cols.is_empty() {
            print!("    {:>20}", "msid");
            for (name, _) in &delta_cols {
                print!(" {:>14}", name.trim_end_matches("_delta"));
            }
            println!();

            let row_limit = std::cmp::min(5, last_rlqs.num_rows());
            for row in 0..row_limit {
                // Print msid
                if let Some(msid_idx) = schema.index_of("msid").ok() {
                    let msid_arr = last_rlqs.column(msid_idx)
                        .as_any().downcast_ref::<StringArray>().unwrap();
                    print!("    {:>20}", &msid_arr.value(row)[..8]);
                }
                // Print delta values
                for (_, col_idx) in &delta_cols {
                    let arr = last_rlqs.column(*col_idx)
                        .as_any().downcast_ref::<Int64Array>().unwrap();
                    print!(" {:>14}", arr.value(row));
                }
                println!();
            }
        }
    }

    println!();
    let all_pass = rlqs_ok && flqs_ok && rl_keys_ok && fl_keys_ok;
    if all_pass {
        println!("═══════════════════════════════════════════════════════");
        println!("  ✅ ALL VALIDATION CHECKS PASSED");
        println!("═══════════════════════════════════════════════════════");
    } else {
        println!("═══════════════════════════════════════════════════════");
        println!("  ❌ SOME VALIDATION CHECKS FAILED");
        println!("═══════════════════════════════════════════════════════");
    }
    println!();
    println!("Output files written to: {}/", output_dir);
}

// ─── Helpers: Build extraction plans from the pipeline config ───

fn build_rlqs_plan() -> JsonExtractPlan {
    JsonExtractPlan::compile(
        "rlqs",
        "data",
        "$.stats.rlQs",
        &[
            JsonColumnSpec { path: "cid".into(), output: "cid".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "cidType".into(), output: "cid_type".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "schedType".into(), output: "sched_type".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "maxRate".into(), output: "max_rate".into(), field_type: "f64".into() },
            JsonColumnSpec { path: "isAccounted".into(), output: "is_accounted".into(), field_type: "bool".into() },
            JsonColumnSpec { path: "sdfId".into(), output: "sdfid".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rxPdus".into(), output: "rx_pdus".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rawPackets".into(), output: "raw_packets".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rawBytes".into(), output: "raw_bytes".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "txPackets".into(), output: "packets".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "txBytes".into(), output: "bytes_count".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "dropPduFrags".into(), output: "drop_pdu_frags".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "unfragmented_sdus".into(), output: "unfragmented_sdus".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "sduFragments".into(), output: "sdu_fragments".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "accBytes".into(), output: "acc_bytes".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "accPkts".into(), output: "acc_pkts".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "sfId".into(), output: "sfid".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.totalLatencyMs".into(), output: "total_latency_ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsUpTo100ms".into(), output: "packets_upto_100ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsUpTo200ms".into(), output: "packets_upto_200ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsUpTo500ms".into(), output: "packets_upto_500ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsUpTo1000ms".into(), output: "packets_upto_1000ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsUpTo2000ms".into(), output: "packets_upto_2000ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsUpTo5000ms".into(), output: "packets_upto_5000ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "latencyStats.packetsOver5000ms".into(), output: "packets_over_5000ms".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "isHotspotFlow".into(), output: "is_hotspot_flow".into(), field_type: "bool".into() },
        ],
    )
}

fn build_flqs_plan() -> JsonExtractPlan {
    JsonExtractPlan::compile(
        "flqs",
        "data",
        "$.stats.flQs",
        &[
            JsonColumnSpec { path: "cid".into(), output: "cid".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "cidType".into(), output: "cid_type".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "schedType".into(), output: "sched_type".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "maxRate".into(), output: "max_rate".into(), field_type: "f64".into() },
            JsonColumnSpec { path: "isAccounted".into(), output: "is_accounted".into(), field_type: "bool".into() },
            JsonColumnSpec { path: "sdfId".into(), output: "sdfid".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rxPdus".into(), output: "rx_pdus".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rawPackets".into(), output: "raw_packets".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rawBytes".into(), output: "raw_bytes".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rxPackets".into(), output: "packets".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "rxBytes".into(), output: "bytes_count".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "dropPduFrags".into(), output: "drop_pdu_frags".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "unfragmented_sdus".into(), output: "unfragmented_sdus".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "sduFragments".into(), output: "sdu_fragments".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "accBytes".into(), output: "acc_bytes".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "accPkts".into(), output: "acc_pkts".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "sfId".into(), output: "sfid".into(), field_type: "i32".into() },
            JsonColumnSpec { path: "isHotspotFlow".into(), output: "is_hotspot_flow".into(), field_type: "bool".into() },
        ],
    )
}

struct MapColumn {
    key: String,
    output: String,
}

fn build_map_columns() -> Vec<MapColumn> {
    vec![
        MapColumn { key: "an_id".into(), output: "an_id".into() },
        MapColumn { key: "beam_id".into(), output: "beam_id".into() },
        MapColumn { key: "bsid".into(), output: "bsid".into() },
        MapColumn { key: "realm".into(), output: "realm".into() },
        MapColumn { key: "satellite".into(), output: "satellite".into() },
        MapColumn { key: "satellite_id".into(), output: "satellite_id".into() },
        MapColumn { key: "smac_name".into(), output: "smac_name".into() },
        MapColumn { key: "terminal_type".into(), output: "terminal_type".into() },
        MapColumn { key: "waveform".into(), output: "waveform".into() },
        MapColumn { key: "vno_id".into(), output: "vno_id".into() },
    ]
}
