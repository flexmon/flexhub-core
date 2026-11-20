//! Inspect production statpush-mmlb shard data for:
//! 1. Duplicate rows (the exact RLQ bug)
//! 2. Dictionary field integrity (non-null, non-empty)
//!
//! Run: cargo run --bin inspect-shard -- <path_to_shd3_file>

use std::collections::HashSet;
use std::env;

use arrow::array::*;
use arrow::datatypes::DataType;

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Usage: inspect-shard <path1.shd3> [path2.shd3] ...");
        std::process::exit(1);
    }

    for path in &args[1..] {
        eprintln!("\n{}", "=".repeat(60));
        eprintln!("  Inspecting: {}", path);
        eprintln!("{}", "=".repeat(60));

        let data = std::fs::read(path).unwrap_or_else(|e| {
            eprintln!("Failed to read {}: {}", path, e);
            std::process::exit(1);
        });

        // Decompress if gzipped
        let raw = if data.len() >= 2 && data[0] == 0x1f && data[1] == 0x8b {
            use std::io::Read;
            let mut decoder = flate2::read::GzDecoder::new(&data[..]);
            let mut decompressed = Vec::new();
            decoder.read_to_end(&mut decompressed).unwrap();
            eprintln!("  Decompressed: {} → {} bytes", data.len(), decompressed.len());
            decompressed
        } else {
            data
        };

        // Decode via flex-format
        let batch = match flex_format::encode::decode_mfb_to_batch(&raw) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("  DECODE FAILED: {}", e);
                continue;
            }
        };

        let schema = batch.schema();
        let num_rows = batch.num_rows();
        let num_cols = batch.num_columns();
        eprintln!("  Schema: {} rows × {} columns", num_rows, num_cols);

        // ─── 1. Check for duplicate rows ───
        // Build composite key from identity columns if they exist
        let key_candidates = ["msid", "cid", "record_ts"];
        let key_indices: Vec<usize> = key_candidates.iter()
            .filter_map(|name| schema.index_of(name).ok())
            .collect();

        if key_indices.len() == key_candidates.len() {
            let mut seen = HashSet::new();
            let mut dup_count = 0usize;
            let mut first_dups: Vec<String> = Vec::new();

            for row in 0..num_rows {
                let mut key = String::new();
                for &idx in &key_indices {
                    let col = batch.column(idx);
                    let val = stringify_cell(col, row);
                    key.push_str(&val);
                    key.push('|');
                }
                if !seen.insert(key.clone()) {
                    dup_count += 1;
                    if first_dups.len() < 5 {
                        first_dups.push(key);
                    }
                }
            }

            if dup_count > 0 {
                eprintln!("  ❌ DUPLICATES FOUND: {} duplicate rows out of {} total ({:.1}%)",
                    dup_count, num_rows, (dup_count as f64 / num_rows as f64) * 100.0);
                for dup in &first_dups {
                    eprintln!("      DUP: {}", dup);
                }
            } else {
                eprintln!("  ✅ No duplicate rows (keys: {:?})", key_candidates);
            }
        } else {
            eprintln!("  ⚠️  Cannot check duplicates — missing key columns: {:?}",
                key_candidates.iter()
                    .filter(|n| schema.index_of(n).is_err())
                    .collect::<Vec<_>>());
        }

        // ─── 2. Validate dictionary/string columns ───
        let string_cols: Vec<(usize, String)> = schema.fields().iter().enumerate()
            .filter(|(_, f)| matches!(f.data_type(), DataType::Utf8 | DataType::Dictionary(_, _)))
            .map(|(i, f)| (i, f.name().clone()))
            .collect();

        eprintln!("\n  Dictionary/String column validation ({} columns):", string_cols.len());

        for (idx, name) in &string_cols {
            let col = batch.column(*idx);
            let num_rows = col.len();
            let mut null_count = 0;
            let mut empty_count = 0;
            let mut non_null_count = 0;
            let mut unique_values = HashSet::new();

            let string_arr: Option<StringArray> = match col.data_type() {
                DataType::Utf8 => {
                    col.as_any().downcast_ref::<StringArray>().cloned()
                }
                DataType::Dictionary(_, _) => {
                    arrow::compute::cast(col, &DataType::Utf8).ok()
                        .and_then(|c| c.as_any().downcast_ref::<StringArray>().cloned())
                }
                _ => None,
            };

            if let Some(arr) = string_arr {
                for i in 0..num_rows {
                    if arr.is_null(i) {
                        null_count += 1;
                    } else {
                        non_null_count += 1;
                        let val = arr.value(i);
                        if val.is_empty() {
                            empty_count += 1;
                        }
                        if unique_values.len() < 1000 {
                            unique_values.insert(val.to_string());
                        }
                    }
                }

                let status = if empty_count > 0 {
                    "❌ EMPTY STRINGS"
                } else if null_count == num_rows {
                    "⚠️  ALL NULL"
                } else {
                    "✅"
                };

                eprintln!("    {} {:30} non_null={:6} null={:6} empty={:6} unique={}",
                    status, name, non_null_count, null_count, empty_count,
                    unique_values.len());

                // Show sample values for populated columns
                if !unique_values.is_empty() && unique_values.len() <= 10 {
                    let samples: Vec<&str> = unique_values.iter().map(|s| s.as_str()).take(50).collect();
                    eprintln!("        samples: {:?}", samples);
                }
            }
        }

        // ─── 3. Row count and size summary ───
        eprintln!("\n  Summary:");
        eprintln!("    Total rows: {}", num_rows);
        eprintln!("    Total columns: {}", num_cols);
        eprintln!("    Raw size: {} bytes", raw.len());

        // Print full schema
        print_chaos(&batch); eprintln!("\n  Full schema:");
        for field in schema.fields() {
            eprintln!("    {:30} {:?}", field.name(), field.data_type());
        }
    }
}

fn stringify_cell(col: &dyn Array, row: usize) -> String {
    if col.is_null(row) {
        return "NULL".to_string();
    }
    match col.data_type() {
        DataType::Utf8 => {
            col.as_any().downcast_ref::<StringArray>().map(|a| a.value(row).to_string()).unwrap_or_default()
        }
        DataType::Int32 => {
            col.as_any().downcast_ref::<Int32Array>().map(|a| a.value(row).to_string()).unwrap_or_default()
        }
        DataType::Int64 => {
            col.as_any().downcast_ref::<Int64Array>().map(|a| a.value(row).to_string()).unwrap_or_default()
        }
        DataType::Float32 => {
            col.as_any().downcast_ref::<Float32Array>().map(|a| a.value(row).to_string()).unwrap_or_default()
        }
        DataType::Float64 => {
            col.as_any().downcast_ref::<Float64Array>().map(|a| a.value(row).to_string()).unwrap_or_default()
        }
        DataType::Timestamp(_, _) => {
            // Timestamps are stored as i64 internally
            col.as_any().downcast_ref::<TimestampSecondArray>()
                .map(|a| a.value(row).to_string())
                .or_else(|| col.as_any().downcast_ref::<TimestampMillisecondArray>().map(|a| a.value(row).to_string()))
                .unwrap_or_else(|| "?TS?".to_string())
        }
        DataType::Dictionary(_, _) => {
            if let Ok(casted) = arrow::compute::cast(col, &DataType::Utf8) {
                casted.as_any().downcast_ref::<StringArray>().map(|a| a.value(row).to_string()).unwrap_or_default()
            } else {
                "?DICT?".to_string()
            }
        }
        _ => format!("{:?}", col.data_type()),
    }
}
fn print_chaos(batch: &arrow::record_batch::RecordBatch) {
    let schema = batch.schema();
    if let Ok(process_idx) = schema.index_of("process") {
        let proc_col = batch.column(process_idx);
        let sev_col = batch.column(schema.index_of("severity").unwrap());
        let msg_col = batch.column(schema.index_of("message").unwrap());
        eprintln!("\n  CHAOS CANARY LOGS:");
        for row in 0..batch.num_rows() {
            if stringify_cell(proc_col, row) == "chaos-generator" {
                eprintln!("    [Sev {}] {}", stringify_cell(sev_col, row), stringify_cell(msg_col, row));
            }
        }
    }
}
