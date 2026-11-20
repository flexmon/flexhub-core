//! Print partition distribution and find exact duplicate rows with partition tracing.
//! Run: cargo run --release --bin check-partitions -- <shd3_file>

use std::collections::HashMap;
use arrow::array::*;
use arrow::datatypes::DataType;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let path = args.get(1).expect("Usage: check-partitions <file.shd3>");

    let data = std::fs::read(path).unwrap();
    let batch = flex_format::encode::decode_mfb_to_batch(&data).unwrap();
    let schema = batch.schema();
    let num_rows = batch.num_rows();

    eprintln!("File: {} ({} rows, {} columns)", path, num_rows, batch.num_columns());

    // 1. Print _partition distribution
    if let Ok(idx) = schema.index_of("_partition") {
        let arr = batch.column(idx).as_any().downcast_ref::<Int32Array>().unwrap();
        let mut counts: HashMap<i32, usize> = HashMap::new();
        for i in 0..arr.len() {
            *counts.entry(arr.value(i)).or_insert(0) += 1;
        }
        let mut sorted: Vec<_> = counts.iter().collect();
        sorted.sort_by_key(|(k, _)| *k);
        eprintln!("\n_partition distribution:");
        for (k, v) in &sorted {
            eprintln!("  partition {:2} : {:6} rows ({:.1}%)", k, v, (**v as f64 / num_rows as f64) * 100.0);
        }
        eprintln!("  Total partitions: {}", sorted.len());
    }

    // 2. Find duplicate (msid, cid, record_ts) tuples and trace their partition IDs
    let msid_idx = schema.index_of("msid").unwrap();
    let cid_idx = schema.index_of("cid").unwrap();
    let ts_idx = schema.index_of("record_ts").unwrap();
    let part_idx = schema.index_of("_partition").ok();

    let msid_col = arrow::compute::cast(batch.column(msid_idx), &DataType::Utf8).unwrap();
    let msid_arr = msid_col.as_any().downcast_ref::<StringArray>().unwrap();
    let cid_arr = batch.column(cid_idx).as_any().downcast_ref::<Int32Array>().unwrap();
    let ts_arr = batch.column(ts_idx).as_any().downcast_ref::<TimestampSecondArray>().unwrap();
    let part_arr = part_idx.map(|i| batch.column(i).as_any().downcast_ref::<Int32Array>().unwrap());

    let mut seen: HashMap<String, Vec<(usize, Option<i32>)>> = HashMap::new();
    for i in 0..num_rows {
        let key = format!("{}|{}|{}", msid_arr.value(i), cid_arr.value(i), ts_arr.value(i));
        let partition = part_arr.map(|a| a.value(i));
        seen.entry(key).or_default().push((i, partition));
    }

    let dups: Vec<_> = seen.iter().filter(|(_, v)| v.len() > 1).collect();
    eprintln!("\nDuplicate composite keys (msid|cid|record_ts): {}", dups.len());

    // Check if duplicates are from same partition or different partitions
    let mut same_partition = 0;
    let mut cross_partition = 0;

    for (key, occurrences) in &dups {
        let partitions: Vec<Option<i32>> = occurrences.iter().map(|(_, p)| *p).collect();
        let unique_parts: std::collections::HashSet<_> = partitions.iter().cloned().collect();
        
        if unique_parts.len() == 1 {
            same_partition += 1;
        } else {
            cross_partition += 1;
        }

        if dups.len() <= 20 || cross_partition <= 5 {
            eprintln!("  {} → rows {:?}, partitions {:?}",
                key,
                occurrences.iter().map(|(r, _)| *r).collect::<Vec<_>>(),
                partitions);
        }
    }

    eprintln!("\nDuplicate source analysis:");
    eprintln!("  Same partition (Kafka redelivery):     {}", same_partition);
    eprintln!("  Cross partition (topic key collision): {}", cross_partition);

    if same_partition > 0 && cross_partition == 0 {
        eprintln!("\n  ➡️  ROOT CAUSE: Kafka at-least-once redelivery.");
        eprintln!("     These duplicates come from Kafka rebalances or consumer restarts.");
        eprintln!("     Fix: Deduplication at the stage chain level (add a dedup stage).");
    } else if cross_partition > 0 {
        eprintln!("\n  ➡️  ROOT CAUSE: Same entity routed to multiple partitions.");
        eprintln!("     The Kafka topic is not keyed by the entity (msid).");
        eprintln!("     Fix: Ensure upstream producer keys messages by the entity identifier.");
    }
}
