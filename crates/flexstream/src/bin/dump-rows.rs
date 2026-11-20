//! Dump the first N rows of a .shd3 shard file (MFB or GFB) as a formatted table.
//!
//! Run: cargo run --bin dump-rows -- <path.shd3> [num_rows]

use std::env;
use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!("Usage: dump-rows <path.shd3> [num_rows]");
        std::process::exit(1);
    }

    let path = &args[1];
    let max_rows: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(25);

    let data = std::fs::read(path).unwrap_or_else(|e| {
        eprintln!("Failed to read {}: {}", path, e);
        std::process::exit(1);
    });

    // Decompress outer gzip if needed
    let raw = if data.len() >= 2 && data[0] == 0x1f && data[1] == 0x8b {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(&data[..]);
        let mut decompressed = Vec::new();
        decoder.read_to_end(&mut decompressed).unwrap();
        eprintln!("Outer decompressed: {} → {} bytes", data.len(), decompressed.len());
        decompressed
    } else {
        data
    };

    // SHD3 gets a column-by-column dump that survives a bad column; every other
    // shard format (SHD4) decodes through the shared reader.
    if raw.len() >= 4 && &raw[0..4] == b"SHD3" {
        dump_shd3(&raw, max_rows);
    } else {
        let batch = match flex_format::encode::decode_mfb_to_batch(&raw) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("DECODE FAILED: {}", e);
                std::process::exit(1);
            }
        };
        print_batch(&batch, max_rows);
    }
}

fn dump_shd3(raw: &[u8], max_rows: usize) {
    use flex_format::shard_v3_types::*;
    use flex_format::decode_shard_v3::decode_column_to_arrow_from_gz;

    // Parse header (little-endian u32)
    let json_len = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]) as usize;
    let json_bytes = &raw[8..8 + json_len];
    let schema: ShardV3Schema = serde_json::from_slice(json_bytes).unwrap_or_else(|e| {
        eprintln!("Failed to parse SHD3 JSON schema: {}", e);
        std::process::exit(1);
    });

    eprintln!("SHD3 format — epochs: {}, entities: {}, columns: {}",
        schema.epoch_count, schema.entity_count, schema.columns.len());

    let row_count = schema.entity_count as usize;

    // Decode all columns
    let mut current_offset = 8 + json_len;
    let mut fields = Vec::new();
    let mut arrays: Vec<Arc<dyn Array>> = Vec::new();

    for col in &schema.columns {
        let compressed = &raw[current_offset..current_offset + col.compressed_len as usize];
        match decode_column_to_arrow_from_gz(col.data_type, compressed, col.decompressed_len as usize, row_count) {
            Ok(arr) => {
                fields.push(Field::new(&col.name, arr.data_type().clone(), true));
                arrays.push(arr);
            }
            Err(e) => {
                eprintln!("  ⚠ Column '{}' decode failed: {}", col.name, e);
            }
        }
        current_offset += col.compressed_len as usize;
    }

    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema, arrays).unwrap_or_else(|e| {
        eprintln!("Failed to build RecordBatch: {}", e);
        std::process::exit(1);
    });

    print_batch(&batch, max_rows);
}

fn print_batch(batch: &RecordBatch, max_rows: usize) {
    let schema = batch.schema();
    let num_rows = batch.num_rows().min(max_rows);
    let num_cols = batch.num_columns();

    eprintln!("Total: {} rows × {} columns (showing first {})\n", batch.num_rows(), num_cols, num_rows);

    // Print header
    let col_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    for (i, name) in col_names.iter().enumerate() {
        if i > 0 { print!(" | "); }
        print!("{:>20}", truncate(name, 20));
    }
    println!();
    for (i, _) in col_names.iter().enumerate() {
        if i > 0 { print!("-+-"); }
        print!("{}", "-".repeat(20));
    }
    println!();

    // Print rows
    for row in 0..num_rows {
        for (col_idx, _) in col_names.iter().enumerate() {
            if col_idx > 0 { print!(" | "); }
            let val = stringify_cell(batch.column(col_idx), row);
            print!("{:>20}", truncate(&val, 20));
        }
        println!();
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() > max {
        format!("{}…", &s[..max - 1])
    } else {
        s.to_string()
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
            col.as_any().downcast_ref::<Float32Array>().map(|a| format!("{:.6}", a.value(row))).unwrap_or_default()
        }
        DataType::Float64 => {
            col.as_any().downcast_ref::<Float64Array>().map(|a| format!("{:.6}", a.value(row))).unwrap_or_default()
        }
        DataType::Timestamp(_, _) => {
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
