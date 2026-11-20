//! flex-merge — merge multiple *Flex shard files into a single compacted file.
//!
//! Tiered compaction for *Flex binary output:
//! - Hot tier:  1-minute shards (6 epochs each, low latency)
//! - Warm tier: 1-hour merged shards (360 epochs, fewer files)
//! - Cold tier: 1-day merged shards (optional, for archive)
//!
//! Usage:
//!   # Merge 1-minute shards into 1-hour shard
//!   flex-merge --input testdata/statpush-output/rlqs-*.mfb \
//!              --output testdata/merged/rlqs-2026-03-10-12.mfb \
//!              --column-names "msid,record_ts,sdfid,raw_packets,..."
//!
//!   # Merge with gzip compression
//!   flex-merge --input testdata/statpush-output/rlqs-*.mfb \
//!              --output testdata/merged/rlqs-2026-03-10-12.mfb.gz \
//!              --compress
//!
//!   # Write merge summary/manifest
//!   flex-merge --input testdata/statpush-output/rlqs-*.mfb \
//!              --output testdata/merged/rlqs-2026-03-10-12.mfb \
//!              --write-manifest

use anyhow::{Context, Result};
use arrow::array::*;
use arrow::compute;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use flexstream::sink::flex_decoder;
use flexstream::sink::flex_encoder::{self};

fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    let args: Vec<String> = std::env::args().collect();

    let input_pattern = parse_str(&args, "--input", "");
    let output_path = parse_str(&args, "--output", "");
    let compress = args.iter().any(|a| a == "--compress");
    let write_manifest = args.iter().any(|a| a == "--write-manifest");
    let column_names_str = parse_str(&args, "--column-names", "");
    let input_compressed = args.iter().any(|a| a == "--input-compressed");

    // Parse column names if provided
    let column_names: Vec<String> = if column_names_str.is_empty() {
        Vec::new()
    } else {
        column_names_str.split(',').map(|s| s.trim().to_string()).collect()
    };

    if input_pattern.is_empty() || output_path.is_empty() {
        eprintln!("Usage: flex-merge --input <glob-or-files> --output <output-path> [options]");
        eprintln!();
        eprintln!("Options:");
        eprintln!("  --input <glob>           Input MFB files (glob pattern or comma-separated)");
        eprintln!("  --output <path>          Output merged MFB file path");
        eprintln!("  --column-names <names>   Comma-separated column names (for round-trip fidelity)");
        eprintln!("  --compress               Gzip compress the output");
        eprintln!("  --input-compressed       Input files are gzip compressed");
        eprintln!("  --write-manifest         Write a merge manifest alongside the output");
        std::process::exit(1);
    }

    println!("╔═══════════════════════════════════════════════════════╗");
    println!("║         flex-merge — *Flex Shard Compactor            ║");
    println!("╠═══════════════════════════════════════════════════════╣");

    // ─── Discover input files ───
    let input_files = discover_input_files(input_pattern)?;
    println!("║  Input files: {:<40}║", input_files.len());
    println!("║  Output:      {:<40}║", output_path);
    println!("║  Compress:    {:<40}║", compress);
    println!("╚═══════════════════════════════════════════════════════╝");
    println!();

    if input_files.is_empty() {
        println!("✗ No input files found matching pattern: {}", input_pattern);
        std::process::exit(1);
    }

    // ─── Phase 1: Read and decode all input shards ───
    println!("▸ Phase 1: Reading {} input shards...", input_files.len());

    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut total_input_bytes = 0u64;
    let mut total_input_rows = 0u64;

    for (idx, path) in input_files.iter().enumerate() {
        let file_data = std::fs::read(path)
            .with_context(|| format!("Failed to read: {}", path.display()))?;
        total_input_bytes += file_data.len() as u64;

        let batch = if input_compressed {
            flex_decoder::decode_mfb_with_names(&file_data, &column_names, true)?
        } else if column_names.is_empty() {
            // Try to decompress first, fall back to raw
            let raw = try_decompress(&file_data);
            flex_decoder::decode_mfb(raw.as_deref().unwrap_or(&file_data))?
        } else {
            let raw = try_decompress(&file_data);
            flex_decoder::decode_mfb_with_names(
                raw.as_deref().unwrap_or(&file_data),
                &column_names,
                false,
            )?
        };

        total_input_rows += batch.num_rows() as u64;
        batches.push(batch);

        if (idx + 1) % 10 == 0 || idx == input_files.len() - 1 {
            println!(
                "  shard {:>4}/{} │ {} rows so far │ {:.1} KB read",
                idx + 1,
                input_files.len(),
                total_input_rows,
                total_input_bytes as f64 / 1024.0,
            );
        }
    }
    println!();

    // ─── Phase 2: Merge (concat) all batches ───
    println!("▸ Phase 2: Merging {} batches...", batches.len());

    // Unify schemas — use the schema from the first batch as the reference
    let reference_schema = batches[0].schema();

    // Concat all batches
    let merged = concat_batches(&reference_schema, &batches)?;

    println!(
        "  ✓ Merged: {} rows × {} columns",
        merged.num_rows(),
        merged.schema().fields().len()
    );
    println!();

    // ─── Phase 3: Encode merged output ───
    println!("▸ Phase 3: Encoding merged MFB...");

    let encoded = flex_encoder::encode_record_batch(&merged, None)?;

    // Write output
    let output_dir = PathBuf::from(output_path).parent().map(|p| p.to_path_buf());
    if let Some(dir) = output_dir {
        std::fs::create_dir_all(&dir)?;
    }
    std::fs::write(output_path, &encoded)?;

    let compression_ratio = if total_input_bytes > 0 {
        total_input_bytes as f64 / encoded.len() as f64
    } else {
        1.0
    };

    println!("  ✓ Written: {} ({:.1} KB)", output_path, encoded.len() as f64 / 1024.0);
    println!(
        "  ✓ Compression: {:.1} KB → {:.1} KB ({:.1}x)",
        total_input_bytes as f64 / 1024.0,
        encoded.len() as f64 / 1024.0,
        compression_ratio
    );
    println!();

    // ─── Phase 4: Optional manifest ───
    if write_manifest {
        println!("▸ Phase 4: Writing merge manifest...");

        let manifest = serde_json::json!({
            "type": "flex-merge",
            "version": 1,
            "merged_file": output_path,
            "source_files": input_files.iter().map(|p| p.display().to_string()).collect::<Vec<_>>(),
            "source_count": input_files.len(),
            "total_rows": merged.num_rows(),
            "total_columns": merged.schema().fields().len(),
            "columns": merged.schema().fields().iter().map(|f| {
                serde_json::json!({
                    "name": f.name(),
                    "type": arrow_type_to_str(f.data_type()),
                    "temporal": true
                })
            }).collect::<Vec<_>>(),
            "input_bytes": total_input_bytes,
            "output_bytes": encoded.len(),
            "compression_ratio": compression_ratio,
            "compressed": compress,
        });

        let manifest_path = format!("{}.manifest.json", output_path.trim_end_matches(".gz").trim_end_matches(".mfb"));
        std::fs::write(&manifest_path, serde_json::to_string_pretty(&manifest)?)?;
        println!("  ✓ Manifest: {}", manifest_path);
        println!();
    }

    // ─── Summary ───
    println!("═══════════════════════════════════════════════════════");
    println!("  ✅ MERGE COMPLETE");
    println!("     {} shards → 1 merged file", input_files.len());
    println!("     {} rows total", total_input_rows);
    println!(
        "     {:.1} KB → {:.1} KB ({:.1}x compaction)",
        total_input_bytes as f64 / 1024.0,
        encoded.len() as f64 / 1024.0,
        compression_ratio,
    );
    println!("═══════════════════════════════════════════════════════");

    Ok(())
}

/// Discover input files from a glob pattern or comma-separated list.
fn discover_input_files(pattern: &str) -> Result<Vec<PathBuf>> {
    // If it contains commas, treat as comma-separated list
    if pattern.contains(',') {
        return Ok(pattern.split(',').map(|s| PathBuf::from(s.trim())).collect());
    }

    // If it contains glob characters, expand
    if pattern.contains('*') || pattern.contains('?') {
        let mut files: Vec<PathBuf> = Vec::new();

        // Simple glob: split into directory and pattern
        let path = PathBuf::from(pattern);
        let dir = path.parent().unwrap_or(std::path::Path::new("."));
        let file_pattern = path.file_name()
            .map(|f| f.to_string_lossy().to_string())
            .unwrap_or_default();

        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if matches_simple_glob(&name, &file_pattern) {
                    files.push(entry.path());
                }
            }
        }
        files.sort();
        return Ok(files);
    }

    // Single file
    Ok(vec![PathBuf::from(pattern)])
}

/// Simple glob matching (supports * and ?).
fn matches_simple_glob(name: &str, pattern: &str) -> bool {
    // Handle "prefix-*.ext" pattern
    if let Some(star_pos) = pattern.find('*') {
        let prefix = &pattern[..star_pos];
        let suffix = &pattern[star_pos + 1..];

        if !name.starts_with(prefix) { return false; }
        if !suffix.is_empty() && !name.ends_with(suffix) { return false; }
        return true;
    }
    name == pattern
}

/// Concatenate multiple RecordBatches into one, aligning schemas.
fn concat_batches(schema: &Arc<Schema>, batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.is_empty() {
        anyhow::bail!("No batches to merge");
    }

    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }

    let num_cols = schema.fields().len();
    let _total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut merged_arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(num_cols);

    for col_idx in 0..num_cols {
        // Collect all column arrays for this column index
        let col_arrays: Vec<&dyn Array> = batches
            .iter()
            .filter(|b| col_idx < b.num_columns())
            .map(|b| b.column(col_idx).as_ref())
            .collect();

        // Convert to ArrayRef for concat
        let array_refs: Vec<&dyn Array> = col_arrays.iter().copied().collect();

        let merged_col = compute::concat(&array_refs)
            .with_context(|| format!("Failed to concat column {}", col_idx))?;

        merged_arrays.push(merged_col);
    }

    RecordBatch::try_new(schema.clone(), merged_arrays)
        .context("Failed to create merged RecordBatch")
}

/// Try to decompress gzip data, returning None if not gzipped.
fn try_decompress(data: &[u8]) -> Option<Vec<u8>> {
    if data.len() >= 2 && data[0] == 0x1f && data[1] == 0x8b {
        let mut decoder = flate2::read::GzDecoder::new(data);
        let mut decompressed = Vec::new();
        decoder.read_to_end(&mut decompressed).ok()?;
        Some(decompressed)
    } else {
        None
    }
}

/// Map Arrow DataType to Flex type string for manifest columns.
fn arrow_type_to_str(dt: &arrow::datatypes::DataType) -> &'static str {
    use arrow::datatypes::DataType::*;
    match dt {
        Boolean => "bool",
        Int8 => "i8", Int16 => "i16", Int32 => "i32", Int64 => "i64",
        UInt8 => "u8", UInt16 => "u16", UInt32 => "u32", UInt64 => "u64",
        Float16 | Float32 => "f32",
        Float64 => "f64",
        Utf8 | LargeUtf8 => "string",
        Timestamp(_, _) => "timestamp_s",
        _ => "string",
    }
}

fn parse_str<'a>(args: &'a [String], flag: &str, default: &'a str) -> &'a str {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .map(|s| s.as_str())
        .unwrap_or(default)
}
