//! Interactive SQL REPL for FlexDB.
//!
//! Provides a readline-enabled SQL prompt that queries DataFusion
//! directly in-process (no HTTP server needed).

use std::sync::Arc;

use arrow::array::*;
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use datafusion::prelude::*;
use rustyline::error::ReadlineError;
use rustyline::DefaultEditor;

use crate::catalog::FlexCatalog;
use crate::catalog::dataset_config::DatasetCatalogConfig;
use crate::provider::mfb_provider::MfbTableProvider;

use datafusion::catalog::TableProvider;
use datafusion::datasource::view::ViewTable;

/// Run the interactive SQL REPL.
pub async fn run_repl(catalog: Arc<FlexCatalog>, config: Arc<DatasetCatalogConfig>) -> anyhow::Result<()> {
    // Build DataFusion context with all tables pre-registered
    let ctx = SessionContext::new();

    // Register spatial/math/datetime/json UDFs (same set as the HTTP server)
    crate::udfs::register_all_udfs(&ctx);

    // Register all tables (MFB, H3F, GFB)
    let mut table_count = 0;
    for (_key, entry) in &catalog.tables {
        let schema = entry.schema.clone();
        let bare = entry.name.clone();
        let display_name = crate::catalog::qualified_name(schema.as_deref(), &bare);
        let result: Result<Arc<dyn datafusion::datasource::TableProvider>, _> = if entry.manifest.is_mfb() {
            MfbTableProvider::from_manifest(
                entry.manifest.clone(),
                entry.data_dir.clone(),
                entry.store.clone(),
                entry.file_prefixes.clone(),
            ).await.map(|p| Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider>)
        } else if entry.manifest.is_h3f() {
            use crate::provider::h3f_provider::H3fTableProvider;
            H3fTableProvider::from_manifest(
                entry.manifest.clone(),
                entry.data_dir.clone(),
                entry.store.clone(),
                entry.file_prefixes.clone(),
            ).await.map(|p| Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider>)
        } else if entry.manifest.is_gfb() {
            use crate::provider::gfb_provider::GfbTableProvider;
            GfbTableProvider::from_manifest(
                entry.manifest.clone(),
                entry.data_dir.clone(),
                entry.store.clone(),
                entry.file_prefixes.clone(),
            ).await.map(|p| Arc::new(p) as Arc<dyn datafusion::datasource::TableProvider>)
        } else {
            eprintln!("⚠ Skipping table '{}': unsupported format '{}'", display_name, entry.manifest.format);
            continue;
        };

        match result {
            Ok(provider) => {
                crate::register::ensure_schema(&ctx, schema.as_deref().unwrap_or("")).await;
                ctx.register_table(crate::register::table_ref(schema.as_deref(), &bare), provider)?;
                table_count += 1;
            }
            Err(e) => {
                eprintln!("⚠ Failed to load table '{}': {}", display_name, e);
            }
        }
    }

    // Register views
    let mut view_count = 0;
    for view in &config.views {
        match crate::register::register_view(&ctx, view.schema.as_deref(), &view.name, &view.sql).await {
            Ok(_) => {
                view_count += 1;
            }
            Err(e) => {
                eprintln!("⚠ Failed to register view '{}': {}", view.name, e);
            }
        }
    }

    println!();
    println!("╔══════════════════════════════════════════╗");
    println!("║          FlexDB SQL REPL v0.1            ║");
    println!("╚══════════════════════════════════════════╝");
    println!();
    println!("  {} table(s) loaded:", table_count);
    for name in catalog.table_names() {
        if let Some(entry) = catalog.get_table(&name) {
            let cols = entry.manifest.columns.as_ref()
                .map(|c| c.iter().map(|col| col.name.as_str()).collect::<Vec<_>>().join(", "))
                .unwrap_or_default();
            if let Some(ref si) = entry.streaming_info {
                println!("    • {} — streaming (live: {}s/{}, merged: {}s/{}) [{}]",
                    name, si.live_interval, si.live_ttl,
                    si.merged_interval, si.merged_ttl, cols);
            } else {
                println!("    • {} ({} entities, {} epochs) [{}]",
                    name, entry.manifest.entity_count, entry.manifest.epoch_count, cols);
            }
        }
    }

    if view_count > 0 {
        println!();
        println!("  {} view(s) loaded:", view_count);
        for view in &config.views {
            println!("    • {}", view.name);
        }
    }

    println!();
    println!("  Type SQL queries, or:");
    println!("    .tables     — list tables and views");
    println!("    .schema T   — show schema for table T");
    println!("    .view V     — show SQL definition for view V");
    println!("    .quit       — exit");
    println!();

    let history_path = dirs_next().unwrap_or_default();
    let mut rl = DefaultEditor::new()?;
    let _ = rl.load_history(&history_path);

    loop {
        let readline = rl.readline("flexdb> ");
        match readline {
            Ok(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                let _ = rl.add_history_entry(trimmed);

                // Handle dot commands
                if trimmed.starts_with('.') {
                    handle_dot_command(trimmed, &catalog, &config);
                    continue;
                }

                // Execute SQL
                let t0 = std::time::Instant::now();
                match ctx.sql(trimmed).await {
                    Ok(df) => {
                        match df.collect().await {
                            Ok(batches) => {
                                let elapsed = t0.elapsed();
                                let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                                print_batches(&batches);
                                println!(
                                    "\n({} row{} in {:.1}ms)",
                                    total_rows,
                                    if total_rows == 1 { "" } else { "s" },
                                    elapsed.as_secs_f64() * 1000.0,
                                );
                            }
                            Err(e) => eprintln!("Error: {}", e),
                        }
                    }
                    Err(e) => eprintln!("Error: {}", e),
                }
            }
            Err(ReadlineError::Interrupted) => {
                println!("^C");
                continue;
            }
            Err(ReadlineError::Eof) => {
                println!("Bye!");
                break;
            }
            Err(e) => {
                eprintln!("Error: {}", e);
                break;
            }
        }
    }

    let _ = rl.save_history(&history_path);
    Ok(())
}

fn handle_dot_command(cmd: &str, catalog: &FlexCatalog, config: &DatasetCatalogConfig) {
    let parts: Vec<&str> = cmd.split_whitespace().collect();
    match parts[0] {
        ".quit" | ".exit" | ".q" => std::process::exit(0),
        ".tables" => {
            println!();
            for name in catalog.table_names() {
                if let Some(entry) = catalog.get_table(&name) {
                    if let Some(ref si) = entry.streaming_info {
                        println!("  {} — {} (live: {}s/{}, merged: {}s/{})",
                            name, entry.manifest.format,
                            si.live_interval, si.live_ttl,
                            si.merged_interval, si.merged_ttl);
                    } else {
                        println!("  {} — {} ({} entities, {} epochs)",
                            name, entry.manifest.format,
                            entry.manifest.entity_count, entry.manifest.epoch_count);
                    }
                }
            }

            // List views
            if !config.views.is_empty() {
                println!("\n  Views:");
                for view in &config.views {
                    println!("    {} (view)", view.name);
                }
            }

            println!();
        }
        ".view" => {
            if parts.len() < 2 {
                eprintln!("Usage: .view <view_name>");
                return;
            }
            let view_name = parts[1];
            match config.views.iter().find(|v| v.name == view_name) {
                Some(view) => {
                    println!();
                    println!("  View: {}", view.name);
                    println!();
                    println!("  SQL:");
                    // Pretty-print SQL with indentation
                    for line in view.sql.lines() {
                        println!("    {}", line);
                    }
                    println!();
                }
                None => eprintln!("View '{}' not found", view_name),
            }
        }
        ".schema" => {
            if parts.len() < 2 {
                eprintln!("Usage: .schema <table_name>");
                return;
            }
            let table_name = parts[1];
            match catalog.get_table(table_name) {
                Some(entry) => {
                    println!();
                    println!("  Table: {}", table_name);
                    println!("  Format: {}", entry.manifest.format);
                    println!("  Entities: {}", entry.manifest.entity_count);
                    println!("  Epochs: {} (interval: {}s)", entry.manifest.epoch_count, entry.manifest.epoch_interval);
                    println!();
                    println!("  Columns:");
                    println!("    _epoch          UInt32   (virtual — epoch index)");
                    println!("    _epoch_start    Timestamp(s, UTC) (virtual — epoch start)");
                    println!("    _epoch_end      Timestamp(s, UTC) (virtual — epoch end)");
                    if let Some(cols) = &entry.manifest.columns {
                        for col in cols {
                            let temporal = if col.temporal { " (temporal)" } else { " (static)" };
                            println!("    {:<16} {:<8} {}", col.name, col.col_type, temporal);
                        }
                    }
                    println!();
                }
                None => eprintln!("Table '{}' not found", table_name),
            }
        }
        _ => eprintln!("Unknown command: {}. Try .tables, .schema <name>, .view <name>, or .quit", parts[0]),
    }
}

/// Pretty-print Arrow RecordBatches as a table.
fn print_batches(batches: &[RecordBatch]) {
    if batches.is_empty() {
        println!("(empty result)");
        return;
    }

    let schema = batches[0].schema();
    let col_count = schema.fields().len();

    // Collect all string values and calculate column widths
    let headers: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut all_rows: Vec<Vec<String>> = Vec::new();

    for batch in batches {
        for row_idx in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(col_count);
            for col_idx in 0..col_count {
                row.push(format_value(batch.column(col_idx).as_ref(), row_idx));
            }
            all_rows.push(row);
        }
    }

    // Calculate column widths
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in &all_rows {
        for (i, val) in row.iter().enumerate() {
            widths[i] = widths[i].max(val.len());
        }
    }

    // Print header
    let separator: String = widths.iter().map(|w| "─".repeat(w + 2)).collect::<Vec<_>>().join("┼");
    let header_line: String = headers.iter().enumerate()
        .map(|(i, h)| format!(" {:<width$} ", h, width = widths[i]))
        .collect::<Vec<_>>().join("│");

    println!("┌{}┐", widths.iter().map(|w| "─".repeat(w + 2)).collect::<Vec<_>>().join("┬"));
    println!("│{}│", header_line);
    println!("├{}┤", separator);

    // Print rows (cap at 1000 for display)
    let display_count = all_rows.len().min(1000);
    for row in &all_rows[..display_count] {
        let line: String = row.iter().enumerate()
            .map(|(i, v)| format!(" {:<width$} ", v, width = widths[i]))
            .collect::<Vec<_>>().join("│");
        println!("│{}│", line);
    }

    println!("└{}┘", widths.iter().map(|w| "─".repeat(w + 2)).collect::<Vec<_>>().join("┴"));

    if all_rows.len() > 1000 {
        println!("  ... {} more rows not shown", all_rows.len() - 1000);
    }
}

fn format_value(array: &dyn Array, idx: usize) -> String {
    if array.is_null(idx) {
        return "NULL".to_string();
    }
    match array.data_type() {
        DataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            format!("{:.4}", a.value(idx))
        }
        DataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            format!("{:.4}", a.value(idx))
        }
        DataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            a.value(idx).to_string()
        }
        DataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            a.value(idx).to_string()
        }
        DataType::UInt8 => {
            let a = array.as_any().downcast_ref::<UInt8Array>().unwrap();
            a.value(idx).to_string()
        }
        DataType::UInt16 => {
            let a = array.as_any().downcast_ref::<UInt16Array>().unwrap();
            a.value(idx).to_string()
        }
        DataType::UInt32 => {
            let a = array.as_any().downcast_ref::<UInt32Array>().unwrap();
            a.value(idx).to_string()
        }
        DataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            a.value(idx).to_string()
        }
        DataType::Utf8 => {
            let a = array.as_any().downcast_ref::<StringArray>().unwrap();
            a.value(idx).to_string()
        }
        DataType::Dictionary(key_type, _) => {
            match **key_type {
                DataType::UInt8 => {
                    let a = array.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt8Type>>().unwrap();
                    let values = a.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
                    let key = a.keys().value(idx);
                    values.value(key as usize).to_string()
                }
                DataType::UInt16 => {
                    let a = array.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>>().unwrap();
                    let values = a.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
                    let key = a.keys().value(idx);
                    values.value(key as usize).to_string()
                }
                DataType::UInt32 => {
                    let a = array.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>().unwrap();
                    let values = a.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
                    let key = a.keys().value(idx);
                    values.value(key as usize).to_string()
                }
                _ => format!("<?{:?}>", array.data_type()),
            }
        }
        DataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            a.value(idx).to_string()
        }
        DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => {
            let a = array.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
            let secs = a.value(idx);
            let days = secs / 86400;
            let day_secs = secs % 86400;
            let h = day_secs / 3600;
            let m = (day_secs % 3600) / 60;
            let s = day_secs % 60;
            let (y, mo, d) = crate::api::query::civil_from_days(days);
            format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02} UTC", y, mo, d, h, m, s)
        }
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => {
            let a = array.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
            let millis = a.value(idx);
            let secs = millis / 1000;
            let ms = millis % 1000;
            let days = secs / 86400;
            let day_secs = secs % 86400;
            let h = day_secs / 3600;
            let m = (day_secs % 3600) / 60;
            let s = day_secs % 60;
            let (y, mo, d) = crate::api::query::civil_from_days(days);
            format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03} UTC", y, mo, d, h, m, s, ms)
        }
        DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, _) => {
            let a = array.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
            let micros = a.value(idx);
            let secs = micros / 1_000_000;
            let us = micros % 1_000_000;
            let days = secs / 86400;
            let day_secs = secs % 86400;
            let h = day_secs / 3600;
            let m = (day_secs % 3600) / 60;
            let s = day_secs % 60;
            let (y, mo, d) = crate::api::query::civil_from_days(days);
            format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06} UTC", y, mo, d, h, m, s, us)
        }
        DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, _) => {
            let a = array.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
            let nanos = a.value(idx);
            let secs = nanos / 1_000_000_000;
            let ns = nanos % 1_000_000_000;
            let days = secs / 86400;
            let day_secs = secs % 86400;
            let h = day_secs / 3600;
            let m = (day_secs % 3600) / 60;
            let s = day_secs % 60;
            let (y, mo, d) = crate::api::query::civil_from_days(days);
            format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:09} UTC", y, mo, d, h, m, s, ns)
        }
        DataType::List(_) => {
            let a = array.as_any().downcast_ref::<arrow::array::ListArray>().unwrap();
            let inner = a.value(idx);
            let parts: Vec<String> = (0..inner.len())
                .map(|i| format_value(inner.as_ref(), i))
                .collect();
            format!("[{}]", parts.join(", "))
        }
        _ => format!("<?{:?}>", array.data_type()),
    }
}

fn dirs_next() -> Option<String> {
    std::env::var("HOME").ok().map(|h| format!("{}/.flexdb_history", h))
}
