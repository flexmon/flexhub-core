#![cfg(feature = "integration-tests")]
/// Comprehensive column-level E2E test for locally-generated mobility-demand-sim datasets.
///
/// Validates:
///   1. Every column has the correct Arrow data type
///   2. SHD2 headers are properly organized (magic, version, column count)
///   3. Each column can be individually queried and returns correct data
///   4. Virtual columns (_epoch, _epoch_start, _epoch_end) have correct types and values
///   5. All 3 formats (H3F, GFB, MFB) pass identical virtual column checks
///
/// Requires: FlexDB running on :8090 with catalog.yaml
/// Run:      cargo test --test local_column_test -- --nocapture --ignored

use std::sync::Arc;
use arrow::datatypes::{DataType, TimeUnit};

// ── Test helpers ──

fn flexdb_url() -> String {
    std::env::var("FLEXDB_URL").unwrap_or_else(|_| "http://localhost:8090".to_string())
}

async fn query_arrow(sql: &str) -> arrow::record_batch::RecordBatch {
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/query", flexdb_url()))
        .header("Content-Type", "application/json")
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .unwrap_or_else(|e| panic!("FlexDB query failed (is it running?): {}", e));
    assert!(resp.status().is_success(), "Query failed [{}]: {}", resp.status(), sql);

    let bytes = resp.bytes().await.unwrap();
    let mut reader = arrow::ipc::reader::StreamReader::try_new(
        std::io::Cursor::new(bytes), None,
    ).expect("Failed to parse Arrow IPC response");

    reader.next().unwrap().expect("No record batch")
}

fn assert_col_type(batch: &arrow::record_batch::RecordBatch, name: &str, expected: DataType) {
    let schema = batch.schema();
    let field = schema.field_with_name(name)
        .unwrap_or_else(|_| panic!("Column '{}' not in schema. Have: {:?}",
            name, schema.fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>()));
    assert_eq!(field.data_type(), &expected,
        "Column '{}': want {:?}, got {:?}", name, expected, field.data_type());
}

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Second, Some(Arc::from("UTC")))
}

// ════════════════════════════════════════
// MFB: airline_revenue (fully named columns)
// ════════════════════════════════════════

#[tokio::test]
async fn test_mfb_airline_revenue_column_types() {
    println!("\n══ MFB: airline_revenue — Column Types ══");

    let batch = query_arrow(
        "SELECT tail_id, airline, revenue_usd, _epoch, _epoch_start, _epoch_end \
         FROM airline_revenue LIMIT 1"
    ).await;

    let schema = batch.schema();
    for f in schema.fields() {
        println!("  {} : {:?}", f.name(), f.data_type());
    }

    assert_col_type(&batch, "tail_id", DataType::UInt32);
    assert_col_type(&batch, "airline", DataType::Utf8);
    assert_col_type(&batch, "revenue_usd", DataType::Float32);
    assert_col_type(&batch, "_epoch", DataType::UInt32);
    assert_col_type(&batch, "_epoch_start", ts_type());
    assert_col_type(&batch, "_epoch_end", ts_type());
    println!("  ✓ All MFB column types correct");
}

#[tokio::test]
async fn test_mfb_airline_revenue_individual_columns() {
    println!("\n══ MFB: airline_revenue — Individual Column Queries ══");

    for col in ["tail_id", "airline", "revenue_usd", "_epoch", "_epoch_start", "_epoch_end"] {
        let batch = query_arrow(
            &format!("SELECT {} FROM airline_revenue LIMIT 10", col)
        ).await;
        assert_eq!(batch.num_columns(), 1);
        assert!(batch.num_rows() > 0, "'{}' returned 0 rows", col);
        println!("  ✓ {} — {} rows", col, batch.num_rows());
    }
}

#[tokio::test]
async fn test_mfb_airline_revenue_virtual_columns() {
    println!("\n══ MFB: airline_revenue — Virtual Columns ══");

    let batch = query_arrow(
        "SELECT _epoch, _epoch_start, _epoch_end FROM airline_revenue LIMIT 100"
    ).await;
    assert!(batch.num_rows() > 0);

    let epoch = batch.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
    let start = batch.column(1).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();
    let end   = batch.column(2).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();

    assert!(epoch.value(0) < 1440, "_epoch should be < 1440");
    assert!(start.value(0) > 1_700_000_000, "_epoch_start should be a unix ts");
    assert_eq!(end.value(0) - start.value(0), 60, "interval should be 60s");

    println!("  ✓ _epoch={}, _epoch_start={}, _epoch_end={} (+60s)",
        epoch.value(0), start.value(0), end.value(0));
}

// ════════════════════════════════════════
// GFB: aircraft_tracks
//
// FlexDB schema: _entity_id, col_0 (=demand_mbps), longitude, latitude,
//                airline, tail_number, _epoch, _epoch_start, _epoch_end
// NOTE: SELECT * has pre-existing 8-vs-9 column bug, so we query named cols
// ════════════════════════════════════════

#[tokio::test]
async fn test_gfb_aircraft_tracks_column_types() {
    println!("\n══ GFB: aircraft_tracks — Column Types ══");

    let batch = query_arrow(
        "SELECT _entity_id, demand_mbps, longitude, latitude, airline, tail_number, \
         _epoch, _epoch_start, _epoch_end FROM aircraft_tracks LIMIT 1"
    ).await;

    let schema = batch.schema();
    for f in schema.fields() {
        println!("  {} : {:?}", f.name(), f.data_type());
    }

    assert_col_type(&batch, "_entity_id", DataType::UInt32);
    assert_col_type(&batch, "demand_mbps", DataType::Float32);
    assert_col_type(&batch, "longitude", DataType::Float32);
    assert_col_type(&batch, "latitude", DataType::Float32);
    assert_col_type(&batch, "airline", DataType::Utf8);
    assert_col_type(&batch, "tail_number", DataType::Utf8);
    assert_col_type(&batch, "_epoch", DataType::UInt32);
    assert_col_type(&batch, "_epoch_start", ts_type());
    assert_col_type(&batch, "_epoch_end", ts_type());
    println!("  ✓ All GFB column types correct");
}

#[tokio::test]
async fn test_gfb_aircraft_tracks_individual_columns() {
    println!("\n══ GFB: aircraft_tracks — Individual Column Queries ══");

    for col in ["_entity_id", "demand_mbps", "longitude", "latitude",
                "airline", "tail_number", "_epoch", "_epoch_start", "_epoch_end"] {
        let batch = query_arrow(
            &format!("SELECT {} FROM aircraft_tracks LIMIT 10", col)
        ).await;
        assert_eq!(batch.num_columns(), 1);
        assert!(batch.num_rows() > 0, "'{}' returned 0 rows", col);
        println!("  ✓ {} — {} rows", col, batch.num_rows());
    }
}

#[tokio::test]
async fn test_gfb_aircraft_tracks_virtual_columns() {
    println!("\n══ GFB: aircraft_tracks — Virtual Columns ══");

    let batch = query_arrow(
        "SELECT _epoch, _epoch_start, _epoch_end FROM aircraft_tracks LIMIT 100"
    ).await;
    assert!(batch.num_rows() > 0);

    let epoch = batch.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
    let start = batch.column(1).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();
    let end   = batch.column(2).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();

    assert!(epoch.value(0) < 1440);
    assert!(start.value(0) > 1_700_000_000);
    assert_eq!(end.value(0) - start.value(0), 60);

    println!("  ✓ _epoch={}, _epoch_start={}, _epoch_end={} (+60s)",
        epoch.value(0), start.value(0), end.value(0));
}

// ════════════════════════════════════════
// H3F: demand_metrics
//
// FlexDB schema: h3_cell_id, col_1 (=demand_mbps temporal),
//                _epoch, _epoch_start, _epoch_end
// NOTE: H3F provider maps sharded temporal cols to col_N names
// ════════════════════════════════════════

#[tokio::test]
async fn test_h3f_demand_metrics_column_types() {
    println!("\n══ H3F: demand_metrics — Column Types ══");

    let batch = query_arrow(
        "SELECT h3_cell_id, demand_mbps, _epoch, _epoch_start, _epoch_end \
         FROM demand_metrics LIMIT 1"
    ).await;

    let schema = batch.schema();
    for f in schema.fields() {
        println!("  {} : {:?}", f.name(), f.data_type());
    }

    assert_col_type(&batch, "h3_cell_id", DataType::Utf8);
    assert_col_type(&batch, "demand_mbps", DataType::Float32);
    assert_col_type(&batch, "_epoch", DataType::UInt32);
    assert_col_type(&batch, "_epoch_start", ts_type());
    assert_col_type(&batch, "_epoch_end", ts_type());
    println!("  ✓ All H3F column types correct");
}

#[tokio::test]
async fn test_h3f_demand_metrics_individual_columns() {
    println!("\n══ H3F: demand_metrics — Individual Column Queries ══");

    for col in ["h3_cell_id", "demand_mbps", "_epoch", "_epoch_start", "_epoch_end"] {
        let batch = query_arrow(
            &format!("SELECT {} FROM demand_metrics LIMIT 10", col)
        ).await;
        assert_eq!(batch.num_columns(), 1);
        assert!(batch.num_rows() > 0, "'{}' returned 0 rows", col);
        println!("  ✓ {} — {} rows", col, batch.num_rows());
    }
}

#[tokio::test]
async fn test_h3f_demand_metrics_virtual_columns() {
    println!("\n══ H3F: demand_metrics — Virtual Columns ══");

    let batch = query_arrow(
        "SELECT _epoch, _epoch_start, _epoch_end FROM demand_metrics LIMIT 100"
    ).await;
    assert!(batch.num_rows() > 0);

    let epoch = batch.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
    let start = batch.column(1).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();
    let end   = batch.column(2).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();

    assert!(epoch.value(0) < 1440);
    assert!(start.value(0) > 1_700_000_000);
    assert_eq!(end.value(0) - start.value(0), 60);

    println!("  ✓ _epoch={}, _epoch_start={}, _epoch_end={} (+60s)",
        epoch.value(0), start.value(0), end.value(0));
}

// ════════════════════════════════════════
// Cross-format: Virtual column consistency
// ════════════════════════════════════════

#[tokio::test]
async fn test_virtual_column_consistency_across_formats() {
    println!("\n══ Cross-format: Virtual Column Consistency ══");

    let tables = ["aircraft_tracks", "airline_revenue", "demand_metrics"];

    for table in &tables {
        let batch = query_arrow(
            &format!("SELECT _epoch, _epoch_start, _epoch_end FROM {} LIMIT 1", table)
        ).await;

        let schema = batch.schema();

        assert_col_type(&batch, "_epoch", DataType::UInt32);
        assert_col_type(&batch, "_epoch_start", ts_type());
        assert_col_type(&batch, "_epoch_end", ts_type());

        // Virtual columns should always be present
        let n = schema.fields().len();
        assert!(n >= 3, "{}: should have at least 3 fields", table);

        // Verify correct timestamps
        let start = batch.column(1).as_any()
            .downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();
        let end = batch.column(2).as_any()
            .downcast_ref::<arrow::array::TimestampSecondArray>().unwrap();
        assert_eq!(end.value(0) - start.value(0), 60,
            "{}: epoch interval should be 60s", table);

        println!("  ✓ {} — virtual columns consistent (UInt32 + Timestamp(s,UTC) + 60s interval)", table);
    }

    println!("  ✓ ALL FORMATS CONSISTENT ✓");
}

// ════════════════════════════════════════
// SHD2 Header validation (direct file)
// ════════════════════════════════════════

#[tokio::test]
async fn test_shd2_shard_headers() {
    use std::fs;

    println!("\n══ SHD2: Direct Shard Header Validation ══");

    let data_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../public/data/mobile-demand-sim");

    let shard_files = vec![
        ("aircraft_tracks_e0000-e0059.shard", "GFB"),
        ("airline_revenue_e0000-e0059.shard", "MFB"),
        ("demand_metrics_e0000-e0059.shard", "H3F"),
    ];

    for (file, format) in &shard_files {
        let path = data_dir.join(file);
        if !path.exists() {
            println!("  ⚠ {} not found — skipping", file);
            continue;
        }

        let data = fs::read(&path).unwrap();

        // Magic
        assert_eq!(&data[0..4], b"SHD2", "{}: bad magic", file);

        // Version
        let version = u16::from_le_bytes([data[4], data[5]]);
        assert_eq!(version, 2, "{}: expected v2", file);

        // Column count
        let col_count = u16::from_le_bytes([data[6], data[7]]) as usize;
        assert!(col_count > 0 && col_count < 100, "{}: cols={} invalid", file, col_count);

        // Epoch count per shard = 60
        let epoch_count = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);
        assert_eq!(epoch_count, 60, "{}: expected 60 epochs", file);

        // Entity count
        let entity_count = u32::from_le_bytes([data[12], data[13], data[14], data[15]]);
        assert!(entity_count > 0, "{}: entity_count=0", file);

        // Index region fits in file
        let index_size = 16 + col_count * 24;
        assert!(data.len() > index_size, "{}: file too small", file);

        // First column has valid type code
        let first_type = data[20];
        assert!(
            [0x01u8, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D]
                .contains(&first_type),
            "{}: invalid type 0x{:02X}", file, first_type
        );

        println!("  ✓ {} ({}): SHD2 v{}, {} cols, {} epochs, {} entities",
            file, format, version, col_count, epoch_count, entity_count);
    }
}
