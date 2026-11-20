#![cfg(feature = "integration-tests")]
/// E2E test for format standardization (GFB, H3F, MFB).
/// 
/// Validates:
///   1. Hash-based column resolution (longitude, latitude, altitude, etc.)
///   2. Dictionary resolution for DICT_STRING columns (provider, status, region, etc.)
///   3. Geometry first-class citizen handling (longitude, latitude, altitude)
///   4. Virtual column consistency (_epoch, _epoch_start, _epoch_end)
///   5. Temporal sharding and query correctness

use std::sync::Arc;
use arrow::datatypes::{DataType, TimeUnit};

fn flexdb_url() -> String {
    std::env::var("FLEXDB_URL").unwrap_or_else(|_| "http://localhost:8090".to_string())
}

async fn query_arrow(sql: &str) -> Vec<arrow::record_batch::RecordBatch> {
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
    let reader = arrow::ipc::reader::StreamReader::try_new(
        std::io::Cursor::new(bytes), None,
    ).expect("Failed to parse Arrow IPC response");

    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch.expect("Failed to decode batch from stream"));
    }
    batches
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

#[tokio::test]
async fn test_gfb_standardization() {
    println!("\n══ GFB: test_gfb Standardization ══");

    // 1. Verify schema and first-class geometry columns
    let batches = query_arrow(
        "SELECT mac_address, provider, status, longitude, latitude, altitude, speed, _epoch FROM test_gfb LIMIT 1"
    ).await;
    assert!(!batches.is_empty(), "Expected at least 1 batch");
    let batch = &batches[0];
    
    assert_col_type(&batch, "mac_address", DataType::Utf8);
    assert_col_type(&batch, "provider", DataType::Utf8);
    assert_col_type(&batch, "status", DataType::Utf8);
    assert_col_type(&batch, "longitude", DataType::Float32); // Geometry column 0
    assert_col_type(&batch, "latitude", DataType::Float32);  // Geometry column 1
    assert_col_type(&batch, "altitude", DataType::Float32);  // Geometry column 2
    assert_col_type(&batch, "speed", DataType::Float32);
    assert_col_type(&batch, "_epoch", DataType::UInt32);
    
    // 2. Verify dictionary resolution (should be Utf8 in Arrow)
    // mac_address was encoded as Utf8 in RecordBatch -> SHD2 becomes DICT_STRING
    // Provider/Status also DICT_STRING
    
    // 3. Verify record counts (10 entities per epoch)
    let batches = query_arrow("SELECT count(*) as count FROM test_gfb WHERE _epoch = 0").await;
    let count = batches[0].column(0).as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(count, 10);
    
    println!("  ✓ GFB counts and column types correct");
}

#[tokio::test]
async fn test_h3f_standardization() {
    println!("\n══ H3F: test_h3f Standardization ══");

    let batches = query_arrow(
        "SELECT h3_cell_id, region, tier, load, _epoch, _epoch_start FROM test_h3f LIMIT 1"
    ).await;
    let batch = &batches[0];
    
    // Native UInt64 — the H3F identity field is the raw 64-bit index, exactly as
    // h3f_arrow_schema declares it. (This asserted Utf8 for a long time on the
    // strength of a comment about a hex conversion the provider does not do; the
    // file is gated behind `integration-tests`, so CI never caught it.)
    assert_col_type(&batch, "h3_cell_id", DataType::UInt64);
    assert_col_type(&batch, "region", DataType::Utf8);
    assert_col_type(&batch, "tier", DataType::Utf8);
    assert_col_type(&batch, "load", DataType::Float32);
    assert_col_type(&batch, "_epoch", DataType::UInt32);
    assert_col_type(&batch, "_epoch_start", ts_type());
    
    // Verify count (100 cells)
    let batches = query_arrow("SELECT count(*) as count FROM test_h3f WHERE _epoch = 5").await;
    let count = batches[0].column(0).as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(count, 100);
    
    println!("  ✓ H3F counts and column types correct");
}

#[tokio::test]
async fn test_mfb_standardization() {
    println!("\n══ MFB: test_mfb Standardization ══");

    let batches = query_arrow(
        "SELECT entity_id, device_type, os_version, throughput, _epoch, _epoch_end FROM test_mfb LIMIT 1"
    ).await;
    let batch = &batches[0];
    
    assert_col_type(&batch, "entity_id", DataType::UInt32);
    assert_col_type(&batch, "device_type", DataType::Utf8);
    assert_col_type(&batch, "os_version", DataType::Utf8);
    assert_col_type(&batch, "throughput", DataType::Float32);
    assert_col_type(&batch, "_epoch", DataType::UInt32);
    assert_col_type(&batch, "_epoch_end", ts_type());
    
    // Verify count (50 entities)
    let batches = query_arrow("SELECT count(*) as count FROM test_mfb WHERE _epoch = 59").await;
    let count = batches[0].column(0).as_any().downcast_ref::<arrow::array::Int64Array>().unwrap().value(0);
    assert_eq!(count, 50);
    
    println!("  ✓ MFB counts and column types correct");
}

#[tokio::test]
async fn test_temporal_query_consistency() {
    println!("\n══ Temporal Query Consistency ══");
    
    // Query a specific time window across all formats
    for table in ["test_gfb", "test_h3f", "test_mfb"] {
        println!("querying {}", table);
        let batches_no_filter = query_arrow(&format!("SELECT _epoch FROM {} LIMIT 500", table)).await;
        let mut uniq = std::collections::HashSet::new();
        for b in &batches_no_filter {
            let epochs = b.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap();
            for i in 0..epochs.len() {
                uniq.insert(epochs.value(i));
            }
        }
        let mut uniq_vec: Vec<u32> = uniq.into_iter().collect();
        uniq_vec.sort();
        println!("distinct epochs in {}: {:?}", table, uniq_vec);
        
        let batches = query_arrow(&format!(
            "SELECT _epoch, _epoch_start, _epoch_end FROM {} WHERE _epoch = 10", table
        )).await;
        
        assert!(!batches.is_empty(), "No matches found for _epoch = 10 in {}", table);
        
        // Find the first non-empty batch to assert the values
        let batch = batches.iter().find(|b| b.num_rows() > 0).expect("All batches empty");
        
        let epoch = batch.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0);
        let start = batch.column(1).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap().value(0);
        let end = batch.column(2).as_any().downcast_ref::<arrow::array::TimestampSecondArray>().unwrap().value(0);
        
        assert_eq!(epoch, 10);
        // Start: START_TS (1711152000) + 10 * 60 = 1711152600
        assert_eq!(start, 1711152000 + 10 * 60);
        assert_eq!(end, 1711152000 + 11 * 60);
        
        println!("  ✓ {} — window [{}, {}] consistent", table, start, end);
    }
}
