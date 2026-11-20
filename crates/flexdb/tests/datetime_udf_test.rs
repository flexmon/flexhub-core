//! Tests for the datetime UDFs (src/udfs/datetime.rs).
//!
//! Verifies registering the NOW() UDF into a DataFusion SessionContext works
//! and that `SELECT now()` returns a current UTC nanosecond timestamp.
//!
//! Run: cargo test --test datetime_udf_test

use arrow::array::{Array, TimestampNanosecondArray};
use arrow::datatypes::{DataType, TimeUnit};
use datafusion::prelude::SessionContext;

use flexdb::udfs::register_datetime_udfs;

#[tokio::test]
async fn now_udf_registers_and_returns_recent_timestamp() {
    let ctx = SessionContext::new();
    register_datetime_udfs(&ctx);

    let df = ctx.sql("SELECT now() AS t").await.expect("plan SELECT now()");
    let batches = df.collect().await.expect("collect");

    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1, "now() returns a single row");

    let col = batches[0].column(0);
    assert!(
        matches!(col.data_type(), DataType::Timestamp(TimeUnit::Nanosecond, _)),
        "now() must be a nanosecond timestamp, got {:?}", col.data_type()
    );

    let ts = col.as_any().downcast_ref::<TimestampNanosecondArray>()
        .expect("TimestampNanosecond array");
    assert!(!ts.is_null(0), "now() must not be null");
    // After 2023-01-01 in epoch nanoseconds — proves it's a real current time.
    assert!(ts.value(0) > 1_672_531_200_000_000_000, "now() should be a recent timestamp: {}", ts.value(0));
}

#[tokio::test]
async fn now_udf_is_usable_in_expressions() {
    let ctx = SessionContext::new();
    register_datetime_udfs(&ctx);

    // now() should compose in a boolean expression without error.
    let df = ctx
        .sql("SELECT now() > to_timestamp(1) AS in_future")
        .await
        .expect("plan expression with now()");
    let batches = df.collect().await.expect("collect");
    let col = batches[0].column(0);
    let b = col.as_any().downcast_ref::<arrow::array::BooleanArray>().expect("bool array");
    assert!(b.value(0), "now() must be after the epoch");
}
