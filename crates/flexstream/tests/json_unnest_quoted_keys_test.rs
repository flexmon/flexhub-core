//! A flattening chain: a multi-argument CONCAT joins two JSON string columns
//! (`resources` and `operation`) into one document, then one `json_unnest` flattens
//! both, addressing dotted object keys with bracket-quoted paths.

use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use flexstream::config::pipeline::{DeriveConfig, JsonColumnSpec};
use flexstream::engine::stage::{Stage, StageBatch, StageContext};
use flexstream::engine::stages::derive::DeriveStage;
use flexstream::engine::stages::json_unnest::JsonUnnestStage;
use flexstream::metrics::prometheus::FlexStreamMetrics;
use flexstream::transform::json_flattener::JsonExtractPlan;

fn test_ctx() -> StageContext {
    StageContext {
        metrics: Arc::new(FlexStreamMetrics::new("test")),
        avro_schema: None,
        arrow_schema: None,
        lag_states: vec![],
        lookup_tables: std::collections::HashMap::new(),
        partition: 0,
        merge_collector: None,
        loopback_map: Arc::new(std::collections::HashMap::new()),
        bq_window_collector: None,
    }
}

fn spec(path: &str, output: &str) -> JsonColumnSpec {
    JsonColumnSpec { path: path.into(), output: output.into(), field_type: "string".into() }
}

#[tokio::test]
async fn concat_then_flatten_dotted_resource_keys_and_operation() {
    let resources = r#"{"access_network.name":"Net_A","pipe_info.fl_pipe_id":"50568","beam_cfg.dl-polarization":"RHCP","node_cfg.ip.mgt.address":"10.0.0.1"}"#;
    let operation = r#"{"available":"true","source_resource":"carrier_group","timestamp":"1792539391083","type":"CREATE"}"#;

    let schema = Arc::new(Schema::new(vec![
        Field::new("bsid", DataType::Utf8, true),
        Field::new("resources", DataType::Utf8, true),
        Field::new("operation", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("aabbccddeeff")])),
            Arc::new(StringArray::from(vec![Some(resources)])),
            Arc::new(StringArray::from(vec![Some(operation)])),
        ],
    )
    .unwrap();
    let ctx = test_ctx();

    let derive = DeriveStage {
        target_table: None,
        columns: vec![DeriveConfig {
            output: "payload".into(),
            expr: r#"CONCAT('{"r":', resources, ',"o":', operation, '}')"#.into(),
        }],
    };
    let out = derive.process(StageBatch::new(batch, 0), &ctx).await.unwrap();
    assert_eq!(out.len(), 1);

    let plan = JsonExtractPlan::compile(
        "main",
        "payload",
        "$",
        &[
            spec(r#"$.r["access_network.name"]"#, "access_network_name"),
            spec(r#"$.r["pipe_info.fl_pipe_id"]"#, "pipe_info_fl_pipe_id"),
            spec(r#"$.r["beam_cfg.dl-polarization"]"#, "beam_cfg_dl_polarization"),
            spec(r#"$.r["node_cfg.ip.mgt.address"]"#, "node_cfg_ip_mgt_address"),
            spec(r#"$.r["not.present"]"#, "not_present"),
            spec("$.o.type", "op_type"),
            spec("$.o.timestamp", "op_timestamp"),
            spec("$.o.available", "op_available"),
        ],
    );
    let unnest = JsonUnnestStage { plans: vec![("main".into(), plan, None, vec![])] };
    let flat = unnest.process(out.into_iter().next().unwrap(), &ctx).await.unwrap();
    assert_eq!(flat.len(), 1, "one row-per-message table");
    let b = &flat[0].batch;
    assert_eq!(b.num_rows(), 1);
    let col = |n: &str| b.column_by_name(n).unwrap_or_else(|| panic!("missing {n}")).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(col("access_network_name").value(0), "Net_A");
    assert_eq!(col("pipe_info_fl_pipe_id").value(0), "50568");
    assert_eq!(col("beam_cfg_dl_polarization").value(0), "RHCP");
    assert_eq!(col("node_cfg_ip_mgt_address").value(0), "10.0.0.1");
    assert!(col("not_present").is_null(0));
    assert_eq!(col("op_type").value(0), "CREATE");
    assert_eq!(col("op_timestamp").value(0), "1792539391083");
    assert_eq!(col("op_available").value(0), "true");
    // bsid is not consumed by the unnest, so it is broadcast to the sub-table
    assert_eq!(col("bsid").value(0), "aabbccddeeff");
}
