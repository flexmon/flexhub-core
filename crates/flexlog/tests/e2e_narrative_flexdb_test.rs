#![cfg(feature = "integration-tests")]
use apache_avro::types::{Record, Value};
use apache_avro::Schema;
use flexlog::rca::daemon::parse_gemini_narrative;
use flexlog::rca::incident_publish::AVAIL_SCHEMA;

#[test]
fn test_e2e_narrative_schema_and_flexdb_compatibility() {
    // 1. Simulate a truncated Gemini response (often seen in regional RCA agents)
    let raw_response = r#"{
  "canonical_fault": "System scheduler starved",
  "slack_narrative": "Incident: Network Degradation on leaf-sw-04\n\n*Root Cause"#;

    // 2. Parse the narrative using the robust extraction logic
    let (fault, narrative, severity, _osi) = parse_gemini_narrative(raw_response, "Unknown Fault");
    assert_eq!(fault, "System scheduler starved");
    assert_eq!(narrative, "Incident: Network Degradation on leaf-sw-04\n\n*Root Cause");
    assert_eq!(severity, 4);

    // 3. Verify the IncidentVector schema ensures rca_narrative can be correctly ingested downstream (FlexDB/FlexStream)
    // The schema MUST support ["null", "string"] for rca_narrative as required by the dashboard SQL.
    let schema = Schema::parse_str(AVAIL_SCHEMA).expect("Failed to parse AVAIL_SCHEMA");
    
    let mut record = Record::new(&schema).expect("Failed to create record");
    record.put("correlation_id", "test-123");
    // This is the critical test: it must accept a union of String (index 1 in ["null", "string"])
    record.put("rca_narrative", Value::Union(1, Box::new(Value::String(narrative.clone()))));
    record.put("spark_message", Value::Union(1, Box::new(Value::String(fault.clone()))));
    record.put("zone_id", "CN-1");
    record.put("epoch", 123456789i64);
    
    if let Schema::Record(record_schema) = schema {
        let narrative_field = record_schema.fields.iter().find(|f| f.name == "rca_narrative").expect("Missing rca_narrative field");
        match &narrative_field.schema {
            Schema::Union(union_schema) => {
                let variants = union_schema.variants();
                assert_eq!(variants.len(), 2, "rca_narrative should be a Union of 2 types (null, string)");
                assert!(matches!(variants[0], Schema::Null), "First variant must be Null");
                assert!(matches!(variants[1], Schema::String), "Second variant must be String");
            },
            _ => panic!("rca_narrative schema is not a Union!"),
        }
    } else {
        panic!("AVAIL_SCHEMA is not a Record schema");
    }
}
