//! Tests the coercion of Avro double/float64 to Arrow Float32Array 
//! to ensure GFB geometries are safely zero-copied without panics.

use apache_avro::types::Record;
use apache_avro::Schema as AvroSchema;
use arrow::datatypes::DataType;

use flexstream::config::pipeline::FieldMapping;
use flexstream::engine::stages::avro_decode::coerce_column;
use flexstream::transform::avro_decoder::{avro_to_arrow_schema, decode_batch};

#[tokio::test]
async fn test_avro_double_to_float32_coercion() {
    let json_schema = r#"{
        "type": "record",
        "name": "ndr_event",
        "fields": [
            {"name": "macaddress", "type": "string"},
            {"name": "latitude", "type": "double"},
            {"name": "longitude", "type": "double"}
        ]
    }"#;
    let avro_schema = AvroSchema::parse_str(json_schema).unwrap();
    let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

    let mut record = Record::new(&avro_schema).unwrap();
    record.put("macaddress", "00:11:22:33:44:55");
    record.put("latitude", 33.1234f64);
    record.put("longitude", -117.1234f64);
    
    let avro_bytes = apache_avro::to_avro_datum(&avro_schema, record).unwrap();
    let mut payload = vec![0u8; 5];
    payload.extend(avro_bytes);

    let raw_batch = decode_batch(&[&payload], &std::collections::HashMap::new(), &avro_schema, &arrow_schema).unwrap();

    let raw_lat_type = raw_batch.schema().field_with_name("latitude").unwrap().data_type().clone();
    assert_eq!(raw_lat_type, DataType::Float64, "Raw Avro Double should decode to Arrow Float64");

    let raw_lat_col = raw_batch.column(raw_batch.schema().index_of("latitude").unwrap());
    let _raw_lon_col = raw_batch.column(raw_batch.schema().index_of("longitude").unwrap());

    let lat_mapping = FieldMapping { source: "latitude".into(), output: "latitude".into(), field_type: "float32".into(), allow_downcast: true, divisor: None, union_divisor: None, transform: None, unit: None };
    let _lon_mapping = FieldMapping { source: "longitude".into(), output: "longitude".into(), field_type: "float32".into(), allow_downcast: true, divisor: None, union_divisor: None, transform: None, unit: None };

    let lat_res = coerce_column(raw_batch.schema().field_with_name("latitude").unwrap(), raw_lat_col, &lat_mapping).unwrap();
    assert_eq!(*lat_res.0.data_type(), DataType::Float32, "Downcast to Float32 must succeed");
}
