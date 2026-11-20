//! Tests Int32→Utf8 and Int64→Utf8 coercion in avro_decode, including nullable unions.

use apache_avro::types::{Record, Value as AvroValue};
use apache_avro::Schema as AvroSchema;
use arrow::array::{Array, StringArray};
use arrow::datatypes::DataType;

use flexstream::config::pipeline::FieldMapping;
use flexstream::engine::stages::avro_decode::coerce_column;
use flexstream::transform::avro_decoder::{avro_to_arrow_schema, decode_batch};

fn mapping(source: &str, output: &str, field_type: &str) -> FieldMapping {
    FieldMapping {
        source: source.into(),
        output: output.into(),
        field_type: field_type.into(),
        allow_downcast: false,
        divisor: None,
        union_divisor: None,
        transform: None,
        unit: None,
    }
}

#[tokio::test]
async fn test_int32_to_string_coercion() {
    let json_schema = r#"{
        "type": "record",
        "name": "test_record",
        "fields": [
            {"name": "port", "type": "int"}
        ]
    }"#;
    let avro_schema = AvroSchema::parse_str(json_schema).unwrap();
    let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

    let mut r1 = Record::new(&avro_schema).unwrap();
    r1.put("port", 8080i32);
    let mut r2 = Record::new(&avro_schema).unwrap();
    r2.put("port", 443i32);
    let mut r3 = Record::new(&avro_schema).unwrap();
    r3.put("port", 0i32);

    let b1 = apache_avro::to_avro_datum(&avro_schema, r1).unwrap();
    let b2 = apache_avro::to_avro_datum(&avro_schema, r2).unwrap();
    let b3 = apache_avro::to_avro_datum(&avro_schema, r3).unwrap();
    let payloads: Vec<Vec<u8>> = [b1, b2, b3].iter()
        .map(|b| { let mut p = vec![0u8; 5]; p.extend(b); p })
        .collect();
    let refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();

    let batch = decode_batch(&refs, &std::collections::HashMap::new(), &avro_schema, &arrow_schema).unwrap();
    assert_eq!(*batch.schema().field_with_name("port").unwrap().data_type(), DataType::Int32);

    let col = batch.column(batch.schema().index_of("port").unwrap());
    let m = mapping("port", "destination_port", "string");
    let (field, arr) = coerce_column(batch.schema().field_with_name("port").unwrap(), col, &m).unwrap();

    assert_eq!(field.name(), "destination_port");
    assert_eq!(*field.data_type(), DataType::Utf8);
    let str_arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(str_arr.value(0), "8080");
    assert_eq!(str_arr.value(1), "443");
    assert_eq!(str_arr.value(2), "0");
}

#[tokio::test]
async fn test_int64_to_string_coercion() {
    let json_schema = r#"{
        "type": "record",
        "name": "test_record",
        "fields": [
            {"name": "seq", "type": "long"}
        ]
    }"#;
    let avro_schema = AvroSchema::parse_str(json_schema).unwrap();
    let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

    let mut r1 = Record::new(&avro_schema).unwrap();
    r1.put("seq", 9999999999i64);
    let mut r2 = Record::new(&avro_schema).unwrap();
    r2.put("seq", -42i64);

    let b1 = apache_avro::to_avro_datum(&avro_schema, r1).unwrap();
    let b2 = apache_avro::to_avro_datum(&avro_schema, r2).unwrap();
    let payloads: Vec<Vec<u8>> = [b1, b2].iter()
        .map(|b| { let mut p = vec![0u8; 5]; p.extend(b); p })
        .collect();
    let refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();

    let batch = decode_batch(&refs, &std::collections::HashMap::new(), &avro_schema, &arrow_schema).unwrap();
    let col = batch.column(batch.schema().index_of("seq").unwrap());
    let m = mapping("seq", "sequence_number", "string");
    let (field, arr) = coerce_column(batch.schema().field_with_name("seq").unwrap(), col, &m).unwrap();

    assert_eq!(*field.data_type(), DataType::Utf8);
    let str_arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(str_arr.value(0), "9999999999");
    assert_eq!(str_arr.value(1), "-42");
}

#[tokio::test]
async fn test_nullable_long_to_string_coercion() {
    let json_schema = r#"{
        "type": "record",
        "name": "test_record",
        "fields": [
            {"name": "service_id", "type": ["null", "long"]}
        ]
    }"#;
    let avro_schema = AvroSchema::parse_str(json_schema).unwrap();
    let arrow_schema = avro_to_arrow_schema(&avro_schema).unwrap();

    let mut r1 = Record::new(&avro_schema).unwrap();
    r1.put("service_id", AvroValue::Union(1, Box::new(AvroValue::Long(12345))));
    let mut r2 = Record::new(&avro_schema).unwrap();
    r2.put("service_id", AvroValue::Union(0, Box::new(AvroValue::Null)));
    let mut r3 = Record::new(&avro_schema).unwrap();
    r3.put("service_id", AvroValue::Union(1, Box::new(AvroValue::Long(67890))));

    let b1 = apache_avro::to_avro_datum(&avro_schema, r1).unwrap();
    let b2 = apache_avro::to_avro_datum(&avro_schema, r2).unwrap();
    let b3 = apache_avro::to_avro_datum(&avro_schema, r3).unwrap();
    let payloads: Vec<Vec<u8>> = [b1, b2, b3].iter()
        .map(|b| { let mut p = vec![0u8; 5]; p.extend(b); p })
        .collect();
    let refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();

    let batch = decode_batch(&refs, &std::collections::HashMap::new(), &avro_schema, &arrow_schema).unwrap();
    assert_eq!(*batch.schema().field_with_name("service_id").unwrap().data_type(), DataType::Int64);

    let col = batch.column(batch.schema().index_of("service_id").unwrap());
    let m = mapping("service_id", "service_id", "string");
    let (field, arr) = coerce_column(batch.schema().field_with_name("service_id").unwrap(), col, &m).unwrap();

    assert_eq!(*field.data_type(), DataType::Utf8);
    let str_arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(str_arr.value(0), "12345");
    assert!(str_arr.is_null(1), "null union variant must stay null");
    assert_eq!(str_arr.value(2), "67890");
}
