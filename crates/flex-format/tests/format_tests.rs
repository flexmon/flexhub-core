//! Comprehensive unit tests for the flex-format crate.
//!
//! Tests construct minimal valid binary payloads for each format (MFB v1/v2,
//! GFB v1/v2, H3F, FlexStream MFB v2) and verify that the decoders produce
//! correct Arrow RecordBatches with the expected schemas, row counts, and values.

use std::io::Write;
use arrow::array::*;
use arrow::datatypes::{DataType, Field, Schema};
use byteorder::{LittleEndian, WriteBytesExt};
use flate2::write::GzEncoder;
use std::sync::Arc;

use flex_format::common::{self, FlexType, ColumnData, ColumnDef};
use flex_format::gfb;
use flex_format::h3flex;
use flex_format::mfb;
use flex_format::encode::encode_record_batch;

// ═══════════════════════════════════════════════════════════
//  common.rs tests
// ═══════════════════════════════════════════════════════════

mod common_tests {
    use super::*;

    #[test]
    fn flex_type_from_u8_valid_codes() {
        assert_eq!(FlexType::from_u8(1), Some(FlexType::Float32));
        assert_eq!(FlexType::from_u8(2), Some(FlexType::Float64));
        assert_eq!(FlexType::from_u8(3), Some(FlexType::Int32));
        assert_eq!(FlexType::from_u8(4), Some(FlexType::Uint32));
        assert_eq!(FlexType::from_u8(5), Some(FlexType::Boolean));
        assert_eq!(FlexType::from_u8(6), Some(FlexType::Enum16));
        assert_eq!(FlexType::from_u8(7), Some(FlexType::Uint8));
        assert_eq!(FlexType::from_u8(8), Some(FlexType::Int8));
        assert_eq!(FlexType::from_u8(9), Some(FlexType::Uint16));
        assert_eq!(FlexType::from_u8(10), Some(FlexType::Int16));
        assert_eq!(FlexType::from_u8(15), Some(FlexType::DictListFloat16));
    }

    #[test]
    fn flex_type_from_u8_invalid_codes() {
        assert_eq!(FlexType::from_u8(0), None);
        assert_eq!(FlexType::from_u8(255), None);
    }

    #[test]
    fn flex_type_byte_sizes() {
        assert_eq!(FlexType::Float32.byte_size(), 4);
        assert_eq!(FlexType::Float64.byte_size(), 8);
        assert_eq!(FlexType::Int32.byte_size(), 4);
        assert_eq!(FlexType::Uint32.byte_size(), 4);
        assert_eq!(FlexType::Boolean.byte_size(), 1);
        assert_eq!(FlexType::Enum16.byte_size(), 2);
        assert_eq!(FlexType::Uint8.byte_size(), 1);
        assert_eq!(FlexType::Int8.byte_size(), 1);
        assert_eq!(FlexType::Uint16.byte_size(), 2);
        assert_eq!(FlexType::Int16.byte_size(), 2);
    }

    #[test]
    fn flex_type_is_enum() {
        assert!(FlexType::Enum16.is_enum());
        assert!(!FlexType::Float32.is_enum());
        assert!(!FlexType::Uint32.is_enum());
        assert!(!FlexType::Int32.is_enum());
    }

    #[test]
    fn column_data_len() {
        assert_eq!(ColumnData::Float32(vec![1.0, 2.0, 3.0]).len(), 3);
        assert_eq!(ColumnData::Float64(vec![1.0]).len(), 1);
        assert_eq!(ColumnData::Int32(vec![]).len(), 0);
        assert_eq!(ColumnData::Uint32(vec![10, 20]).len(), 2);
        assert_eq!(ColumnData::Uint8(vec![1, 2, 3, 4]).len(), 4);
        assert_eq!(ColumnData::Uint16(vec![100]).len(), 1);
    }

    #[test]
    fn column_data_to_arrow_float32() {
        let data = ColumnData::Float32(vec![1.5, 2.5, 3.5]);
        let arr = common::column_data_to_arrow(&data);
        let f32_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(f32_arr.len(), 3);
        assert!((f32_arr.value(0) - 1.5).abs() < f64::EPSILON as f32);
        assert!((f32_arr.value(1) - 2.5).abs() < f64::EPSILON as f32);
        assert!((f32_arr.value(2) - 3.5).abs() < f64::EPSILON as f32);
    }

    #[test]
    fn column_data_to_arrow_int32() {
        let data = ColumnData::Int32(vec![-100, 0, 100]);
        let arr = common::column_data_to_arrow(&data);
        let i32_arr = arr.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(i32_arr.len(), 3);
        assert_eq!(i32_arr.value(0), -100);
        assert_eq!(i32_arr.value(1), 0);
        assert_eq!(i32_arr.value(2), 100);
    }

    #[test]
    fn column_data_to_arrow_uint8() {
        let data = ColumnData::Uint8(vec![0, 127, 255]);
        let arr = common::column_data_to_arrow(&data);
        let u8_arr = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
        assert_eq!(u8_arr.len(), 3);
        assert_eq!(u8_arr.value(0), 0);
        assert_eq!(u8_arr.value(2), 255);
    }

    #[test]
    fn arrow_data_type_mapping() {
        assert_eq!(common::arrow_data_type(FlexType::Float32), DataType::Float32);
        assert_eq!(common::arrow_data_type(FlexType::Float64), DataType::Float64);
        assert_eq!(common::arrow_data_type(FlexType::Int32), DataType::Int32);
        assert_eq!(common::arrow_data_type(FlexType::Uint32), DataType::UInt32);
        assert_eq!(common::arrow_data_type(FlexType::Boolean), DataType::Boolean);
        assert_eq!(common::arrow_data_type(FlexType::Enum16), DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)));
        assert_eq!(common::arrow_data_type(FlexType::Uint8), DataType::UInt8);
        assert_eq!(common::arrow_data_type(FlexType::Int8), DataType::Int8);
        assert_eq!(common::arrow_data_type(FlexType::Uint16), DataType::UInt16);
        assert_eq!(common::arrow_data_type(FlexType::Int16), DataType::Int16);
    }

    #[test]
    fn read_column_data_float32() {
        let mut buf = Vec::new();
        buf.write_f32::<LittleEndian>(1.0).unwrap();
        buf.write_f32::<LittleEndian>(2.0).unwrap();
        buf.write_f32::<LittleEndian>(3.0).unwrap();
        let mut cursor = std::io::Cursor::new(buf.as_slice());
        let result = common::read_column_data(&mut cursor, FlexType::Float32, 3).unwrap();
        match result {
            ColumnData::Float32(v) => {
                assert_eq!(v.len(), 3);
                assert!((v[0] - 1.0).abs() < f32::EPSILON);
                assert!((v[1] - 2.0).abs() < f32::EPSILON);
                assert!((v[2] - 3.0).abs() < f32::EPSILON);
            }
            _ => panic!("Expected Float32"),
        }
    }

    #[test]
    fn read_column_data_uint8() {
        let buf = vec![10u8, 20, 30, 40];
        let mut cursor = std::io::Cursor::new(buf.as_slice());
        let result = common::read_column_data(&mut cursor, FlexType::Uint8, 4).unwrap();
        match result {
            ColumnData::Uint8(v) => {
                assert_eq!(v, vec![10, 20, 30, 40]);
            }
            _ => panic!("Expected Uint8"),
        }
    }

    #[test]
    fn read_column_data_enum16() {
        let mut buf = Vec::new();
        buf.write_u16::<LittleEndian>(0).unwrap(); // SHD2 empty dict header
        buf.write_u16::<LittleEndian>(0).unwrap();
        buf.write_u16::<LittleEndian>(1).unwrap();
        buf.write_u16::<LittleEndian>(2).unwrap();
        let mut cursor = std::io::Cursor::new(buf.as_slice());
        let result = common::read_column_data(&mut cursor, FlexType::Enum16, 3).unwrap();
        match result {
            ColumnData::Uint16(v) => {
                assert_eq!(v, vec![0, 1, 2]);
            }
            _ => panic!("Expected Uint16"),
        }
    }

    #[test]
    fn prebuild_static_array_enum_resolves_dictionary() {
        let col_def = ColumnDef {
            name: "status".into(),
            flex_type: FlexType::Enum16,
            temporal: false,
        };
        let col_data = ColumnData::Uint16(vec![0, 1, 2, 1]);
        let dictionary = vec!["active".into(), "idle".into(), "error".into()];

        let arr = common::prebuild_static_array(&col_def, &col_data, &dictionary);
        let dict_arr = arr.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt16Type>>().unwrap();
        let str_arr = dict_arr.values().as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(dict_arr.len(), 4);
        assert_eq!(str_arr.value(dict_arr.key(0).unwrap() as usize), "active");
        assert_eq!(str_arr.value(dict_arr.key(1).unwrap() as usize), "idle");
        assert_eq!(str_arr.value(dict_arr.key(2).unwrap() as usize), "error");
        assert_eq!(str_arr.value(dict_arr.key(3).unwrap() as usize), "idle");
    }

    #[test]
    fn prebuild_static_array_numeric_passthrough() {
        let col_def = ColumnDef {
            name: "value".into(),
            flex_type: FlexType::Float32,
            temporal: false,
        };
        let col_data = ColumnData::Float32(vec![1.0, 2.0]);
        let arr = common::prebuild_static_array(&col_def, &col_data, &[]);
        let f32_arr = arr.as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(f32_arr.len(), 2);
        assert!((f32_arr.value(0) - 1.0).abs() < f32::EPSILON);
    }

    #[test]
    fn read_column_data_overflow_fails() {
        // Buffer too short for requested count
        let buf = vec![0u8; 4]; // only 1 float32
        let mut cursor = std::io::Cursor::new(buf.as_slice());
        let result = common::read_column_data(&mut cursor, FlexType::Float32, 10);
        assert!(result.is_err());
    }
}

/// Build a minimal MFB v2 (SHD2) file using the encoder.
fn build_test_mfb_v2() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("count", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]));

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            Arc::new(StringArray::from(vec!["alpha", "beta", "alpha", "beta"])),
        ],
    ).unwrap();

    flex_format::encode_shard_v3::encode_shard_v3(&batch, 1, 4).unwrap().to_vec()
}

fn build_test_gfb_v2() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("longitude", DataType::Float32, false),
        Field::new("latitude", DataType::Float32, false),
        Field::new("altitude", DataType::Float32, false),
        Field::new("macaddress", DataType::Utf8, false),
        Field::new("signal", DataType::Int32, false),
    ]));

    let lon = Float32Array::from(vec![-122.4194, -122.4195, -122.4196, -122.4197]);
    let lat = Float32Array::from(vec![37.7749, 37.7750, 37.7751, 37.7752]);
    let alt = Float32Array::from(vec![10.0, 20.0, 30.0, 40.0]);
    let mac = StringArray::from(vec!["AA:BB", "CC:DD", "EE:FF", "GG:HH"]);
    let sig = Int32Array::from(vec![-50, -60, -70, -80]);

    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(lon), Arc::new(lat), Arc::new(alt), Arc::new(mac), Arc::new(sig)
    ]).unwrap();

    encode_record_batch(&batch, None).expect("GFB encode failed").to_vec()
}



/// Build a minimal H3F SHD2 file using the encoder.
fn build_test_h3f() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("h3_cell_id", DataType::UInt64, false),
        Field::new("count", DataType::UInt32, false),
    ]));

    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from(vec![0x8528342bfffffffu64, 0x8528340ffffffffu64])),
            Arc::new(UInt32Array::from(vec![42, 99])),
        ],
    ).unwrap();

    flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2).unwrap().to_vec()
}

// ═══════════════════════════════════════════════════════════
//  MFB v2 tests
// ═══════════════════════════════════════════════════════════

mod mfb_v2_tests {
    use super::*;

    #[test]
    fn decode_mfb_v2_header() {
        let buf = build_test_mfb_v2();
        let names = vec!["count".to_string(), "label".to_string()];
        let data = mfb::read_mfb_base_with_names(&buf, Some(&names)).unwrap();

        assert_eq!(data.header.version, 3);
        assert_eq!(data.header.entity_count, 4); // row_count in SHD3
        assert_eq!(data.header.col_count, 2); 
    }

    #[test]
    fn decode_mfb_v2_columns() {
        let buf = build_test_mfb_v2();
        let names = vec!["count".to_string(), "label".to_string()];
        let data = mfb::read_mfb_base_with_names(&buf, Some(&names)).unwrap();

        assert_eq!(data.schema.len(), 2);
        assert_eq!(data.schema[0].name, "count");
        assert_eq!(data.schema[1].name, "label");

        // SHD2 projection matches the whole file by default in read_mfb_base
        assert_eq!(data.prebuilt_static.len(), 2);
        assert_eq!(data.prebuilt_static[0].len(), 4);
        assert_eq!(data.prebuilt_static[1].len(), 4);
    }
}

// ═══════════════════════════════════════════════════════════
//  MFB utility tests
// ═══════════════════════════════════════════════════════════

mod mfb_util_tests {
    use super::*;

    #[test]
    fn gunzip_roundtrip() {
        let original = b"Hello, flex-format world! This is test data for gzip compression.";
        let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(original).unwrap();
        let compressed = encoder.finish().unwrap();

        let decompressed = common::gunzip(&compressed).unwrap();
        assert_eq!(decompressed, original);
    }

    #[test]
    fn read_temporal_shard_f32_values() {
        let mut buf = Vec::new();
        buf.write_f32::<LittleEndian>(1.0).unwrap();
        buf.write_f32::<LittleEndian>(2.0).unwrap();
        buf.write_f32::<LittleEndian>(3.0).unwrap();

        let values = mfb::read_temporal_shard_f32(&buf);
        assert_eq!(values.len(), 3);
        assert!((values[0] - 1.0).abs() < f32::EPSILON);
        assert!((values[1] - 2.0).abs() < f32::EPSILON);
        assert!((values[2] - 3.0).abs() < f32::EPSILON);
    }

    #[test]
    fn read_temporal_shard_f32_empty() {
        let values = mfb::read_temporal_shard_f32(&[]);
        assert!(values.is_empty());
    }

    #[test]
    fn mfb_v2_external_shard_data() {
        let buf = build_test_mfb_v2();
        let names = vec!["count".to_string(), "label".to_string()];
        let mut data = mfb::read_mfb_base_with_names(&buf, Some(&names)).unwrap();

        data.schema.push(ColumnDef {
            name: "revenue".to_string(),
            flex_type: FlexType::Float32,
            temporal: true,
        });

        let mut temp_map: std::collections::HashMap<u32, std::sync::Arc<dyn arrow::array::Array>> = std::collections::HashMap::new();
        temp_map.insert(flex_format::common::fnv1a_hash("revenue"), std::sync::Arc::new(arrow::array::Float32Array::from(vec![100.0f32, 200.0, 300.0, 400.0])));
        let batch = mfb::mfb_to_record_batch(&data, 0, 0, Some(&temp_map), 1700000000, 60, None, None).unwrap();

        let revenue_col = batch.column_by_name("revenue").unwrap();
        let revenue_arr = revenue_col.as_any().downcast_ref::<Float32Array>().unwrap();
        assert!((revenue_arr.value(0) - 100.0).abs() < f32::EPSILON);
    }

    #[test]
    fn invalid_magic_fails() {
        let buf = b"BADM\x01\x00\x00\x00\x00\x00\x00\x00";
        let result = mfb::read_mfb_base(buf);
        assert!(result.is_err());
    }

    #[test]
    fn too_short_fails() {
        let result = mfb::read_mfb_base(&[0, 1, 2]);
        assert!(result.is_err());
    }
}

// ═══════════════════════════════════════════════════════════
//  GFB v2 tests
// ═══════════════════════════════════════════════════════════

mod gfb_v2_tests {
    use super::*;

    #[test]
    fn decode_gfb_v2_header() {
        let buf = build_test_gfb_v2();
        let names = vec![
            "longitude".to_string(), "latitude".to_string(), "altitude".to_string(),
            "macaddress".to_string(), "signal".to_string()
        ];
        let data = gfb::read_gfb_base_with_names(&buf, Some(&names)).unwrap();

        assert_eq!(data.header.feature_count, 4);
        assert!(data.header.has_altitude);
        assert_eq!(data.header.floats_per_pos, 3);
    }

    #[test]
    fn decode_gfb_v2_positions() {
        let buf = build_test_gfb_v2();
        let names = vec![
            "longitude".to_string(), "latitude".to_string(), "altitude".to_string(),
            "macaddress".to_string(), "signal".to_string()
        ];
        let data = gfb::read_gfb_base_with_names(&buf, Some(&names)).unwrap();

        assert!(data.static_positions.is_some());
        let pos = data.static_positions.as_ref().unwrap();
        assert_eq!(pos.len(), 4 * 3);
        assert!((pos[0] - (-122.4194)).abs() < 0.0001);
        assert!((pos[1] - 37.7749).abs() < 0.0001);
        assert!((pos[2] - 10.0).abs() < 0.0001);
    }

    #[test]
    fn decode_gfb_v2_columns() {
        let buf = build_test_gfb_v2();
        let names = vec![
            "longitude".to_string(), "latitude".to_string(), "altitude".to_string(),
            "macaddress".to_string(), "signal".to_string()
        ];
        let data = gfb::read_gfb_base_with_names(&buf, Some(&names)).unwrap();

        assert_eq!(data.schema.len(), 2); // macaddress, signal
        assert_eq!(data.schema[0].name, "macaddress");
        assert_eq!(data.schema[1].name, "signal");

        assert_eq!(data.prebuilt_static.len(), 2);
    }
}

mod h3f_tests {
    use super::*;

    #[test]
    fn decode_h3f_header() {
        let buf = build_test_h3f();
        let data = h3flex::read_h3f_base(&buf).unwrap();

        assert_eq!(data.header.version, 3); // SHD3 version
        assert_eq!(data.header.cell_count, 2);
        assert!(!data.is_row_level);
        assert_eq!(data.data_count, 2);
    }

    #[test]
    fn decode_h3f_static_column() {
        let buf = build_test_h3f();
        let data = h3flex::read_h3f_base(&buf).unwrap();

        assert_eq!(data.prebuilt_static.len(), 1);
        let array = &data.prebuilt_static[0];
        let uint_arr = array.as_any().downcast_ref::<UInt32Array>().unwrap();
        assert_eq!(uint_arr.value(0), 42);
        assert_eq!(uint_arr.value(1), 99);
    }

    #[test]
    fn h3f_arrow_schema_layout() {
        let buf = build_test_h3f();
        let data = h3flex::read_h3f_base(&buf).unwrap();
        let schema = h3flex::h3f_arrow_schema(&data);

        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        // Virtual columns are ALWAYS the last 3 fields (SHD3 extracts actual name "count")
        assert_eq!(
            field_names,
            vec!["h3_cell_id", "count", "_epoch", "_epoch_start", "_epoch_end"]
        );
        // Verify the last 3 are virtual
        let n = field_names.len();
        assert_eq!(field_names[n-3], "_epoch");
        assert_eq!(field_names[n-2], "_epoch_start");
        assert_eq!(field_names[n-1], "_epoch_end");
    }

    #[test]
    fn decode_rle_shard_basic() {
        let mut buf = Vec::new();
        buf.write_f32::<LittleEndian>(10.0).unwrap();
        buf.write_u16::<LittleEndian>(3).unwrap();
        buf.write_f32::<LittleEndian>(20.0).unwrap();
        buf.write_u16::<LittleEndian>(2).unwrap();

        let values = h3flex::decode_rle_shard(&buf, 5);
        assert_eq!(values.len(), 5);
        assert!((values[0] - 10.0).abs() < f32::EPSILON);
        assert!((values[4] - 20.0).abs() < f32::EPSILON);
    }
}

mod roundtrip_tests {
    use super::*;

    #[test]
    fn mfb_roundtrip_mixed_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("speed", DataType::Float32, false),
            Field::new("count", DataType::Int32, false),
            Field::new("total", DataType::UInt32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float32Array::from(vec![1.5, 2.5, 3.5])),
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(UInt32Array::from(vec![100, 200, 300])),
                Arc::new(StringArray::from(vec!["alpha", "beta", "alpha"])),
            ],
        ).unwrap();

        let encoded = encode_record_batch(&batch, None).expect("encode failed");
        let data = mfb::read_mfb_base(&encoded).expect("decode failed");

        assert_eq!(data.header.entity_count, 3);
        assert_eq!(data.schema.len(), 4);
    }

    #[test]
    fn test_decode_mfb_to_batch_shd2() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("val", DataType::Float64, false),
            Field::new("tag", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![1.1, 2.2])),
                Arc::new(StringArray::from(vec!["A", "B"])),
            ],
        ).unwrap();

        // encode_shard_v3 produces SHD3 uniformly for FlexDB decoding compatibility
        let encoded = flex_format::encode_shard_v3::encode_shard_v3(&batch, 0, 2).unwrap();
        
        let decoded_batch = flex_format::encode::decode_mfb_to_batch(&encoded).unwrap();
        
        assert_eq!(decoded_batch.num_rows(), 2);
        assert_eq!(decoded_batch.num_columns(), 2);
        
        let val_col = decoded_batch.column(0).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(val_col.value(0), 1.1);
        
        let tag_col = decoded_batch.column(1).as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>().unwrap();
        assert_eq!(tag_col.values().as_any().downcast_ref::<StringArray>().unwrap().value(tag_col.key(0).unwrap() as usize), "A");
    }
}

// ═══════════════════════════════════════════════════════════
//  Virtual column roundtrip tests — all formats
// ═══════════════════════════════════════════════════════════

mod virtual_column_tests {
    use super::*;
    

    /// Helper: verify that a RecordBatch has virtual epoch columns as the LAST 3,
    /// with correct values.
    fn assert_virtual_cols_last_3(
        batch: &RecordBatch,
        expected_epoch: u32,
        start_timestamp: u64,
        epoch_interval: u64,
        format_name: &str,
    ) {
        let schema = batch.schema();
        let n = schema.fields().len();
        assert!(n >= 3, "{}: schema has fewer than 3 fields", format_name);

        // Virtual columns MUST be the last 3
        assert_eq!(schema.field(n - 3).name(), "_epoch", "{}: _epoch not at position {}", format_name, n - 3);
        assert_eq!(schema.field(n - 2).name(), "_epoch_start", "{}: _epoch_start not at position {}", format_name, n - 2);
        assert_eq!(schema.field(n - 1).name(), "_epoch_end", "{}: _epoch_end not at position {}", format_name, n - 1);

        // Verify _epoch values
        let epoch_col = batch.column(n - 3);
        let epoch_arr = epoch_col.as_any().downcast_ref::<UInt32Array>()
            .expect(&format!("{}: _epoch should be UInt32Array", format_name));
        assert_eq!(epoch_arr.len(), batch.num_rows(), "{}: _epoch row count", format_name);
        for i in 0..epoch_arr.len() {
            assert_eq!(epoch_arr.value(i), expected_epoch, "{}: _epoch[{}]", format_name, i);
        }

        // Verify _epoch_start values
        let start_col = batch.column(n - 2);
        let ts_start = start_col.as_any().downcast_ref::<TimestampSecondArray>()
            .expect(&format!("{}: _epoch_start should be TimestampSecondArray", format_name));
        let expected_start = (start_timestamp + (expected_epoch as u64) * epoch_interval) as i64;
        for i in 0..ts_start.len() {
            assert_eq!(ts_start.value(i), expected_start, "{}: _epoch_start[{}]", format_name, i);
        }

        // Verify _epoch_end values
        let end_col = batch.column(n - 1);
        let ts_end = end_col.as_any().downcast_ref::<TimestampSecondArray>()
            .expect(&format!("{}: _epoch_end should be TimestampSecondArray", format_name));
        let expected_end = expected_start + epoch_interval as i64;
        for i in 0..ts_end.len() {
            assert_eq!(ts_end.value(i), expected_end, "{}: _epoch_end[{}]", format_name, i);
        }

        println!("✓ {}: virtual columns at positions [{}, {}, {}] with correct values (epoch={}, start={}, end={})",
            format_name, n-3, n-2, n-1, expected_epoch, expected_start, expected_end);
    }

    #[test]
    fn gfb_virtual_columns_roundtrip() {
        // Encode a GFB file (use 'label' not 'macaddress' to avoid entity key detection)
        let schema = Arc::new(Schema::new(vec![
            Field::new("longitude", DataType::Float32, false),
            Field::new("latitude", DataType::Float32, false),
            Field::new("altitude", DataType::Float32, false),
            Field::new("signal", DataType::Int32, false),
        ]));
        let batch_in = RecordBatch::try_new(schema, vec![
            Arc::new(Float32Array::from(vec![-122.0, -122.1, -122.2, -122.3])),
            Arc::new(Float32Array::from(vec![37.0, 37.1, 37.2, 37.3])),
            Arc::new(Float32Array::from(vec![10.0, 20.0, 30.0, 40.0])),
            Arc::new(Int32Array::from(vec![-50, -60, -70, -80])),
        ]).unwrap();
        let buf = encode_record_batch(&batch_in, None).expect("GFB encode");
        let names = vec![
            "longitude".to_string(), "latitude".to_string(), "altitude".to_string(),
            "signal".to_string(),
        ];
        let data = gfb::read_gfb_base_with_names(&buf, Some(&names)).unwrap();

        let start_ts: u64 = 1700000000;
        let interval: u64 = 60;

        // Build a RecordBatch at epoch 5
        let batch = gfb::gfb_to_record_batch(&data, 5, 0, gfb::GfbTemporalInput::None, start_ts, interval, None, None).unwrap();

        assert_eq!(batch.num_rows(), 4);
        assert_virtual_cols_last_3(&batch, 5, start_ts, interval, "GFB");

        // Also verify via gfb_to_record_batch with ColumnMap (empty map)
        let empty_map = flex_format::common::ColumnMap::new();
        let batch_map = gfb::gfb_to_record_batch(&data, 7, 0, gfb::GfbTemporalInput::ColumnMap { map: &empty_map }, start_ts, interval, None, None).unwrap();
        assert_virtual_cols_last_3(&batch_map, 7, start_ts, interval, "GFB-from-map");
    }

    #[test]
    fn h3f_virtual_columns_roundtrip() {
        // Encode an H3F file
        let buf = build_test_h3f();
        let data = h3flex::read_h3f_base(&buf).unwrap();

        let start_ts: u64 = 1700000000;
        let interval: u64 = 300;

        // Build a RecordBatch at epoch 10
        let batch = h3flex::h3f_to_record_batch(&data, 10, 0, None, start_ts, interval, None).unwrap();

        assert_eq!(batch.num_rows(), 2);
        assert_virtual_cols_last_3(&batch, 10, start_ts, interval, "H3F");

        // Verify column order: h3_cell_id, count, _epoch, _epoch_start, _epoch_end
        let schema_ref = batch.schema();
        let names: Vec<&str> = schema_ref.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names[0], "h3_cell_id");
        assert_eq!(names[1], "count");
        assert_eq!(names[names.len() - 3], "_epoch");
    }

    #[test]
    fn mfb_virtual_columns_roundtrip() {
        // Encode an MFB file
        let buf = build_test_mfb_v2();
        let names = vec!["count".to_string(), "label".to_string()];
        let data = mfb::read_mfb_base_with_names(&buf, Some(&names)).unwrap();

        let start_ts: u64 = 1700000000;
        let interval: u64 = 60;

        // Build a RecordBatch at epoch 0
        let batch = mfb::mfb_to_record_batch(&data, 0, 0, None, start_ts, interval, None, None).unwrap();

        assert_eq!(batch.num_rows(), 4);

        // MFB now uses the SAME types as GFB/H3F — fully unified
        assert_virtual_cols_last_3(&batch, 0, start_ts, interval, "MFB");
    }

    #[test]
    fn all_formats_virtual_cols_are_always_last_three() {
        // Cross-format invariant test: for each format, verify the last 3 fields
        // are always _epoch, _epoch_start, _epoch_end regardless of column count.

        // GFB with 5 data columns
        let gfb_buf = build_test_gfb_v2();
        let gfb_names = vec![
            "longitude".to_string(), "latitude".to_string(), "altitude".to_string(),
            "macaddress".to_string(), "signal".to_string()
        ];
        let gfb_data = gfb::read_gfb_base_with_names(&gfb_buf, Some(&gfb_names)).unwrap();
        let gfb_schema = gfb::gfb_arrow_schema(&gfb_data);
        let gn = gfb_schema.fields().len();
        assert_eq!(gfb_schema.field(gn - 3).name(), "_epoch");
        assert_eq!(gfb_schema.field(gn - 2).name(), "_epoch_start");
        assert_eq!(gfb_schema.field(gn - 1).name(), "_epoch_end");

        // H3F with 2 columns (h3_cell_id + 1 data)
        let h3f_buf = build_test_h3f();
        let h3f_data = h3flex::read_h3f_base(&h3f_buf).unwrap();
        let h3f_schema = h3flex::h3f_arrow_schema(&h3f_data);
        let hn = h3f_schema.fields().len();
        assert_eq!(h3f_schema.field(hn - 3).name(), "_epoch");
        assert_eq!(h3f_schema.field(hn - 2).name(), "_epoch_start");
        assert_eq!(h3f_schema.field(hn - 1).name(), "_epoch_end");

        // MFB with 2 columns
        let mfb_buf = build_test_mfb_v2();
        let mfb_names = vec!["count".to_string(), "label".to_string()];
        let mfb_data = mfb::read_mfb_base_with_names(&mfb_buf, Some(&mfb_names)).unwrap();
        let mfb_schema = mfb::mfb_arrow_schema(&mfb_data);
        let mn = mfb_schema.fields().len();
        assert_eq!(mfb_schema.field(mn - 3).name(), "_epoch");
        assert_eq!(mfb_schema.field(mn - 2).name(), "_epoch_start");
        assert_eq!(mfb_schema.field(mn - 1).name(), "_epoch_end");

        println!("✓ All formats: virtual columns are always the last 3 fields");
        println!("  GFB: {} total fields, virtual at [{}, {}, {}]", gn, gn-3, gn-2, gn-1);
        println!("  H3F: {} total fields, virtual at [{}, {}, {}]", hn, hn-3, hn-2, hn-1);
        println!("  MFB: {} total fields, virtual at [{}, {}, {}]", mn, mn-3, mn-2, mn-1);
    }

    #[test]
    fn h3f_local_epoch_boundary_retention() {
        // Encode an H3F file to get valid schema parsing
        let buf = build_test_h3f();
        let data = h3flex::read_h3f_base(&buf).unwrap();
        
        // Data count is 2 rows
        assert_eq!(data.data_count, 2);

        // Inject temporal column artificially just as the query engine does at runtime
        // Inject temporal column artificially just as the query engine does at runtime
        let temporal_cols = vec![(String::from("dynamic_values"), String::from("Float32"), true)];
        let mut data_mut = data;
        data_mut.inject_temporal_columns(&temporal_cols);

        // We want to simulate a temporal shard representing 2 epochs (e=0 and e=1)
        // Values: [1.0, 2.0] for epoch 0, and [3.0, 4.0] for epoch 1
        let values: std::sync::Arc<dyn arrow::array::Array> = std::sync::Arc::new(arrow::array::Float32Array::from(vec![1.0, 2.0, 3.0, 4.0]));
        let temporal_values: Vec<(&str, std::sync::Arc<dyn arrow::array::Array>)> = vec![("dynamic_values", values)];

        // Request local_epoch = 0
        let batch_e0 = h3flex::h3f_to_record_batch(&data_mut, 0, 0, Some(&temporal_values), 0, 60, None).unwrap();
        
        // Index is 2 because cell_id + count (static) + dynamic_values (temporal)
        let col_e0 = batch_e0.column(2).as_any().downcast_ref::<arrow::array::Float32Array>().unwrap();
        
        // Ensure values strictly match the 0th offset layer
        assert_eq!(col_e0.value(0), 1.0);
        assert_eq!(col_e0.value(1), 2.0);

        // Request local_epoch = 1 (simulating what the query engine will ask of the cached shard)
        let batch_e1 = h3flex::h3f_to_record_batch(&data_mut, 1, 1, Some(&temporal_values), 0, 60, None).unwrap();
        // Index is 2 because cell_id + count (static) + dynamic_values (temporal)
        let col_e1 = batch_e1.column(2).as_any().downcast_ref::<arrow::array::Float32Array>().unwrap();
        
        // Ensure values strictly match the 1st offset layer without duplicating data
        assert_eq!(col_e1.value(0), 3.0);
        assert_eq!(col_e1.value(1), 4.0);
        
        println!("✓ h3f_to_record_batch natively retained `local_epoch` boundaries");
    }
}
