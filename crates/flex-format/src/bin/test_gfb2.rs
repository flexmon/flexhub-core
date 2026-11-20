use flex_format::shard_v3_types::FlexDataType;
use std::fs::File;
use std::io::Read;
use arrow::array::Array;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let path = if args.len() > 1 { &args[1] } else { "/tmp/latest.shd3" };
    
    // Read SHD3 file
    let mut file = File::open(path)?;
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    
    // Find schema
    let magic = &raw[0..4];
    assert_eq!(magic, b"SHD3");
    
    let schema_len = u32::from_le_bytes(raw[4..8].try_into()?) as usize;
    let schema_json = std::str::from_utf8(&raw[8..8+schema_len])?;
    let schema: serde_json::Value = serde_json::from_str(schema_json)?;
    
    let columns = schema.get("columns").unwrap().as_array().unwrap();
    let global_row_count = schema.get("entity_count").unwrap().as_u64().unwrap() as usize;
    let mut pos = 8 + schema_len;
    
    for (i, col) in columns.iter().enumerate() {
        let name = col.get("name").unwrap().as_str().unwrap();
        let comp_len = col.get("compressed_len").unwrap().as_u64().unwrap() as usize;
        let decomp_len = col.get("decompressed_len").unwrap().as_u64().unwrap() as usize;
        let _i = i;
        
        if name == "macaddress" {
            let comp_data = &raw[pos..pos+comp_len];
            
            // Decompress Gz
            use flate2::read::GzDecoder;
            let mut decoder = GzDecoder::new(comp_data);
            let mut decomp = Vec::with_capacity(decomp_len);
            decoder.read_to_end(&mut decomp)?;
            
            println!("Decompressed {} bytes", decomp.len());
            
            let arr = flex_format::decode_shard_v3::decode_column_to_arrow(
                FlexDataType::DictString32,
                &decomp,
                global_row_count
            )?;
            
            println!("Arrow Array DataType: {:?}", arr.data_type());
            
            if let Some(dict) = arr.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>() {
                let strings = dict.values().as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
                let keys = dict.keys();
                
                let mut empty = 0;
                let mut valid = 0;
                let mut nulls = 0;
                
                for r in 0..keys.len() {
                    if keys.is_null(r) {
                        nulls += 1;
                    } else {
                        let ok = keys.value(r) as usize;
                        if strings.value(ok).is_empty() {
                            empty += 1;
                        } else {
                            if valid < 5 {
                                println!("Sample valid at rx {}: {}", r, strings.value(ok));
                            }
                            valid += 1;
                        }
                    }
                }
                println!("Rust decode -> Rows: {}, Nulls: {}, Empty: {}, Valid: {}", keys.len(), nulls, empty, valid);
            }
        }
        pos += comp_len;
    }
    
    Ok(())
}
