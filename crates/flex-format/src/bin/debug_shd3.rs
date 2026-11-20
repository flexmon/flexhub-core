use std::fs::File;
use std::io::Read;

fn main() {
    let mut f = File::open("/tmp/test.shd3").unwrap();
    let mut buf = Vec::new();
    f.read_to_end(&mut buf).unwrap();

    let magic = &buf[0..4];
    assert_eq!(magic, b"SHD3");

    let json_len = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
    let json_str = std::str::from_utf8(&buf[8..8+json_len]).unwrap();
    
    let json: serde_json::Value = serde_json::from_str(json_str).unwrap();
    println!("Schema columns:");
    let columns = json.get("columns").unwrap().as_array().unwrap();
    let mut pos = 8 + json_len;
    
    for col in columns {
        let name = col.get("name").unwrap().as_str().unwrap();
        let comp_len = col.get("compressed_len").unwrap().as_u64().unwrap() as usize;
        let data_type = col.get("data_type").unwrap().as_str().unwrap();
        println!("Col: {}, type: {}, comp_len: {}, pos: {}", name, data_type, comp_len, pos);
        
        if name == "error_distribution_json" || name == "temporal_cascade_json" {
            println!("Testing column: {}", name);
            let compressed = &buf[pos..pos+comp_len];
            let mut decoder = flate2::read::GzDecoder::new(compressed);
            let mut decomp = Vec::new();
            decoder.read_to_end(&mut decomp).unwrap();
            
            // DictString format
            let dict_count = u16::from_le_bytes(decomp[0..2].try_into().unwrap()) as usize;
            let mut d_pos = 2;
            
            for i in 0..dict_count {
                let s_len = u16::from_le_bytes(decomp[d_pos..d_pos+2].try_into().unwrap()) as usize;
                d_pos += 2;
                
                let s_bytes = &decomp[d_pos..d_pos+s_len];
                match std::str::from_utf8(s_bytes) {
                    Ok(_) => {}
                    Err(e) => {
                        println!("ERROR at dict index {}. s_len={}", i, s_len);
                        println!("Message: {}", e);
                        let err_idx = e.valid_up_to();
                        println!("Absolute index in decomp: {}", d_pos + err_idx);
                        
                        let err_start = err_idx.saturating_sub(10);
                        let err_end = (err_idx + 10).min(s_len);
                        println!("Bytes around error: {:?}", &s_bytes[err_start..err_end]);
                        if let Ok(s) = std::str::from_utf8(&s_bytes[err_start..err_idx]) {
                            println!("Valid string before error: {}", s);
                        }
                    }
                }
                d_pos += s_len;
            }
        }
        pos += comp_len;
    }
}
