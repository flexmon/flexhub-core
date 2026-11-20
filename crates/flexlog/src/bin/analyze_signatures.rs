use anyhow::Result;
use arrow::array::{AsArray, DictionaryArray};
use arrow::datatypes::UInt32Type;
use std::collections::HashSet;
use std::fs;

fn main() -> Result<()> {
    let mut total_records = 0;
    let mut unique_sigs = HashSet::new();
    
    let paths = fs::read_dir("/tmp/gc_shards")?;
    
    for path in paths {
        let p = path?.path();
        if p.extension().map_or(false, |e| e == "shd3" || e == "shd4") {
            let data = fs::read(&p)?;
            let base = flex_format::shard::read_flex_base(&data, None)?;
            
            let sig_dict = base.arrays.get("signature").unwrap().as_dictionary::<UInt32Type>();
            let sig_values = sig_dict.values().as_string::<i32>();
            
            let records = sig_dict.len();
            total_records += records;
            
            for i in 0..records {
                let key = sig_dict.keys().value(i) as usize;
                let sig = sig_values.value(key);
                unique_sigs.insert(sig.to_string());
            }
        }
    }

    let mut sigs: Vec<_> = unique_sigs.into_iter().collect();
    sigs.sort();

    println!("Total Records: {}", total_records);
    println!("Unique Signatures: {}", sigs.len());
    let ratio = (sigs.len() as f64 / total_records as f64) * 100.0;
    println!("Signature-to-Record Ratio: {:.4}%", ratio);
    
    Ok(())
}
