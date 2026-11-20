use flex_format::shard::read_flex_base;
use arrow::array::*;
use arrow::datatypes::*;
use std::fs;

fn get_string_val(col: &dyn Array, idx: usize) -> String {
    if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt32Type>>() {
        let values = dict.values().as_any().downcast_ref::<StringArray>().unwrap();
        if dict.is_null(idx) { return String::new(); }
        let key = dict.keys().value(idx);
        values.value(key as usize).to_string()
    } else if let Some(dict) = col.as_any().downcast_ref::<DictionaryArray<UInt16Type>>() {
        let values = dict.values().as_any().downcast_ref::<StringArray>().unwrap();
        if dict.is_null(idx) { return String::new(); }
        let key = dict.keys().value(idx);
        values.value(key as usize).to_string()
    } else if let Some(s_arr) = col.as_any().downcast_ref::<StringArray>() {
        if s_arr.is_null(idx) { return String::new(); }
        s_arr.value(idx).to_string()
    } else {
        String::new()
    }
}

fn get_i32_val(col: &dyn Array, idx: usize) -> i32 {
    if let Some(arr) = col.as_any().downcast_ref::<Int32Array>() {
        arr.value(idx)
    } else {
        0
    }
}

fn main() {
    let file_path = "./incidents.shd3";
    let bytes = fs::read(file_path).unwrap();
    let data = read_flex_base(&bytes, None).unwrap();
    
    println!("Total Rows: {}", data.entity_count);
    
    for i in 0..data.entity_count {
        let correlation_id = data.arrays.get("correlation_id").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let spark_host = data.arrays.get("spark_host").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let spark_error = data.arrays.get("spark_error").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let hosts_json = data.arrays.get("hosts_affected_json").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let error_dist = data.arrays.get("error_distribution_json").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let rca_narrative = data.arrays.get("rca_narrative").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let math_json = data.arrays.get("correlation_math_json").map(|col| get_string_val(col.as_ref(), i)).unwrap_or_default();
        let blast_radius = data.arrays.get("blast_radius").map(|col| get_i32_val(col.as_ref(), i)).unwrap_or(0);
        
        println!("=========================================================================");
        println!("Row: {}", i);
        println!("Correlation ID: {}", correlation_id);
        println!("Spark Host: {}", spark_host);
        println!("Spark Error: {}", spark_error);
        println!("Blast Radius: {}", blast_radius);
        println!("Hosts Affected: {}", hosts_json);
        println!("Math JSON: {}", math_json);
        println!("Narrative: {}", rca_narrative);
        println!("=========================================================================\n");
    }
}
