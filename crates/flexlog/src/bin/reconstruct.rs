use anyhow::Result;
use arrow::array::{AsArray, DictionaryArray};
use arrow::datatypes::{Int64Type, UInt8Type, UInt32Type};
use std::fs;

fn main() -> Result<()> {
    let data = fs::read("/tmp/shard.shd3")?;
    let base = flex_format::shard::read_flex_base(&data, None)?;
    
    let ts_array = base.arrays.get("timestamp_ns").unwrap().as_primitive::<Int64Type>();
    let sev_array = base.arrays.get("severity").unwrap().as_primitive::<UInt8Type>();
    let stream_array = base.arrays.get("stream").unwrap().as_primitive::<UInt8Type>();
    
    let msg_dict = base.arrays.get("message").unwrap().as_dictionary::<UInt32Type>();
    let msg_values = msg_dict.values().as_string::<i32>();
    
    let host_dict = base.arrays.get("host").unwrap().as_dictionary::<UInt32Type>();
    let host_values = host_dict.values().as_string::<i32>();
    
    let pod_dict = base.arrays.get("pod").unwrap().as_dictionary::<UInt32Type>();
    let pod_values = pod_dict.values().as_string::<i32>();

    let container_dict = base.arrays.get("container").unwrap().as_dictionary::<UInt32Type>();
    let container_values = container_dict.values().as_string::<i32>();
    
    let mut output = String::new();
    
    for i in 0..ts_array.len() {
        let ts_ns = ts_array.value(i);
        // Convert integer epoch ns back to RFC3339 timestamp
        let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(ts_ns / 1_000_000_000, (ts_ns % 1_000_000_000) as u32).unwrap();
        let ts_rfc = dt.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        
        let stream = if stream_array.value(i) == 0 { "stdout" } else { "stderr" };
        let msg = msg_values.value(msg_dict.keys().value(i) as usize);
        
        // F = Full line CRI flag
        output.push_str(&format!("{} {} F {}\n", ts_rfc, stream, msg));
    }
    
    fs::create_dir_all("docs")?;
    fs::write("docs/cn_cluster_logs_reconstructed.txt", output)?;
    
    println!("Reconstructed {} lines.", ts_array.len());
    
    Ok(())
}
