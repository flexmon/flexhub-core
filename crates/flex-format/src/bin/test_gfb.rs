use flex_format::encode::decode_mfb_to_batch;
use std::fs::File;
use std::io::Read;
use arrow::array::Array;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let path = if args.len() > 1 { &args[1] } else { "/tmp/latest.shd3" };
    let mut file = File::open(path)?;
    let mut buffer = Vec::new();
    file.read_to_end(&mut buffer)?;

    let batch = decode_mfb_to_batch(&buffer)?;
    println!("Schema:");
    for field in batch.schema().fields() {
        println!("  {}: {:?}", field.name(), field.data_type());
    }

    println!("\nRow Count: {}", batch.num_rows());
    
    // Find macaddress column
    let mac_idx = batch.schema().index_of("macaddress").unwrap();
    let col = batch.column(mac_idx);
    
    // Check if it is a dictionary array natively
    if let Some(dict) = col.as_any().downcast_ref::<arrow::array::DictionaryArray<arrow::datatypes::UInt32Type>>() {
        println!("Confirmed macaddress is DictionaryArray<UInt32Type>");
        let values = dict.values();
        let str_vals = values.as_any().downcast_ref::<arrow::array::StringArray>().unwrap();
        
        let mut non_empty_in_dict = 0;
        let mut total_in_dict = 0;
        for i in 0..str_vals.len() {
            total_in_dict += 1;
            if str_vals.is_valid(i) && !str_vals.value(i).is_empty() {
                non_empty_in_dict += 1;
                if non_empty_in_dict <= 5 {
                    println!("Sample valid MAC in dictionary: '{}'", str_vals.value(i));
                }
            }
        }
        println!("Dictionary string buffer has {} non-empty out of {} total strings.", non_empty_in_dict, total_in_dict);

        // Count non-empty actual rows
        let keys = dict.keys();
        let mut non_empty_rows = 0;
        for i in 0..keys.len() {
            if keys.is_valid(i) {
                let dict_idx = keys.value(i) as usize;
                if str_vals.is_valid(dict_idx) && !str_vals.value(dict_idx).is_empty() {
                    non_empty_rows += 1;
                }
            }
        }
        println!("Total non-empty MAC rows: {} out of {} total rows", non_empty_rows, keys.len());
    } else {
        println!("Error: macaddress is NOT a DictionaryArray<UInt32>! Type: {:?}", col.data_type());
    }
    
    Ok(())
}
