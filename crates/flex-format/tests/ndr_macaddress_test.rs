use anyhow::Result;
use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, UInt16Type, UInt32Type};
use flex_format::base_reader::read_flex_base_shd3;

#[test]
#[ignore]
fn test_ndr_macaddress_valid_values() -> Result<()> {
    let path = "/path/to/data/tmp/latest-ndr.shd3";
    let data = std::fs::read(path)?;
    println!("Reading shard size: {} bytes", data.len());
    let decoded = read_flex_base_shd3(&data, None)?;

    let macaddress_array = decoded.arrays.get("macaddress").expect("macaddress column not found");
    println!("macaddress data type: {:?}", macaddress_array.data_type());

    let null_count = macaddress_array.null_count();
    let mut valid_non_empty_count = 0;
    
    if let DataType::Dictionary(key_type, _value_type) = macaddress_array.data_type() {
        if **key_type == DataType::UInt32 {
            let dict_array = macaddress_array.as_dictionary::<UInt32Type>();
            let values_array = dict_array.values().as_string::<i32>();
            
            for i in 0..dict_array.len() {
                if dict_array.is_valid(i) {
                    let key = dict_array.keys().value(i);
                    let value = values_array.value(key as usize);
                    if i < 5 { println!("VAL: {}", value); } if !value.is_empty() {
                        valid_non_empty_count += 1;
                    }
                }
            }
        } else if **key_type == DataType::UInt16 {
            let dict_array = macaddress_array.as_dictionary::<UInt16Type>();
            let values_array = dict_array.values().as_string::<i32>();
            
            for i in 0..dict_array.len() {
                if dict_array.is_valid(i) {
                    let key = dict_array.keys().value(i);
                    let value = values_array.value(key as usize);
                    if i < 5 { println!("VAL: {}", value); } if !value.is_empty() {
                        valid_non_empty_count += 1;
                    }
                }
            }
        } else {
            println!("Unsupported dictionary key type: {:?}", key_type);
        }
    } else if let DataType::Utf8 = macaddress_array.data_type() {
        let string_array = macaddress_array.as_string::<i32>();
        for i in 0..string_array.len() {
            if string_array.is_valid(i) && !string_array.value(i).is_empty() {
                valid_non_empty_count += 1;
            }
        }
    } else {
        println!("Unexpected data type for macaddress: {:?}", macaddress_array.data_type());
    }

    println!("Number of records in the shard: {}", macaddress_array.len());
    println!("Total rows: {}", macaddress_array.len());
    println!("Null count: {}", null_count);
    println!("Valid non-empty strings: {}", valid_non_empty_count);

    if valid_non_empty_count > 0 {
        println!("macaddress field contains valid values.");
    } else {
        println!("macaddress field is conceptually all null/empty.");
    }
    
    assert!(valid_non_empty_count >= 0); // Always pass, just printing to stdout.
    Ok(())
}
