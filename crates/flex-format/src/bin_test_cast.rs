use arrow::array::StringArray;
use arrow::datatypes::{DataType, UInt16Type};
use arrow::compute::cast;
use std::sync::Arc;

fn main() {
    let target = DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8));
    let arr = Arc::new(StringArray::from(vec![Some("hello"), Some("world"), None, Some("hello")])) as Arc<dyn arrow::array::Array>;
    
    let casted = cast(&arr, &target).unwrap();
    let dict_arr = casted.as_any().downcast_ref::<arrow::array::DictionaryArray<UInt16Type>>().unwrap();
    
    println!("Keys: {:?}", dict_arr.keys());
    println!("Values: {:?}", dict_arr.values());
    println!("Dict values offset: {}", dict_arr.values().offset());
}
