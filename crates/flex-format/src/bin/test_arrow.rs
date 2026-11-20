use arrow::array::Array;

fn extract_primitive_bytes(data: &arrow::array::ArrayData, byte_width: usize) -> &[u8] {
    let offset = data.offset();
    let len = data.len();
    let buf = &data.buffers()[0];
    let start = offset * byte_width;
    let end = start + len * byte_width;
    &buf.as_slice()[start..end]
}

fn main() {
    let arr = arrow::array::Float32Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0]);
    let sliced = arr.slice(1, 3); // [2.0, 3.0, 4.0]
    let sliced_arr = sliced.as_any().downcast_ref::<arrow::array::Float32Array>().unwrap();
    let raw = sliced_arr.values();
    let raw_slice = unsafe { std::slice::from_raw_parts(raw.as_ptr() as *const u8, 3 * 4) };
    
    let data = sliced.to_data();
    let extracted = extract_primitive_bytes(&data, 4);
    
    assert_eq!(extracted, raw_slice);
    println!("Matched identically! Extracted length: {}", extracted.len());
}
