use ahash::AHashMap;

fn main() {
    let mut map: AHashMap<&String, i32> = AHashMap::new();
    let key1 = String::from("hello");
    map.insert(&key1, 42);
    
    let key2 = String::from("hello");
    if let Some(v) = map.get(&key2) {
        println!("Found: {}", v);
    } else {
        println!("Not found!");
    }
}
