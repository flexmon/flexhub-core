fn main() {
    let raw = "{\"time\": \"<TIMESTAMP>\", \"level\": \"critical\", \"host\": \"redis-cluster-<NUM>\", \"msg\": \"ERROR: Out of memory in Redis! Evicting keys, <NUM> user sessions compromised\", \"trace\": \"redis\"}\n";
    let val: Result<serde_json::Value, _> = serde_json::from_str(raw);
    println!("{:?}", val);
}
