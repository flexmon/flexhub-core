fn clean_json_envelope(raw: &str) -> String {
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) {
        if let Some(msg) = val.get("msg").or_else(|| val.get("message")).and_then(|v| v.as_str()) {
            return msg.to_string();
        }
    }
    raw.to_string()
}
fn main() {
    let raw = "{\"time\": \"<TIMESTAMP>\", \"level\": \"critical\", \"host\": \"redis-cluster-<NUM>\", \"msg\": \"ERROR: Out of memory in Redis! Evicting keys, <NUM> user sessions compromised\", \"trace\": \"redis\"}\n";
    println!("Cleaned:\n{}", clean_json_envelope(raw));
}
