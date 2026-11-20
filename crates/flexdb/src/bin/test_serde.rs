use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct FlexManifest {
    pub live: Option<StreamingTierConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StreamingTierConfig {
    #[serde(alias = "epochInterval")]
    pub epoch_interval: u64,
    pub ttl: Option<String>,
    #[serde(alias = "filePattern")]
    pub file_pattern: Option<String>,
}

fn main() {
    let json = r#"{
      "live": {
        "epochInterval": 60,
        "filePattern": "streaming-metrics-w{window_start}-s{shard_idx}.shard",
        "ttl": "1h"
      }
    }"#;
    let manifest: FlexManifest = serde_json::from_str(json).unwrap();
    println!("Manifest: {:?}", manifest);
    let prefix = manifest.live.as_ref()
                .and_then(|l| l.file_pattern.as_ref())
                .and_then(|p| p.find('{').map(|i| p[..i].to_string()));
    println!("Prefix: {:?}", prefix);
}
