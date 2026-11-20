use anyhow::Result;
use clap::Parser;
use flexlog::config::{ScenarioConfig, ScenarioLog, ScenarioTopologyNode};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// The local folder containing the JSON extracted files
    #[arg(long)]
    source: String,
    /// Maximum number of top unique signatures to include
    #[arg(long, default_value_t = 10000)]
    max_signatures: usize,
}

#[derive(Deserialize)]
struct BqLog {
    timestamp_ns: Option<String>,
    host: Option<String>,
    #[serde(alias = "msg")]
    message: Option<String>,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    println!("Starting signature extraction from {}", args.source);

    let masker = flexlog::parser::masking::MaskingEngine::new(&flexlog::config::MaskingConfig::default());
    let paths = fs::read_dir(&args.source)?;
    let mut files: Vec<PathBuf> = paths.filter_map(|e| e.ok().map(|e| e.path())).collect();
    files.retain(|p| p.extension().map_or(false, |e| e == "json"));
    files.sort();

    let mut signature_counts: HashMap<String, usize> = HashMap::new();
    let mut signature_examples: HashMap<String, (String, String, i64)> = HashMap::new();
    let mut hosts_seen: HashSet<String> = HashSet::new();
    let mut min_ts: i64 = i64::MAX;
    let mut max_ts: i64 = i64::MIN;

    for path in files {
        let content = fs::read_to_string(&path)?;
        for line in content.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Ok(log) = serde_json::from_str::<BqLog>(line) {
                let ts_ns = log
                    .timestamp_ns
                    .as_ref()
                    .and_then(|s| s.parse::<i64>().ok())
                    .unwrap_or(0);
                
                if ts_ns > 0 && ts_ns < min_ts {
                    min_ts = ts_ns;
                }
                if ts_ns > 0 && ts_ns > max_ts {
                    max_ts = ts_ns;
                }

                let message = log.message.unwrap_or_else(|| "".into());
                let host = log.host.unwrap_or_else(|| "unknown".into());
                hosts_seen.insert(host.clone());

                let (final_message, _) = masker.mask(&message);
                let raw_sig = flexlog::parser::extract_signature_edge(&final_message);
                
                *signature_counts.entry(raw_sig.to_string()).or_insert(0) += 1;
                
                // Save an example host and timestamp for this signature
                signature_examples.entry(raw_sig.to_string()).or_insert((host, raw_sig.to_string(), ts_ns));
            }
        }
    }

    if min_ts == i64::MAX {
        min_ts = 0;
    }
    if max_ts == i64::MIN {
        max_ts = 0;
    }

    // Format wall-clock UTC strings for the report header
    let fmt_utc = |ts_ns: i64| -> Option<String> {
        if ts_ns == 0 { return None; }
        let secs = ts_ns / 1_000_000_000;
        let nsecs = (ts_ns % 1_000_000_000) as u32;
        chrono::DateTime::from_timestamp(secs, nsecs)
            .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
    };
    let window_start_utc = fmt_utc(min_ts);
    let window_end_utc   = fmt_utc(max_ts);

    let mut sorted_sigs: Vec<_> = signature_counts.into_iter().collect();
    sorted_sigs.sort_by(|a, b| b.1.cmp(&a.1));
    
    let mut scenario_logs = Vec::new();
    let limit = args.max_signatures.min(sorted_sigs.len());
    
    for (i, (sig, count)) in sorted_sigs.into_iter().take(limit).enumerate() {
        if let Some((host, original_sig, ts_ns)) = signature_examples.get(&sig) {
            let offset_secs = if min_ts > 0 {
                ((ts_ns - min_ts) as f64) / 1e9
            } else {
                0.0
            };
            
            scenario_logs.push(ScenarioLog {
                label: format!("Signature {} (count: {})", i + 1, count),
                signature: original_sig.clone(),
                host: host.clone(),
                timestamp_offset_secs: offset_secs,
            });
        }
    }
    
    // Topology is intentionally NOT embedded in the scenario YAML.
    //
    // The full GC topology (~15k nodes, ~40k edges) cannot be embedded
    // here without producing an unreadable multi-MB YAML file.
    //
    // Instead, use the real empirical topology at evaluation time:
    //
    //   # Step 0a: extract BQ tables (once per 24h)
    //   python3 scripts/extract_topology_bq.py --out-dir ./topology_extract --max-rows 100000
    //
    //   # Step 0b: encode to compact MFB (~2s, no BQ cost)
    //   cargo run --release --bin serialize_topology_mfb -- \
    //       --from-json-dir ./topology_extract --out-dir ./topology_mfb
    //
    //   # Step 3: evaluate with real topology
    //   cargo run --bin test_bayesian -- \
    //       --scenario <this_file> --topology-mfb ./topology_mfb
    //
    // The stub below keeps the YAML schema valid while clearly signalling intent.
    let scenario_topo = vec![
        ScenarioTopologyNode {
            node: "__load_real_topology_via_topology_mfb_flag__".to_string(),
            neighbors: vec![],
        }
    ];

    let config = ScenarioConfig {
        name: "Auto-extracted Incident Scenario".to_string(),
        description: format!("Extracted {} unique signatures across {} hosts (window: {} – {})", scenario_logs.len(), hosts_seen.len(), window_start_utc.as_deref().unwrap_or("unknown"), window_end_utc.as_deref().unwrap_or("unknown")),
        logs: scenario_logs,
        topology: scenario_topo,
        tuning: Some(flexlog::config::RcaConfig::default()),
        expected_clusters: None,
        unexpected_merges: None,
    };

    let yaml_out = serde_yaml::to_string(&config)?;
    let output_path = PathBuf::from(&args.source).join("rca_scenario.yaml");
    fs::write(&output_path, yaml_out)?;
    
    println!("Successfully wrote scenario to {}", output_path.display());

    Ok(())
}
